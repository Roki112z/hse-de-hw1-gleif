CREATE EXTENSION IF NOT EXISTS btree_gist;
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS ods;
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS raw.batch (
    batch_id       text PRIMARY KEY CHECK (btrim(batch_id) <> ''),
    snapshot_at    timestamptz NOT NULL UNIQUE,
    content_sha256 text NOT NULL CHECK (content_sha256 ~ '^[0-9a-f]{64}$'),
    row_count      integer NOT NULL CHECK (row_count >= 0),
    UNIQUE (batch_id, snapshot_at)
);

CREATE TABLE IF NOT EXISTS raw.relationship (
    batch_id text NOT NULL REFERENCES raw.batch,
    row_no   integer NOT NULL CHECK (row_no > 0),
    payload  jsonb NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
    PRIMARY KEY (batch_id, row_no)
);

CREATE TABLE IF NOT EXISTS ops.applied_batch (
    batch_id          text PRIMARY KEY,
    snapshot_at       timestamptz NOT NULL UNIQUE,
    inserted_versions integer NOT NULL CHECK (inserted_versions >= 0),
    closed_versions   integer NOT NULL CHECK (closed_versions >= 0),
    FOREIGN KEY (batch_id, snapshot_at) REFERENCES raw.batch (batch_id, snapshot_at)
);

CREATE TABLE IF NOT EXISTS ods.relationship_history (
    russian_lei          text NOT NULL,
    russian_name         text NOT NULL,
    foreign_lei          text NOT NULL,
    foreign_name         text NOT NULL,
    foreign_jurisdiction text NOT NULL,
    relationship_type    text NOT NULL,
    relationship_status  text NOT NULL,
    registration_status  text NOT NULL,
    evidence_url         text NOT NULL,
    last_update          timestamptz NOT NULL,
    corroboration_level  text NOT NULL,
    valid_from           timestamptz NOT NULL,
    valid_to             timestamptz,
    is_current           boolean GENERATED ALWAYS AS (valid_to IS NULL) STORED,
    opened_by            text NOT NULL REFERENCES raw.batch,
    closed_by            text REFERENCES raw.batch,
    PRIMARY KEY (russian_lei, valid_from),
    CHECK (valid_to > valid_from),
    CHECK ((valid_to IS NULL) = (closed_by IS NULL)),
    EXCLUDE USING gist (russian_lei WITH =, tstzrange(valid_from, valid_to, '[)') WITH &&)
);

CREATE UNIQUE INDEX IF NOT EXISTS one_current_relationship
    ON ods.relationship_history (russian_lei) WHERE is_current;

CREATE OR REPLACE VIEW ods.current_relationship AS
SELECT * FROM ods.relationship_history WHERE is_current;

CREATE OR REPLACE FUNCTION ops.check_batch(p_batch text)
RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE
    expected integer;
    seen integer;
    duplicate_keys integer;
    missing_fields integer;
    invalid_entities integer;
    invalid_relationships integer;
    invalid_evidence integer;
    report jsonb;
BEGIN
    SELECT row_count INTO STRICT expected FROM raw.batch WHERE batch_id = p_batch;

    SELECT count(*),
           count(*) FILTER (WHERE num_nulls(russian_lei, russian_name, foreign_lei, foreign_name,
                 foreign_jurisdiction, relationship_type, relationship_status, registration_status,
                 evidence_url, last_update, corroboration_level) > 0),
           count(*) FILTER (WHERE russian_lei !~ '^[A-Z0-9]{20}$'
                 OR foreign_lei !~ '^[A-Z0-9]{20}$' OR foreign_lei = russian_lei
                 OR foreign_jurisdiction !~ '^[A-Z]{2}(-[A-Z0-9]+)?$'
                 OR split_part(foreign_jurisdiction, '-', 1) = 'RU'),
           count(*) FILTER (WHERE relationship_type <> 'IS_DIRECTLY_CONSOLIDATED_BY'
                 OR relationship_status <> 'ACTIVE' OR registration_status <> 'PUBLISHED'),
           count(*) FILTER (WHERE evidence_url <> 'https://api.gleif.org/api/v1/lei-records/'
                 || russian_lei || '/direct-parent-relationship')
    INTO seen, missing_fields, invalid_entities, invalid_relationships, invalid_evidence
    FROM stg.typed_relationship WHERE batch_id = p_batch;

    SELECT count(*) INTO duplicate_keys FROM (
        SELECT russian_lei FROM stg.typed_relationship WHERE batch_id = p_batch
        GROUP BY russian_lei HAVING count(*) > 1
    ) AS duplicates;

    report := jsonb_build_object('batch_id', p_batch, 'rows', seen, 'expected', expected,
          'duplicate_keys', duplicate_keys, 'missing_or_unparseable', missing_fields,
          'invalid_entities', invalid_entities, 'invalid_relationships', invalid_relationships,
          'invalid_evidence', invalid_evidence);
    IF seen <> expected OR duplicate_keys + missing_fields + invalid_entities
          + invalid_relationships + invalid_evidence > 0 THEN
        RAISE EXCEPTION 'Batch quality check failed: %', report;
    END IF;
    RETURN report;
END;
$$;

-- Compare the complete state as of the requested observation against its
-- source batch. This also verifies a previously applied batch after newer ones.
CREATE OR REPLACE FUNCTION ops.check_history(p_batch text)
RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE
    observed_at timestamptz;
    differences integer;
    report jsonb;
BEGIN
    SELECT snapshot_at INTO STRICT observed_at FROM ops.applied_batch WHERE batch_id = p_batch;
    WITH as_of AS (
        SELECT * FROM ods.relationship_history
        WHERE valid_from <= observed_at AND (valid_to IS NULL OR observed_at < valid_to)
    ), incoming AS (
        SELECT * FROM stg.typed_relationship WHERE batch_id = p_batch
    )
    SELECT count(*) INTO differences
    FROM as_of h FULL JOIN incoming s USING (russian_lei)
    WHERE h.russian_lei IS NULL OR s.russian_lei IS NULL OR
        (h.russian_name, h.foreign_lei, h.foreign_name, h.foreign_jurisdiction,
         h.relationship_type, h.relationship_status, h.registration_status,
         h.evidence_url, h.last_update, h.corroboration_level)
        IS DISTINCT FROM
        (s.russian_name, s.foreign_lei, s.foreign_name, s.foreign_jurisdiction,
         s.relationship_type, s.relationship_status, s.registration_status,
         s.evidence_url, s.last_update, s.corroboration_level);

    IF differences > 0 THEN
        RAISE EXCEPTION 'ODS disagrees with batch % at % for % key(s)', p_batch, observed_at, differences;
    END IF;
    SELECT jsonb_build_object('batch_id', p_batch, 'as_of_differences', differences,
        'as_of_rows', count(*) FILTER (WHERE valid_from <= observed_at AND (valid_to IS NULL OR observed_at < valid_to)),
        'history_rows', count(*), 'current_rows', count(*) FILTER (WHERE is_current),
        'distinct_current_keys', count(DISTINCT russian_lei) FILTER (WHERE is_current))
    INTO report FROM ods.relationship_history;
    RETURN report;
END;
$$;

CREATE OR REPLACE FUNCTION ops.apply_batch(p_batch text)
RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE
    observed_at timestamptz;
    watermark timestamptz;
    closed_count integer;
    inserted_count integer;
BEGIN
    -- Serialize progress inspection and the complete SCD2 change set, even
    -- for a manual invocation outside the DAG. Release the lock at commit.
    LOCK TABLE ops.applied_batch IN SHARE ROW EXCLUSIVE MODE;
    SELECT snapshot_at INTO STRICT observed_at FROM raw.batch WHERE batch_id = p_batch;
    IF EXISTS (SELECT FROM ops.applied_batch WHERE batch_id = p_batch) THEN
        RETURN jsonb_build_object('batch_id', p_batch, 'status', 'already_applied',
                                  'inserted_versions', 0, 'closed_versions', 0);
    END IF;
    SELECT max(snapshot_at) INTO watermark FROM ops.applied_batch;
    IF observed_at <= watermark THEN
        RAISE EXCEPTION 'Unseen batch % at % is older than or equal to watermark %',
                        p_batch, observed_at, watermark;
    END IF;
    PERFORM ops.check_batch(p_batch);

    -- Close deleted or changed relationships. An unchanged row keeps both
    -- its original observation time and its original opening batch.
    UPDATE ods.relationship_history h
    SET valid_to = observed_at, closed_by = p_batch
    WHERE h.is_current AND NOT EXISTS (
        SELECT FROM stg.typed_relationship s
        WHERE s.batch_id = p_batch AND s.russian_lei = h.russian_lei
          AND (s.russian_name, s.foreign_lei, s.foreign_name, s.foreign_jurisdiction,
               s.relationship_type, s.relationship_status, s.registration_status,
               s.evidence_url, s.last_update, s.corroboration_level)
              IS NOT DISTINCT FROM
              (h.russian_name, h.foreign_lei, h.foreign_name, h.foreign_jurisdiction,
               h.relationship_type, h.relationship_status, h.registration_status,
               h.evidence_url, h.last_update, h.corroboration_level)
    );
    GET DIAGNOSTICS closed_count = ROW_COUNT;

    -- Open new versions for new, changed or reappearing relationships only.
    INSERT INTO ods.relationship_history (
        russian_lei, russian_name, foreign_lei, foreign_name, foreign_jurisdiction,
        relationship_type, relationship_status, registration_status, evidence_url,
        last_update, corroboration_level, valid_from, opened_by
    )
    SELECT s.russian_lei, s.russian_name, s.foreign_lei, s.foreign_name, s.foreign_jurisdiction,
           s.relationship_type, s.relationship_status, s.registration_status, s.evidence_url,
           s.last_update, s.corroboration_level, observed_at, p_batch
    FROM stg.typed_relationship s
    WHERE s.batch_id = p_batch AND NOT EXISTS (
        SELECT FROM ods.current_relationship h WHERE h.russian_lei = s.russian_lei
    );
    GET DIAGNOSTICS inserted_count = ROW_COUNT;

    INSERT INTO ops.applied_batch (batch_id, snapshot_at, inserted_versions, closed_versions)
    VALUES (p_batch, observed_at, inserted_count, closed_count);
    PERFORM ops.check_history(p_batch);
    RETURN jsonb_build_object('batch_id', p_batch, 'status', 'applied',
        'inserted_versions', inserted_count, 'closed_versions', closed_count);
END;
$$;
