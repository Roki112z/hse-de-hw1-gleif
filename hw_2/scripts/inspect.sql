\set ON_ERROR_STOP on
\pset pager off
\pset null '(open)'
SET TIME ZONE 'UTC';

\echo 'RAW | declared vs stored rows and input fingerprints'
SELECT b.batch_id, b.snapshot_at, b.row_count AS declared_rows,
       count(r.row_no) AS stored_rows, b.content_sha256
FROM raw.batch b LEFT JOIN raw.relationship r USING (batch_id)
GROUP BY b.batch_id ORDER BY b.snapshot_at;

\echo 'RAW | one source object from the first fixture'
SELECT batch_id, row_no, jsonb_pretty(payload)
FROM raw.relationship WHERE batch_id = 'snapshot_a' AND row_no = 1;

\echo 'STG | normalized rows and key coverage by input'
SELECT batch_id, count(*) AS rows, count(DISTINCT russian_lei) AS distinct_keys,
       count(*) FILTER (WHERE russian_lei IS NULL) AS missing_keys,
       count(*) FILTER (WHERE foreign_jurisdiction = 'RU') AS domestic_parents,
       max(last_update) AS latest_source_update
FROM stg.typed_relationship GROUP BY batch_id ORDER BY batch_id;

\echo 'OPS | accepted batches and SCD2 mutations'
SELECT batch_id, snapshot_at, inserted_versions, closed_versions
FROM ops.applied_batch ORDER BY snapshot_at;

\echo 'ODS | current key uniqueness and total historical versions'
SELECT count(*) AS current_rows, count(DISTINCT russian_lei) AS distinct_keys,
       count(*) - count(DISTINCT russian_lei) AS duplicate_or_missing_keys,
       (SELECT count(*) FROM ods.relationship_history) AS history_rows
FROM ods.current_relationship;

\echo 'ODS | changed, removed and added sample links, with UTC validity intervals [from, to)'
WITH examples (russian_lei, scenario) AS (
    VALUES ('253400B2D4HEEB176H41', 'changed parent name'),
           ('253400Q24T70CT4GBC85', 'left snapshot B'),
           ('253400E66QH7F01AGQ96', 'entered snapshot B')
)
SELECT e.scenario, h.russian_lei, h.foreign_name, h.valid_from, h.valid_to,
       h.is_current, h.opened_by, h.closed_by
FROM examples e JOIN ods.relationship_history h USING (russian_lei)
ORDER BY e.scenario, h.valid_from;
