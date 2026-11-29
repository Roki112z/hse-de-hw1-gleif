CREATE SCHEMA IF NOT EXISTS registry;

CREATE TABLE IF NOT EXISTS registry.foreign_parents (
    foreign_lei         text        NOT NULL CHECK (foreign_lei ~ '^[A-Z0-9]{20}$'),
    foreign_name        text        NOT NULL CHECK (btrim(foreign_name) <> ''),
    foreign_jurisdiction text       NOT NULL CHECK (foreign_jurisdiction ~ '^[A-Z]{2}(-[A-Z0-9]+)?$'
                                                    AND split_part(foreign_jurisdiction, '-', 1) <> 'RU'),
    russian_lei         text        PRIMARY KEY CHECK (russian_lei ~ '^[A-Z0-9]{20}$'),
    russian_name        text        NOT NULL CHECK (btrim(russian_name) <> ''),
    relationship_type   text        NOT NULL CHECK (relationship_type = 'IS_DIRECTLY_CONSOLIDATED_BY'),
    relationship_status text        NOT NULL CHECK (relationship_status = 'ACTIVE'),
    registration_status text        NOT NULL CHECK (registration_status = 'PUBLISHED'),
    evidence_url        text        NOT NULL,
    last_update         timestamptz NOT NULL,
    corroboration_level text        NOT NULL,
    CHECK (foreign_lei <> russian_lei)
);
