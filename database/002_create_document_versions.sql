-- =============================================================================
-- 002_create_document_versions.sql
-- DMS (Document Management System) source table: document_versions
--
-- Grain: one row per historical document version (architecture sections 3
-- and 12). One document has many versions (one-to-many).
--
-- Run after 001_create_documents.sql: the foreign key below needs the
-- documents table. Then run 003_verify_schema.sql.
--
-- Rerun safety:
--   CREATE TABLE IF NOT EXISTS leaves an existing table and its rows
--   untouched and does not check that the existing definition matches this
--   file. Run 003_verify_schema.sql and the opt-in integration tests after
--   every run to detect schema drift.
--
--   If this table does not exist yet but documents was created with an
--   incompatible definition (for example a different document_id type or
--   collation), the foreign key cannot be created and this statement fails
--   with a MySQL error. That is intended: fix the documents table by hand.
--   Never drop or recreate a populated table automatically.
--
-- Timestamps:
--   modified_date is DATETIME(6) and stores UTC by project convention (see
--   001_create_documents.sql).
--
-- Deliberately not enforced here:
--   * No foreign key from modified_by to EMS employees. That reference crosses
--     source systems and is checked in the pipeline.
--   * No rule that versions are gap-free or that documents.current_version
--     equals the highest version. The pipeline reports those as
--     VERSION_MISMATCH instead of blocking the source.
--   * No AUTO_INCREMENT. version_id is a string business identifier.
-- =============================================================================

CREATE TABLE IF NOT EXISTS document_versions (
    version_id          VARCHAR(20)  NOT NULL,  -- Primary identifier
    document_id         VARCHAR(20)  NOT NULL,  -- Parent document in this database
    version_number      INT          NOT NULL,
    modified_by         VARCHAR(20)  NOT NULL,  -- EMS employee, checked in the pipeline
    modified_date       DATETIME(6)  NOT NULL,  -- UTC, drives incremental extraction
    file_size_kb        BIGINT       NOT NULL,
    change_description  TEXT         NULL,      -- Optional free text

    PRIMARY KEY (version_id),

    -- A document cannot have two rows with the same version number. Other
    -- documents can reuse the number, so version 1 exists once per document.
    -- Because document_id is the leading column, this index also serves the
    -- foreign key below, so MySQL does not create a separate, redundant index
    -- on document_id. For a UNIQUE KEY, MySQL uses the index name as the
    -- constraint name.
    UNIQUE KEY uq_document_versions_document_id_version_number
        (document_id, version_number),

    CONSTRAINT ck_document_versions_version_number_positive
        CHECK (version_number > 0),

    CONSTRAINT ck_document_versions_file_size_kb_nonnegative
        CHECK (file_size_kb >= 0),

    -- Every version must belong to an existing document. RESTRICT blocks
    -- deleting a document that still has versions, and changing its
    -- document_id, so version history is never deleted or orphaned as a side
    -- effect. There is deliberately no ON DELETE CASCADE.
    CONSTRAINT fk_document_versions_document_id
        FOREIGN KEY (document_id)
        REFERENCES documents (document_id)
        ON DELETE RESTRICT
        ON UPDATE RESTRICT,

    -- Append-only incremental extraction by modification time in a stable
    -- order: ORDER BY modified_date, version_id (architecture section 6).
    INDEX ix_document_versions_modified_date_version_id (modified_date, version_id)
)
ENGINE = InnoDB
DEFAULT CHARSET = utf8mb4
COLLATE = utf8mb4_0900_ai_ci;
