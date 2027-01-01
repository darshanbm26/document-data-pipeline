-- =============================================================================
-- 001_create_documents.sql
-- DMS (Document Management System) source table: documents
--
-- Grain: one row per current document (architecture sections 3 and 12).
--
-- Run this file first, then 002_create_document_versions.sql, then
-- 003_verify_schema.sql. Run it against the already-selected development
-- database (document_management_db). It creates no database, user or grant.
--
-- Rerun safety:
--   CREATE TABLE IF NOT EXISTS never drops, empties or changes an existing
--   table, so existing rows are preserved. MySQL only raises note 1050
--   ("Table already exists"). It also does NOT check that an existing table
--   matches this definition, so always run 003_verify_schema.sql (and the
--   opt-in integration tests) afterwards to detect schema drift. Fix drift
--   deliberately by hand; never reset a populated database automatically.
--
-- Timestamps:
--   created_date and updated_date are DATETIME(6): microsecond precision and
--   no time zone. By project convention every DATETIME value is stored in UTC.
--   Writers must convert to UTC before inserting; readers must treat values
--   as UTC. DATETIME is used instead of TIMESTAMP so stored values never shift
--   with the session time_zone and dates after 2038 are supported.
--
-- Deliberately not enforced here (see architecture sections 3, 5 and 18):
--   * No foreign keys to EMS departments or employees. Those live in another
--     source system, so cross-system references are checked in the pipeline.
--   * No status enumeration. Lifecycle values are validated in Silver so that
--     unknown source spellings can still be preserved in Bronze.
--   * No AUTO_INCREMENT. document_id is a string business identifier supplied
--     by the source (leading zeroes are preserved).
--   * No rule that expiry_date follows created_date. Silver quarantines such
--     rows, and test extracts inject them, so MySQL must be able to hold them.
-- =============================================================================

CREATE TABLE IF NOT EXISTS documents (
    document_id      VARCHAR(20)  NOT NULL,  -- Primary identifier, e.g. DOC001
    document_name    VARCHAR(255) NOT NULL,
    document_type    VARCHAR(50)  NOT NULL,
    department_id    VARCHAR(20)  NOT NULL,  -- EMS department, checked in the pipeline
    owner_id         VARCHAR(20)  NULL,      -- Optional: NULL becomes MISSING_OWNER in Silver
    created_date     DATETIME(6)  NOT NULL,  -- UTC
    updated_date     DATETIME(6)  NOT NULL,  -- UTC, drives incremental extraction
    expiry_date      DATE         NULL,      -- Optional: a document may never expire
    document_status  VARCHAR(50)  NOT NULL,
    current_version  INT          NOT NULL,
    file_format      VARCHAR(50)  NOT NULL,
    file_size_kb     BIGINT       NOT NULL,

    -- MySQL always names a primary key PRIMARY, so no custom name is given.
    PRIMARY KEY (document_id),

    -- Versions are positive integers (architecture section 3).
    CONSTRAINT ck_documents_current_version_positive
        CHECK (current_version > 0),

    -- A file can be empty but never negative in size (architecture section 12).
    CONSTRAINT ck_documents_file_size_kb_nonnegative
        CHECK (file_size_kb >= 0),

    -- Incremental extraction reads documents changed within a time window in a
    -- stable order: WHERE updated_date >= ? AND updated_date < ?
    -- ORDER BY updated_date, document_id. document_id breaks ties between rows
    -- updated at the same microsecond.
    INDEX ix_documents_updated_date_document_id (updated_date, document_id)
)
ENGINE = InnoDB
DEFAULT CHARSET = utf8mb4
COLLATE = utf8mb4_0900_ai_ci;
