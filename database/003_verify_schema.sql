-- =============================================================================
-- 003_verify_schema.sql
-- Read-only verification of the DMS MySQL schema (documents and
-- document_versions) against the contract in 001 and 002.
--
-- Run after 001_create_documents.sql and 002_create_document_versions.sql, on
-- first setup and after every rerun. CREATE TABLE IF NOT EXISTS does not
-- compare an existing table with the expected definition, so this script
-- (and the opt-in integration tests) is how schema drift is detected.
--
-- This script only reads. It contains SELECT and SHOW statements only: no
-- DDL, no DML and no changes to data, settings or privileges.
--
-- How to read the results:
--   * Every check returns a status column. OK means the object matches the
--     contract. DRIFT, MISSING or UNEXPECTED ... needs a human decision.
--   * Sections 1 to 8 read only metadata, so they also work when a table is
--     missing. Section 9 queries the tables themselves. If section 2 reports
--     MISSING, stop after section 8: section 9 would fail with error 1146
--     (table doesn't exist).
--   * Never fix drift by dropping or recreating a populated table. Report it
--     and agree a deliberate, reviewed change.
--
-- Every comparison is between an information_schema column and a string
-- literal. This avoids "Illegal mix of collations" errors between the
-- utf8mb3 data dictionary and utf8mb4 values.
-- =============================================================================


-- -----------------------------------------------------------------------------
-- Section 1. Database identity
-- The scripts must run in one of the two explicitly approved local databases:
--   document_management_db        default; holds the demo (or scale) profile
--   document_management_small_db  isolated database for the small profile
-- Any other database is reported as UNEXPECTED DATABASE.
-- -----------------------------------------------------------------------------
SELECT
    DATABASE()     AS current_database,
    VERSION()      AS mysql_version,
    CURRENT_USER() AS connected_as,
    CASE
        WHEN DATABASE() IN (
            'document_management_db',
            'document_management_small_db'
        ) THEN 'OK'
        WHEN DATABASE() IS NULL THEN 'NO DATABASE SELECTED'
        ELSE 'UNEXPECTED DATABASE'
    END            AS database_status;

SELECT
    SCHEMA_NAME                AS database_name,
    DEFAULT_CHARACTER_SET_NAME AS default_character_set,
    DEFAULT_COLLATION_NAME     AS default_collation
FROM information_schema.SCHEMATA
WHERE SCHEMA_NAME = DATABASE();


-- -----------------------------------------------------------------------------
-- Section 2. Required tables exist
-- Check this first. MISSING means a DDL script has not run or failed.
-- -----------------------------------------------------------------------------
SELECT
    'documents' AS expected_table,
    CASE WHEN EXISTS (
        SELECT 1 FROM information_schema.TABLES
        WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'documents'
    ) THEN 'FOUND' ELSE 'MISSING' END AS table_status
UNION ALL
SELECT
    'document_versions',
    CASE WHEN EXISTS (
        SELECT 1 FROM information_schema.TABLES
        WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'document_versions'
    ) THEN 'FOUND' ELSE 'MISSING' END;


-- -----------------------------------------------------------------------------
-- Section 3. Storage engine, character set and collation
-- Expected: InnoDB, utf8mb4, utf8mb4_0900_ai_ci.
-- -----------------------------------------------------------------------------
SELECT
    t.TABLE_NAME                  AS table_name,
    t.ENGINE                      AS storage_engine,
    ccsa.CHARACTER_SET_NAME       AS character_set,
    t.TABLE_COLLATION             AS table_collation,
    CASE
        WHEN t.ENGINE = 'InnoDB'
         AND ccsa.CHARACTER_SET_NAME = 'utf8mb4'
         AND t.TABLE_COLLATION = 'utf8mb4_0900_ai_ci'
        THEN 'OK' ELSE 'DRIFT'
    END                           AS table_settings_status
FROM information_schema.TABLES AS t
LEFT JOIN information_schema.COLLATION_CHARACTER_SET_APPLICABILITY AS ccsa
    ON ccsa.COLLATION_NAME = t.TABLE_COLLATION
WHERE t.TABLE_SCHEMA = DATABASE()
  AND t.TABLE_NAME IN ('documents', 'document_versions')
ORDER BY t.TABLE_NAME;


-- -----------------------------------------------------------------------------
-- Section 4. Columns: names, order, types, lengths, datetime precision,
-- nullability and character settings
--
-- column_status is OK when the column matches the contract exactly, DRIFT
-- when it exists with a different definition, and UNEXPECTED COLUMN when it
-- is not part of the contract. Section 8 detects missing columns by count.
-- EXTRA must be empty, which rules out AUTO_INCREMENT and generated columns.
-- -----------------------------------------------------------------------------
SELECT
    table_name,
    ordinal_position,
    column_name,
    column_type,
    datetime_precision,
    is_nullable,
    character_set,
    collation_name,
    extra,
    CASE
        WHEN matches_contract = -1 THEN 'UNEXPECTED COLUMN'
        WHEN matches_contract = 1 AND extra = '' THEN 'OK'
        -- 0, or NULL when a comparison meets a NULL value, is drift.
        ELSE 'DRIFT'
    END AS column_status
FROM (
    SELECT
        c.TABLE_NAME         AS table_name,
        c.ORDINAL_POSITION   AS ordinal_position,
        c.COLUMN_NAME        AS column_name,
        c.COLUMN_TYPE        AS column_type,
        c.DATETIME_PRECISION AS datetime_precision,
        c.IS_NULLABLE        AS is_nullable,
        c.CHARACTER_SET_NAME AS character_set,
        c.COLLATION_NAME     AS collation_name,
        c.EXTRA              AS extra,
        -- Text columns must use utf8mb4_0900_ai_ci; other columns have no collation.
        CASE
            -- documents
            WHEN c.TABLE_NAME = 'documents' AND c.COLUMN_NAME = 'document_id' THEN
                c.ORDINAL_POSITION = 1 AND c.COLUMN_TYPE = 'varchar(20)'
                AND c.IS_NULLABLE = 'NO' AND c.COLLATION_NAME = 'utf8mb4_0900_ai_ci'
            WHEN c.TABLE_NAME = 'documents' AND c.COLUMN_NAME = 'document_name' THEN
                c.ORDINAL_POSITION = 2 AND c.COLUMN_TYPE = 'varchar(255)'
                AND c.IS_NULLABLE = 'NO' AND c.COLLATION_NAME = 'utf8mb4_0900_ai_ci'
            WHEN c.TABLE_NAME = 'documents' AND c.COLUMN_NAME = 'document_type' THEN
                c.ORDINAL_POSITION = 3 AND c.COLUMN_TYPE = 'varchar(50)'
                AND c.IS_NULLABLE = 'NO' AND c.COLLATION_NAME = 'utf8mb4_0900_ai_ci'
            WHEN c.TABLE_NAME = 'documents' AND c.COLUMN_NAME = 'department_id' THEN
                c.ORDINAL_POSITION = 4 AND c.COLUMN_TYPE = 'varchar(20)'
                AND c.IS_NULLABLE = 'NO' AND c.COLLATION_NAME = 'utf8mb4_0900_ai_ci'
            WHEN c.TABLE_NAME = 'documents' AND c.COLUMN_NAME = 'owner_id' THEN
                c.ORDINAL_POSITION = 5 AND c.COLUMN_TYPE = 'varchar(20)'
                AND c.IS_NULLABLE = 'YES' AND c.COLLATION_NAME = 'utf8mb4_0900_ai_ci'
            WHEN c.TABLE_NAME = 'documents' AND c.COLUMN_NAME = 'created_date' THEN
                c.ORDINAL_POSITION = 6 AND c.COLUMN_TYPE = 'datetime(6)'
                AND c.DATETIME_PRECISION = 6 AND c.IS_NULLABLE = 'NO'
            WHEN c.TABLE_NAME = 'documents' AND c.COLUMN_NAME = 'updated_date' THEN
                c.ORDINAL_POSITION = 7 AND c.COLUMN_TYPE = 'datetime(6)'
                AND c.DATETIME_PRECISION = 6 AND c.IS_NULLABLE = 'NO'
            WHEN c.TABLE_NAME = 'documents' AND c.COLUMN_NAME = 'expiry_date' THEN
                c.ORDINAL_POSITION = 8 AND c.COLUMN_TYPE = 'date'
                AND c.IS_NULLABLE = 'YES'
            WHEN c.TABLE_NAME = 'documents' AND c.COLUMN_NAME = 'document_status' THEN
                c.ORDINAL_POSITION = 9 AND c.COLUMN_TYPE = 'varchar(50)'
                AND c.IS_NULLABLE = 'NO' AND c.COLLATION_NAME = 'utf8mb4_0900_ai_ci'
            WHEN c.TABLE_NAME = 'documents' AND c.COLUMN_NAME = 'current_version' THEN
                c.ORDINAL_POSITION = 10 AND c.COLUMN_TYPE = 'int'
                AND c.IS_NULLABLE = 'NO'
            WHEN c.TABLE_NAME = 'documents' AND c.COLUMN_NAME = 'file_format' THEN
                c.ORDINAL_POSITION = 11 AND c.COLUMN_TYPE = 'varchar(50)'
                AND c.IS_NULLABLE = 'NO' AND c.COLLATION_NAME = 'utf8mb4_0900_ai_ci'
            WHEN c.TABLE_NAME = 'documents' AND c.COLUMN_NAME = 'file_size_kb' THEN
                c.ORDINAL_POSITION = 12 AND c.COLUMN_TYPE = 'bigint'
                AND c.IS_NULLABLE = 'NO'
            -- document_versions
            WHEN c.TABLE_NAME = 'document_versions' AND c.COLUMN_NAME = 'version_id' THEN
                c.ORDINAL_POSITION = 1 AND c.COLUMN_TYPE = 'varchar(20)'
                AND c.IS_NULLABLE = 'NO' AND c.COLLATION_NAME = 'utf8mb4_0900_ai_ci'
            WHEN c.TABLE_NAME = 'document_versions' AND c.COLUMN_NAME = 'document_id' THEN
                c.ORDINAL_POSITION = 2 AND c.COLUMN_TYPE = 'varchar(20)'
                AND c.IS_NULLABLE = 'NO' AND c.COLLATION_NAME = 'utf8mb4_0900_ai_ci'
            WHEN c.TABLE_NAME = 'document_versions' AND c.COLUMN_NAME = 'version_number' THEN
                c.ORDINAL_POSITION = 3 AND c.COLUMN_TYPE = 'int'
                AND c.IS_NULLABLE = 'NO'
            WHEN c.TABLE_NAME = 'document_versions' AND c.COLUMN_NAME = 'modified_by' THEN
                c.ORDINAL_POSITION = 4 AND c.COLUMN_TYPE = 'varchar(20)'
                AND c.IS_NULLABLE = 'NO' AND c.COLLATION_NAME = 'utf8mb4_0900_ai_ci'
            WHEN c.TABLE_NAME = 'document_versions' AND c.COLUMN_NAME = 'modified_date' THEN
                c.ORDINAL_POSITION = 5 AND c.COLUMN_TYPE = 'datetime(6)'
                AND c.DATETIME_PRECISION = 6 AND c.IS_NULLABLE = 'NO'
            WHEN c.TABLE_NAME = 'document_versions' AND c.COLUMN_NAME = 'file_size_kb' THEN
                c.ORDINAL_POSITION = 6 AND c.COLUMN_TYPE = 'bigint'
                AND c.IS_NULLABLE = 'NO'
            WHEN c.TABLE_NAME = 'document_versions'
                 AND c.COLUMN_NAME = 'change_description' THEN
                c.ORDINAL_POSITION = 7 AND c.COLUMN_TYPE = 'text'
                AND c.IS_NULLABLE = 'YES' AND c.COLLATION_NAME = 'utf8mb4_0900_ai_ci'
            ELSE -1  -- not a contract column
        END AS matches_contract
    FROM information_schema.COLUMNS AS c
    WHERE c.TABLE_SCHEMA = DATABASE()
      AND c.TABLE_NAME IN ('documents', 'document_versions')
) AS column_check
ORDER BY table_name, ordinal_position;


-- -----------------------------------------------------------------------------
-- Section 5. Primary keys, unique constraint and extraction indexes
-- Columns are listed in index order, which matters for composite indexes.
-- There must be no other index: MySQL creates an extra index for a foreign
-- key only when no existing index starts with the foreign key column.
-- -----------------------------------------------------------------------------
SELECT
    table_name,
    index_name,
    uniqueness,
    index_columns,
    CASE
        WHEN table_name = 'documents' AND index_name = 'PRIMARY' THEN
            IF(uniqueness = 'UNIQUE' AND index_columns = 'document_id',
               'OK', 'DRIFT')
        WHEN table_name = 'documents'
             AND index_name = 'ix_documents_updated_date_document_id' THEN
            IF(uniqueness = 'NON-UNIQUE'
               AND index_columns = 'updated_date, document_id', 'OK', 'DRIFT')
        WHEN table_name = 'document_versions' AND index_name = 'PRIMARY' THEN
            IF(uniqueness = 'UNIQUE' AND index_columns = 'version_id',
               'OK', 'DRIFT')
        WHEN table_name = 'document_versions'
             AND index_name = 'uq_document_versions_document_id_version_number' THEN
            IF(uniqueness = 'UNIQUE'
               AND index_columns = 'document_id, version_number', 'OK', 'DRIFT')
        WHEN table_name = 'document_versions'
             AND index_name = 'ix_document_versions_modified_date_version_id' THEN
            IF(uniqueness = 'NON-UNIQUE'
               AND index_columns = 'modified_date, version_id', 'OK', 'DRIFT')
        ELSE 'UNEXPECTED INDEX'
    END AS index_status
FROM (
    SELECT
        s.TABLE_NAME AS table_name,
        s.INDEX_NAME AS index_name,
        IF(MAX(s.NON_UNIQUE) = 0, 'UNIQUE', 'NON-UNIQUE') AS uniqueness,
        GROUP_CONCAT(s.COLUMN_NAME ORDER BY s.SEQ_IN_INDEX SEPARATOR ', ')
            AS index_columns
    FROM information_schema.STATISTICS AS s
    WHERE s.TABLE_SCHEMA = DATABASE()
      AND s.TABLE_NAME IN ('documents', 'document_versions')
    GROUP BY s.TABLE_NAME, s.INDEX_NAME
) AS index_check
ORDER BY table_name, index_name;


-- -----------------------------------------------------------------------------
-- Section 6. Foreign key and its delete and update behaviour
-- Expected: document_versions.document_id -> documents.document_id with
-- RESTRICT on delete and update (no cascading deletion).
-- -----------------------------------------------------------------------------
SELECT
    rc.TABLE_NAME             AS table_name,
    rc.CONSTRAINT_NAME        AS constraint_name,
    kcu.COLUMN_NAME           AS column_name,
    rc.REFERENCED_TABLE_NAME  AS referenced_table,
    kcu.REFERENCED_COLUMN_NAME AS referenced_column,
    rc.DELETE_RULE            AS delete_rule,
    rc.UPDATE_RULE            AS update_rule,
    CASE
        WHEN rc.TABLE_NAME = 'document_versions'
         AND rc.CONSTRAINT_NAME = 'fk_document_versions_document_id'
         AND kcu.COLUMN_NAME = 'document_id'
         AND rc.REFERENCED_TABLE_NAME = 'documents'
         AND kcu.REFERENCED_COLUMN_NAME = 'document_id'
         AND rc.DELETE_RULE = 'RESTRICT'
         AND rc.UPDATE_RULE = 'RESTRICT'
        THEN 'OK'
        WHEN rc.CONSTRAINT_NAME = 'fk_document_versions_document_id' THEN 'DRIFT'
        ELSE 'UNEXPECTED FOREIGN KEY'
    END                       AS foreign_key_status
FROM information_schema.REFERENTIAL_CONSTRAINTS AS rc
JOIN information_schema.KEY_COLUMN_USAGE AS kcu
    ON kcu.CONSTRAINT_SCHEMA = rc.CONSTRAINT_SCHEMA
   AND kcu.CONSTRAINT_NAME = rc.CONSTRAINT_NAME
   AND kcu.TABLE_NAME = rc.TABLE_NAME
WHERE rc.CONSTRAINT_SCHEMA = DATABASE()
  AND rc.TABLE_NAME IN ('documents', 'document_versions')
ORDER BY rc.TABLE_NAME, rc.CONSTRAINT_NAME, kcu.ORDINAL_POSITION;


-- -----------------------------------------------------------------------------
-- Section 7. CHECK constraints and enforcement
-- MySQL stores the expression in its own format, for example
-- (`current_version` > 0), so backticks, spaces and parentheses are removed
-- before comparing. ENFORCED must be YES: a NOT ENFORCED check is ignored.
-- -----------------------------------------------------------------------------
SELECT
    table_name,
    constraint_name,
    check_clause,
    enforced,
    CASE
        WHEN table_name = 'documents'
             AND constraint_name = 'ck_documents_current_version_positive' THEN
            IF(normalized_clause = 'current_version>0' AND enforced = 'YES',
               'OK', 'DRIFT')
        WHEN table_name = 'documents'
             AND constraint_name = 'ck_documents_file_size_kb_nonnegative' THEN
            IF(normalized_clause = 'file_size_kb>=0' AND enforced = 'YES',
               'OK', 'DRIFT')
        WHEN table_name = 'document_versions'
             AND constraint_name = 'ck_document_versions_version_number_positive' THEN
            IF(normalized_clause = 'version_number>0' AND enforced = 'YES',
               'OK', 'DRIFT')
        WHEN table_name = 'document_versions'
             AND constraint_name = 'ck_document_versions_file_size_kb_nonnegative' THEN
            IF(normalized_clause = 'file_size_kb>=0' AND enforced = 'YES',
               'OK', 'DRIFT')
        ELSE 'UNEXPECTED CHECK'
    END AS check_status
FROM (
    SELECT
        tc.TABLE_NAME      AS table_name,
        tc.CONSTRAINT_NAME AS constraint_name,
        cc.CHECK_CLAUSE    AS check_clause,
        tc.ENFORCED        AS enforced,
        LOWER(REPLACE(REPLACE(REPLACE(REPLACE(
            cc.CHECK_CLAUSE, '`', ''), ' ', ''), '(', ''), ')', ''))
            AS normalized_clause
    FROM information_schema.TABLE_CONSTRAINTS AS tc
    JOIN information_schema.CHECK_CONSTRAINTS AS cc
        ON cc.CONSTRAINT_SCHEMA = tc.CONSTRAINT_SCHEMA
       AND cc.CONSTRAINT_NAME = tc.CONSTRAINT_NAME
    WHERE tc.TABLE_SCHEMA = DATABASE()
      AND tc.TABLE_NAME IN ('documents', 'document_versions')
      AND tc.CONSTRAINT_TYPE = 'CHECK'
) AS check_constraint_check
ORDER BY table_name, constraint_name;


-- -----------------------------------------------------------------------------
-- Section 8. Contract object counts (detects missing objects)
-- Sections 4 to 7 flag wrong and unexpected objects. A missing object has
-- no row there, so compare the number of objects with the contract here.
-- -----------------------------------------------------------------------------
SELECT
    table_name,
    object_type,
    expected_count,
    actual_count,
    IF(actual_count = expected_count, 'OK', 'DRIFT') AS count_status
FROM (
    SELECT 'documents' AS table_name, 'columns' AS object_type,
           12 AS expected_count,
           (SELECT COUNT(*) FROM information_schema.COLUMNS
            WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'documents')
               AS actual_count
    UNION ALL
    SELECT 'document_versions', 'columns', 7,
           (SELECT COUNT(*) FROM information_schema.COLUMNS
            WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'document_versions')
    UNION ALL
    SELECT 'documents', 'indexes', 2,
           (SELECT COUNT(DISTINCT INDEX_NAME) FROM information_schema.STATISTICS
            WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'documents')
    UNION ALL
    SELECT 'document_versions', 'indexes', 3,
           (SELECT COUNT(DISTINCT INDEX_NAME) FROM information_schema.STATISTICS
            WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'document_versions')
    UNION ALL
    SELECT 'documents', 'foreign keys', 0,
           (SELECT COUNT(*) FROM information_schema.REFERENTIAL_CONSTRAINTS
            WHERE CONSTRAINT_SCHEMA = DATABASE() AND TABLE_NAME = 'documents')
    UNION ALL
    SELECT 'document_versions', 'foreign keys', 1,
           (SELECT COUNT(*) FROM information_schema.REFERENTIAL_CONSTRAINTS
            WHERE CONSTRAINT_SCHEMA = DATABASE()
              AND TABLE_NAME = 'document_versions')
    UNION ALL
    SELECT 'documents', 'check constraints', 2,
           (SELECT COUNT(*) FROM information_schema.TABLE_CONSTRAINTS
            WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'documents'
              AND CONSTRAINT_TYPE = 'CHECK')
    UNION ALL
    SELECT 'document_versions', 'check constraints', 2,
           (SELECT COUNT(*) FROM information_schema.TABLE_CONSTRAINTS
            WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'document_versions'
              AND CONSTRAINT_TYPE = 'CHECK')
) AS contract_counts;


-- -----------------------------------------------------------------------------
-- Section 9. Full definitions and exact row counts
-- Run only when section 2 shows both tables as FOUND; otherwise these
-- statements fail with error 1146.
--
-- COUNT(*) gives exact counts. information_schema.TABLES.TABLE_ROWS is only
-- an InnoDB estimate, so it is not used. Row counts are informational: the
-- tables are empty after first setup and hold data after T3.
-- -----------------------------------------------------------------------------
SHOW CREATE TABLE documents;

SHOW CREATE TABLE document_versions;

SELECT 'documents' AS table_name, COUNT(*) AS exact_row_count FROM documents
UNION ALL
SELECT 'document_versions', COUNT(*) FROM document_versions;
