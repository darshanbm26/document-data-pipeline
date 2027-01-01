# Runbook

How to set up, verify and recover each part of the pipeline, with the results actually
observed. Architecture section 23 requires MySQL and Delta to be tested separately and
their real results recorded here.

**Current scope: the local DMS MySQL schema (T2).** Later tasks (the generator, API,
extraction and the Databricks layers) will add their own sections. Nothing in this
runbook has been run on Databricks.

## 1. DMS MySQL schema (T2)

### 1.1 Prerequisites

- WSL 2 Ubuntu 24.04, with the repository cloned and the project `.venv` created from
  `requirements-lock.txt` (see the README, *Getting Started*).
- MySQL 8.0 running on `127.0.0.1:3306`, with the empty database `document_management_db`
  already created. The scripts create no database, user or grant.
- `pipeline_user` with `CREATE`, `REFERENCES`, `SELECT` and `INSERT` on
  `document_management_db`. `DROP` is not needed and was not granted.
- The `mysql` command-line client. VS Code SQLTools is optional.

### 1.2 Configuration

Connection settings come from environment variables or the private, Git-ignored `.env`
file (copy `.env.example` and fill in the password):

| Variable | Default |
|---|---|
| `MYSQL_HOST` | `127.0.0.1` |
| `MYSQL_PORT` | `3306` |
| `MYSQL_DATABASE` | `document_management_db` |
| `MYSQL_USER` | `pipeline_user` |
| `MYSQL_PASSWORD` | none: required, never committed |

Check the configuration without connecting to anything. The password is shown only as
`<set, hidden>`:

```bash
.venv/bin/python -m config.settings
```

Never put the password on a command line (`-pPASSWORD`, `--password=...`), in logs or in
evidence files.

### 1.3 SQL execution order

| Order | Script | Purpose |
|---|---|---|
| 1 | `database/001_create_documents.sql` | Creates `documents` |
| 2 | `database/002_create_document_versions.sql` | Creates `document_versions` and its foreign key to `documents` |
| 3 | `database/003_verify_schema.sql` | Read-only schema and drift checks |

`002` must run after `001`, because the foreign key needs `documents` to exist.

### 1.4 Running the scripts with the MySQL CLI

From the project root. `-p` with no value makes `mysql` ask for the password.
`--show-warnings` prints notes such as 1050.

```bash
mysql -h 127.0.0.1 -P 3306 -u pipeline_user -p --show-warnings \
  document_management_db < database/001_create_documents.sql
echo "001 exit code: $?"

mysql -h 127.0.0.1 -P 3306 -u pipeline_user -p --show-warnings \
  document_management_db < database/002_create_document_versions.sql
echo "002 exit code: $?"
```

Both exit codes must be `0`.

### 1.5 Running the scripts with VS Code SQLTools

1. Create a connection to `127.0.0.1`, port `3306`, database `document_management_db`,
   user `pipeline_user`, with the password asked on connect rather than saved.
2. Open `001`, then `002`, and run each whole file on that connection.
3. Open `003` and run it. Each result set opens in its own tab.

SQLTools session files (`*.session.sql`) are ignored by Git and must not be committed.

### 1.6 Schema verification

```bash
mysql -h 127.0.0.1 -P 3306 -u pipeline_user -p --table \
  document_management_db < database/003_verify_schema.sql
```

`003` contains only `SELECT` and `SHOW` statements. Each section returns a status column:

| Section | Checks | Expected |
|---|---|---|
| 1 | Current database, MySQL version, connected user | `OK` |
| 2 | Both tables exist | `FOUND` twice |
| 3 | InnoDB, utf8mb4, `utf8mb4_0900_ai_ci` | `OK` |
| 4 | Column names, order, types, precision, nullability, collation | `OK` for all 19 columns |
| 5 | Primary keys, unique version pair, extraction indexes | `OK` for 5 indexes |
| 6 | Foreign key target and `RESTRICT` rules | `OK` |
| 7 | CHECK constraint expressions and enforcement | `OK` for 4 checks |
| 8 | Object counts per table (finds missing objects) | `OK` |
| 9 | `SHOW CREATE TABLE` and exact `COUNT(*)` | Row counts for information |

`DRIFT`, `MISSING` or `UNEXPECTED ...` needs a human decision (see 1.12). If section 2
shows `MISSING`, section 9 fails with error 1146. Fix the missing table first.

### 1.7 Integration tests

The 39 tests in `tests/integration/test_mysql_schema.py` are opt-in:

```bash
RUN_MYSQL_INTEGRATION=1 .venv/bin/python -m pytest -m mysql_integration -v
```

- **19 read-only tests** compare `information_schema` with the expected contract:
  tables, columns, nullability, keys, the foreign key, CHECK constraints, indexes, engine
  and character set.
- **20 transactional tests** insert synthetic rows (IDs start with `IT`) and check that
  valid rows are accepted and invalid ones are rejected with the expected error. Invalid
  rows are duplicate keys, duplicate `(document_id, version_number)` pairs, versions
  without a parent document, versions of zero or less, and negative sizes.

The tests refuse to run unless the host is a loopback address and the database is
`document_management_db`. Write tests run only if the schema check finds no drift.

Without `RUN_MYSQL_INTEGRATION=1`, the default `python -m pytest` reports the 39 tests as
skipped, which is how CI runs them.

### 1.8 Transaction rollback

Each write test opens its own connection with autocommit disabled, starts an explicit
transaction and always rolls back in a `finally` block. Nothing is committed, and the
tests run no `DELETE`, `TRUNCATE`, `DROP` or DDL. The test
`test_inserted_test_rows_are_rolled_back` checks from a second connection that rolled-back
rows are not visible.

To confirm by hand after a test run:

```sql
SELECT 'documents' AS table_name, COUNT(*) AS row_count FROM documents
UNION ALL
SELECT 'document_versions', COUNT(*) FROM document_versions;
```

Before T3 loads data, both counts must be `0`. After T3, check only for test rows:

```sql
SELECT COUNT(*) FROM documents WHERE document_id LIKE 'IT%';
SELECT COUNT(*) FROM document_versions WHERE version_id LIKE 'IT%';
```

### 1.9 Idempotency verification

The DDL uses `CREATE TABLE IF NOT EXISTS`. A second run must leave the schema and rows
unchanged. Keep evidence files outside the repository:

```bash
mkdir -p ~/t2-evidence

# After the first run of 001 and 002
mysql -h 127.0.0.1 -P 3306 -u pipeline_user -p --table document_management_db \
  < database/003_verify_schema.sql > ~/t2-evidence/verify_run1.txt

# Second run of both DDL scripts: expect note 1050 and exit code 0 for each
mysql -h 127.0.0.1 -P 3306 -u pipeline_user -p --show-warnings \
  document_management_db < database/001_create_documents.sql; echo "exit: $?"
mysql -h 127.0.0.1 -P 3306 -u pipeline_user -p --show-warnings \
  document_management_db < database/002_create_document_versions.sql; echo "exit: $?"

# Verification after the second run must be identical
mysql -h 127.0.0.1 -P 3306 -u pipeline_user -p --table document_management_db \
  < database/003_verify_schema.sql > ~/t2-evidence/verify_run2.txt
diff ~/t2-evidence/verify_run1.txt ~/t2-evidence/verify_run2.txt && echo "IDENTICAL"

# Integration tests again
RUN_MYSQL_INTEGRATION=1 .venv/bin/python -m pytest -m mysql_integration -v
```

The expected note on the second run is `Note (Code 1050): Table '...' already exists`.
Notes are not errors.

### 1.10 Observed execution results

The repository owner ran these steps on local WSL. Raw evidence files are kept outside
the repository and are not committed.

| Step | Result |
|---|---|
| MySQL server version | 8.0.46 |
| Database before T2 | `document_management_db` with zero tables |
| First run of `001` and `002` | Both tables created |
| First schema verification (`003`) | Passed |
| First integration run | 38 passed, 1 failed: `test_version_for_missing_document_rejected` expected error 1452, MySQL returned 1216 (see 1.11) |
| Test correction | Accepts 1216 and 1452 (no schema change) |
| Corrected integration run | 39 passed in 2.38 s |
| Rollback check | `documents` and `document_versions` both contained 0 rows |
| Second run of `001` and `002` | Note 1050 for each existing table, exit code 0 for both |
| Second schema verification | Output identical to the first verification |
| Second integration run | 39 passed in 2.82 s |
| Default `pytest` | 92 passed, 39 skipped (MySQL tests are opt-in) |
| `ruff check .` and `ruff format --check .` | Passed |
| `pip check` | Passed |

**Scope of the idempotency evidence:** the second initialization was verified against
**empty tables**. It shows that rerunning the DDL succeeds and leaves the schema unchanged.
It does **not** yet show that existing rows survive a rerun. `CREATE TABLE IF NOT EXISTS`
does not touch an existing table, so rows should be kept, but populated-table
preservation remains unverified. It can be checked once T3 loads data: record the
`COUNT(*)` values, rerun `001` and `002`, and compare.

GitHub Actions and the pull request for T2 are still pending. CI does not connect to
MySQL, so it runs the 39 integration tests only as skipped.

### 1.11 Troubleshooting

#### Foreign key errors 1452 and 1216

Both mean that a `document_versions` row points to a `document_id` that does not exist
in `documents`. The foreign key is working.

| Error | Constant | SQLSTATE | Message |
|---|---|---|---|
| 1452 | `ER_NO_REFERENCED_ROW_2` | 23000 | Detailed: *Cannot add or update a child row: a foreign key constraint fails (`document_management_db`.`document_versions`, CONSTRAINT `fk_document_versions_document_id` ...)* |
| 1216 | `ER_NO_REFERENCED_ROW` | 23000 | Generic: *Cannot add or update a child row: a foreign key constraint fails*, without the constraint name |

MySQL 8.0.46 returned 1216 to `pipeline_user` in this environment. MySQL can send either
code for the same violation, depending on whether it includes the constraint details in
the message. The exact server-side reason was not investigated.

The integration test accepts both codes, but only when:

- the exception is an `IntegrityError` with SQLSTATE `23000`,
- the message contains "a foreign key constraint fails",
- with 1452, the message names `fk_document_versions_document_id`,
- with 1216, the parent document was checked to be absent first, and the foreign key
  metadata was checked against the contract.

Any other error still fails the test.

To fix a real 1216 or 1452 in data loading, insert the parent document first, or correct
the `document_id` on the version row. Never disable foreign key checks to load data.

#### Other errors

| Error | Meaning | What to do |
|---|---|---|
| Note 1050 | Table already exists | Expected on reruns. Not an error |
| 1045 | Access denied | Check `MYSQL_USER` and the password in `.env`. Don't print the password |
| 2003 | Can't connect to the server | Start MySQL in WSL and check host and port |
| 1142 | Command denied | `pipeline_user` lacks a privilege listed in 1.1 |
| 1146 | Table doesn't exist | Run `001` and `002` in order |
| 1822, 3780 | Foreign key can't be created | `documents` exists with an incompatible definition. See 1.12 |
| 3819 | Check constraint violated | A version is zero or less, or a size is negative. Fix the input row |
| 1062 | Duplicate entry | Duplicate `document_id` or `version_id`, or a repeated `(document_id, version_number)` pair |

### 1.12 Safe recovery

- **Never drop, truncate or recreate a populated table** to fix a problem, and never
  reset the database automatically. `pipeline_user` has no `DROP` privilege.
- **`001` succeeded but `002` failed:** fix the cause, then rerun both. `001` is skipped
  with note 1050 and `002` creates the missing table.
- **Schema drift reported by `003` or the integration tests:** stop. Record the
  differences, agree a reviewed change, and apply it by hand with an explicit `ALTER`.
  Rerun `003` and the integration tests afterwards.
- **Foreign key creation fails (1822 or 3780):** compare `SHOW CREATE TABLE documents`
  with `001`. The type, length and collation of `document_id` must match. Fix `documents`
  by hand as drift.
- **An integration run was interrupted:** the server rolls back uncommitted work when the
  connection closes, so no test rows should remain. Confirm with the `IT%` queries in 1.8.
  If any test rows do remain, review them before removing anything. Remove versions before
  documents, because the foreign key blocks deleting a document that has versions.
- **Secrets:** if a password appears in a log or evidence file, delete that file, don't
  commit it, and change the password.
