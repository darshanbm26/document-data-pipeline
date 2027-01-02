# Runbook

How to set up, verify and recover each part of the pipeline, with the results actually
observed. Architecture section 23 requires MySQL and Delta to be tested separately and
their real results recorded here.

**Current scope:**

- the local DMS MySQL schema (T2)
- the synthetic data generator (T3)
- the RMS mock API (T4)
- source extraction into verified batches (T5, merged through PR #10)
- the Databricks Bronze notebooks (T6, section 5, merged through PR #11)
- the Databricks Silver notebook (T7, section 6, merged through PR #12)
- the Databricks quality notebook (T8, section 7; verified on Databricks, merged through
  PR #13)
- the Databricks reconciliation notebook (T9, section 8; verified on Databricks, merged
  through PR #14)
- the Databricks Gold notebook (T10, section 9; verified on Databricks, GitHub Actions
  run and merge pending)

The T6 Bronze load has been run on Databricks by the repository owner for the demo batch
and the full six-dataset small batch, including an identical replay of each (section
5.13). The T7 Silver notebook has been run on Databricks by the repository owner for the
same two batches, again with an identical replay of each (section 6.17). The T8 quality
notebook has been run on Databricks by the repository owner for both batches, with a
replay of each (section 7.15). The T9 reconciliation notebook has been run on Databricks
by the repository owner for both batches, with a replay of each (section 8.15). The
T10 Gold notebook has been run on Databricks by the repository owner for both batches,
with a replay of each (section 9.15). Later tasks will add their own sections.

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

Before any fixture is loaded (section 2.6), both counts must be `0`. After loading,
check only for test rows:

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

**Scope of the idempotency evidence:**

| Table state during the rerun | Verified |
|---|---|
| Both tables empty (T2, above) | DDL succeeds, schema unchanged |
| `documents` holding the 4 demo rows (T3, section 2.7) | Note 1050 and exit code 0 for both scripts, all four documents preserved unchanged |
| `document_versions` holding rows | **Not verified.** It was still empty during the T3 rerun, because the demo has no versions |

`CREATE TABLE IF NOT EXISTS` does not touch an existing table, so version rows should be
kept too. That has not been shown yet.

T2 was merged through pull request #7. CI does not connect to MySQL, so it reports the
39 integration tests as skipped.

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

## 2. Synthetic data generator (T3)

### 2.1 Prerequisites

Only the project `.venv`. Generation reads no `.env`, opens no database or network
connection, and never uses the system clock for generated values. MySQL is needed only
for the separate loading step in 2.6.

### 2.2 Generating fixtures

From the project root:

```bash
.venv/bin/python -m data_generator --profile demo
.venv/bin/python -m data_generator --profile small
.venv/bin/python -m data_generator --profile small --inject-faults
.venv/bin/python -m data_generator --profile scale --chunk-size 1000
```

| Option | Default | Meaning |
|---|---|---|
| `--profile` | required | `demo`, `small` or `scale` |
| `--seed` | `42` | Seeds NumPy, the per-document streams and Faker. No effect on `demo`, which is fixed |
| `--reference-date` | `2026-12-30` | UTC reporting date. Every generated timestamp is earlier |
| `--output-dir` | `data/generated` | Parent folder. Output goes to `<output-dir>/<profile>/` |
| `--chunk-size` | `1000` | Documents, with their versions, records and activities, generated and written per chunk |
| `--inject-faults` | off | Adds `faulty/`, `test_extracts/` and `expected/expected_errors.json` (small and scale only) |

Folder layout, for example `data/generated/small/`:

| Path | Contents |
|---|---|
| `clean/ems/departments.csv`, `clean/ems/employees.csv` | EMS daily CSV sources |
| `clean/dms/documents.jsonl`, `clean/dms/document_versions.jsonl` | DMS rows for the MySQL loader |
| `clean/rms/records.jsonl` | RMS source fixture served by the mock API (section 3) |
| `clean/wms/document_activities.jsonl` | WMS events with nested `details` |
| `faulty/...` | Same files with the faults in 2.5 |
| `test_extracts/dms/document_versions.jsonl` | Rows MySQL would reject. Never loaded |
| `expected/` | `demo_expected_results.json` or `expected_errors.json`. Kept outside every source folder |
| `generation_summary.json` | Profile, seed, reference date, expected counts, and row count, size and SHA-256 per file. It is not the T5 batch manifest |

Serialization: UTF-8 and `\n` line endings. Timestamps look like
`2026-12-01T09:00:00.123456Z` and dates like `YYYY-MM-DD`. A null is an empty CSV field or
JSON `null`. CSV files have a header row, and JSON Lines hold one compact object per line
with keys in contract order. IDs are zero-padded strings: `DEP001`, `EMP00001`,
`DOC000001`, `VER0000001`, `REC000001`, `ACT0000001`, `WF0000001`. The demo uses the
section 9 IDs (`DOC001` and so on).

**Safe reruns:** an existing `<output-dir>/<profile>/` is never overwritten; the command
stops with an error. Each run writes to a temporary folder and renames it only after
validation succeeds, so a failed run leaves nothing behind. To regenerate, use a new
`--output-dir`, or remove the old profile folder yourself after checking it.

### 2.3 How the generator keeps data valid and repeatable

1. EMS: departments, then employees, then department heads. The longest-serving active
   employee of each department becomes its head. Every department's first employee is
   active.
2. NumPy (seeded) allocates document statuses, the extra versions per document after
   one initial version each, and the activity count per document, so totals are exact.
3. Each document has its own random stream, derived from the seed and the document's
   position. It produces the document, its chronological versions, its RMS record and
   its activities. This is why output does not depend on the chunk size.
4. Every document bundle is validated before it is written. Checks cover keys, links,
   active actors, the current version against the highest version, size and time
   consistency, compatible archive state, chronological events and workflow order. The
   counts must then match the profile exactly.
5. Faults are injected only after the clean fixture passed validation.

Clean-fixture conventions:

- Owners, version modifiers and activity actors are active employees.
- Resigned and terminated employees exist in EMS but own nothing until a fault uses one.
- Every document has exactly one RMS record, and its archive state is compatible.
- Activities follow this model:
  - `CREATED` on version 1.
  - Workflow attempts on the current version: `SUBMITTED` followed by `APPROVED` or
    `REJECTED`. A resubmission gets a new `workflow_id`.
  - `VIEWED` events without a workflow.

### 2.4 Verifying determinism

Generate the same profile twice into different folders and compare every file:

```bash
.venv/bin/python -m data_generator --profile small --inject-faults --output-dir /tmp/gen-a
.venv/bin/python -m data_generator --profile small --inject-faults --output-dir /tmp/gen-b
(cd /tmp/gen-a/small && find . -type f | sort | xargs sha256sum) > /tmp/gen-a.sha
(cd /tmp/gen-b/small && find . -type f | sort | xargs sha256sum) > /tmp/gen-b.sha
diff /tmp/gen-a.sha /tmp/gen-b.sha && echo "IDENTICAL"
```

Output is reproducible with the locked dependency versions in `requirements-lock.txt`.
Other versions of Faker or NumPy may produce different values.

### 2.5 Faults and the expected-errors manifest

`--inject-faults` copies `clean/` to `faulty/` and changes only the rows below. Each fault
targets a different ACTIVE document, chosen deterministically as the first suitable
document in ID order. `expected/expected_errors.json` has one entry per fault with:

- `dataset`, `variant` and `affected_id` (plus `key_field`)
- `document_id`, `field`
- `expected_rule`, `expected_outcome`
- `clean_value`, `injected_value`
- `notes`, including any secondary effect

It also lists the expected clean and faulty row counts.

| Rule | Change | Outcome | Secondary effect |
|---|---|---|---|
| `DUPLICATE_EVENT` | A document's `CREATED` event repeated as an exact duplicate line | Duplicate | None |
| `INACTIVE_OWNER` | `owner_id` replaced by an existing RESIGNED employee | Kept and flagged | None. No EMS row changes |
| `MISSING_OWNER` | `owner_id` set to null | Kept and flagged | None |
| `INVALID_DATE` | `retention_end_date` set to 30 February of the clean year | Rejected | The document's RMS counterpart is quarantined, which reconciliation must report separately from `MISSING_RMS` (architecture section 20) |
| `MISSING_RMS` | Record of an ACTIVE document removed | Reconciliation issue | None |
| `MISSING_DMS` | Record added for a document ID that was never generated | Reconciliation issue | None |
| `VERSION_GAP` | Version 2 of a document with at least three versions removed | Kept and flagged | None. `current_version` still equals the highest remaining version, and no activity references version 2 |
| `ARCHIVE_CONFLICT` | RMS `archive_status` ACTIVE changed to ARCHIVED | Reconciliation issue | None |
| `NONPOSITIVE_VERSION` | Version row with `version_number` 0, in `test_extracts/` only | Rejected | Never loaded into MySQL |
| `NEGATIVE_SIZE` | Version row with `file_size_kb` -1, in `test_extracts/` only | Rejected | Its version number follows the current one, but it is rejected, so no `VERSION_MISMATCH` |

`INACTIVE_OWNER`, `MISSING_OWNER`, `MISSING_RMS`, `MISSING_DMS` and `ARCHIVE_CONFLICT` are
architecture rule codes. `DUPLICATE_EVENT`, `INVALID_DATE`, `VERSION_GAP`,
`NONPOSITIVE_VERSION` and `NEGATIVE_SIZE` are project codes for behaviour that sections 5
and 18 describe without naming a code. Confirm them when the Silver checks are built (T8).

The faulty DMS rows are still valid for MySQL. The resigned owner, the missing owner and
the version gap can all be loaded (2.6), so that later extraction reads them from the
source database.

### 2.6 Loading DMS fixtures into MySQL

Prerequisites: the T2 tables exist (section 1), `.env` holds the password, and the fixture
has been generated.

```bash
# Classify and insert inside a transaction, then roll back: nothing changes
.venv/bin/python -m data_generator.mysql_loader --profile demo --dry-run

# Load for real
.venv/bin/python -m data_generator.mysql_loader --profile demo

# Faulty DMS variant of the small profile
.venv/bin/python -m data_generator.mysql_loader --profile small --variant faulty
```

Options:

- `--input-dir` (default `data/generated`)
- `--variant` (`clean` or `faulty`, default `clean`)
- `--batch-size` (default 1000)
- `--dry-run`

The loader:

1. Refuses a non-loopback host, or a database outside the allowlist:

   | `MYSQL_DATABASE` | Profiles it accepts |
   |---|---|
   | `document_management_db` (default) | demo, small, scale |
   | `document_management_small_db` | small only |

   After connecting, `SELECT DATABASE()` must return the configured name.
2. Checks that `generation_summary.json` names the requested profile, and that the DMS
   files match their recorded SHA-256 checksums.
3. Opens one transaction with autocommit disabled. It loads `documents` first, then
   `document_versions`, in parameterized batches, with table names from a fixed allowlist.
4. Sorts each fixture row into one of three groups:
   - **inserted:** not yet in the table
   - **unchanged:** an identical row already exists
   - **conflicting:** a row with the same key but different values exists

   It also counts existing rows that are not part of the fixture (`existing_other`).
5. Rolls everything back if there is any conflict or any unrelated row. That prevents
   overwriting business rows and mixing profiles, for example demo rows with small rows,
   or the clean and faulty variants. Any error also rolls everything back.
6. Never issues `UPDATE`, `DELETE`, `TRUNCATE`, `DROP` or DDL. It prints counts, never
   credentials.

Reloading the identical fixture must report `inserted=0` with every row `unchanged`.

The MySQL database holds one fixture at a time. To switch fixtures, someone has to decide
explicitly and remove the rows by hand (versions before documents). The loader never does
that itself.

#### 2.6.1 Isolated small-profile database

`document_management_db` holds the four demo documents, and they must not be changed or
removed. The small fixture therefore goes into a second, allowlisted database that
accepts only the small profile. Nothing in the repository creates it. These steps are
manual, run once by the owner.

**1. As a MySQL administrator** (for example `sudo mysql` or `mysql -u root -p`), check
the account's host part, then create the database and grant only what is needed:

```sql
SELECT user, host FROM mysql.user WHERE user = 'pipeline_user';

CREATE DATABASE document_management_small_db
  CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;

-- Use the host part returned above if it is not 'localhost'.
GRANT CREATE, REFERENCES, SELECT, INSERT
  ON document_management_small_db.* TO 'pipeline_user'@'localhost';

SHOW GRANTS FOR 'pipeline_user'@'localhost';
```

| Privilege | Needed for |
|---|---|
| `CREATE` | `001` and `002`: the two tables and their indexes |
| `REFERENCES` | `002`: the foreign key to `documents` |
| `SELECT` | `003`, the loader's row classification and extraction |
| `INSERT` | The loader |

- No `DROP`, `DELETE`, `UPDATE`, `ALTER`, `INDEX` or global privilege is granted.
- `CREATE DATABASE` without `IF NOT EXISTS` stops with error 1007 if the database
  already exists, so an existing database is never silently reused.
- After the tables exist, the owner may revoke the DDL privileges:
  `REVOKE CREATE, REFERENCES ON document_management_small_db.* FROM 'pipeline_user'@'localhost';`

**2. As `pipeline_user`**, create and check the schema in the new database:

```bash
mysql -h 127.0.0.1 -P 3306 -u pipeline_user -p document_management_small_db < database/001_create_documents.sql
mysql -h 127.0.0.1 -P 3306 -u pipeline_user -p document_management_small_db < database/002_create_document_versions.sql
mysql -h 127.0.0.1 -P 3306 -u pipeline_user -p document_management_small_db < database/003_verify_schema.sql
```

`003` section 1 reports `OK` for both approved databases, `document_management_db` and
`document_management_small_db`, and `UNEXPECTED DATABASE` for any other. The remaining
sections apply unchanged.

**3. Load one variant of the small fixture.** The variable on the command line overrides
`.env` without changing it:

```bash
MYSQL_DATABASE=document_management_small_db .venv/bin/python -m data_generator.mysql_loader --profile small --dry-run
MYSQL_DATABASE=document_management_small_db .venv/bin/python -m data_generator.mysql_loader --profile small
```

The database holds one variant at a time. Loading `--variant faulty` after `clean` is
refused and rolled back, because the owner rows differ. Choose the variant to keep
before loading. Demo and scale loads into this database are refused before connecting.

The opt-in integration tests (1.7) still run only against `document_management_db`.

After loading, run `003_verify_schema.sql` (section 1.6) to see the exact row counts.
Then rerun `001` and `002` and compare the counts. This was done with the demo fixture
(section 2.7): it covers a populated `documents` table, while `document_versions` stayed
empty.

### 2.7 Observed results

#### Owner's local verification (WSL, MySQL 8.0.46)

All runs used seed 42 and reference date 2026-12-30. Generated data and evidence files are
kept out of Git.

| Check | Result |
|---|---|
| `demo` generation | 2 departments, 3 employees, 4 documents |
| Demo load into MySQL | Successful |
| Demo load repeated | 0 inserted, 4 unchanged, 0 conflicting |
| `small` generation | All six datasets, clean and faulty variants; fault injection verified |
| `small` loader dry runs (`clean` and `faulty`) | Successful. Dry runs roll back, so no small rows were loaded |
| `scale` generation (clean, chunk size 1,000) | 50 / 5,000 / 100,000 / 250,000 / 100,000 / 500,000 rows, 955,050 in total; clean fixture validated |
| `scale` run times | First run 38.847 s, second run 38.175 s, both exit code 0 |
| `scale` reproducibility | Recursive file comparison of the two runs: identical |
| `scale` disk usage | 244 MB (`du`) |
| DDL rerun with the demo rows loaded | `001` and `002` each printed note 1050 and exited with 0. All four documents preserved unchanged; `document_versions` remained empty |
| Full test suite with `RUN_MYSQL_INTEGRATION=1` | 229 passed in 9.26 s (190 unit and 39 integration tests), with the demo rows present |
| `ruff check .`, `ruff format --check .`, `pip check` | Passed |

The two scale timings are repeated runs of unchanged code, not an optimization. No scale
data was loaded into MySQL, and no fault-injected scale run is recorded here.

#### Owner's isolated small-profile database (T5)

| Check | Result |
|---|---|
| `document_management_small_db` created (2.6.1) | Created as a separate database |
| Original `document_management_db` | Preserved: the demo rows were not changed or removed |
| Faulty small-profile load into `document_management_small_db` | Committed successfully |
| Repeated dry run of the same load | 0 new inserts and 0 conflicts |

Only the faulty variant is loaded in the small database, so it holds one variant, as
2.6.1 requires.

#### Development session (temporary folders)

| Check | Result |
|---|---|
| `demo` generated twice | 5 files, identical SHA-256 |
| `small --inject-faults` generated twice | 15 files, identical SHA-256 |
| `small` clean counts | 10 / 100 / 1,000 / 2,500 / 1,000 / 5,000 |
| `small` faulty counts | versions 2,499, records 1,000 (one removed, one orphan added), activities 5,001 |
| `small` generation time | under 1 s, peak memory about 47 MB |
| Reduced scale slice (10% of scale volumes, with faults, chunk 1000) | 4.8 s, peak memory about 54 MB, 50 MB on disk |
| Unit tests (`pytest -q`) | 190 passed, 39 skipped (MySQL integration tests are opt-in) |
| `ruff check .`, `ruff format --check .` | Passed |

Fault targets for `small` with seed 42 and reference date 2026-12-30:

| Rule | Affected ID | Document |
|---|---|---|
| `DUPLICATE_EVENT` | ACT0000001 | DOC000001 |
| `VERSION_GAP` | VER0000004 | DOC000002 |
| `INACTIVE_OWNER` | DOC000005 (owner EMP00030 → EMP00019) | DOC000005 |
| `MISSING_OWNER` | DOC000006 (owner EMP00098 → null) | DOC000006 |
| `INVALID_DATE` | REC000007 (2027-11-17 → 2027-02-30) | DOC000007 |
| `MISSING_RMS` | REC000010 removed | DOC000010 |
| `ARCHIVE_CONFLICT` | REC000014 | DOC000014 |
| `MISSING_DMS` | REC001001 | DOC001001 (absent) |
| `NONPOSITIVE_VERSION`, `NEGATIVE_SIZE` | VER0002501, VER0002502 (test extract) | DOC000016 |

**Not yet executed:**

- Loading the small or scale profile into MySQL (only small dry runs were run).
- A DDL rerun with rows in `document_versions`.
- Fault injection at scale volume.
- Anything on Databricks, and GitHub CI for the T3 pull request.

### 2.8 Known limitations

- Activities reference only version 1 (`CREATED`) and the current version. Middle
  versions carry no events, so a version gap causes no second fault.
- Every department in the clean fixture is ACTIVE. The `INACTIVE` department status is
  valid, but it is not generated.
- The demo ignores `--seed`. Its dates move with `--reference-date`.
- The clean scale profile uses 244 MB on disk (measured). With `--inject-faults`, the
  faulty copy roughly doubles that. This is an estimate; it was not measured.
- The loader loads a whole profile in one transaction, about 350,000 rows for scale.
  That has not been tried on MySQL.
- The database holds one fixture at a time. While the demo rows are loaded, loading
  `small` is refused as unrelated existing data (2.6).
- Fault rule codes that are not in the architecture (2.5) still need to be confirmed in T8.

### 2.9 Troubleshooting

| Message | Cause and fix |
|---|---|
| `... already exists ... never overwritten` | The profile folder exists. Use a new `--output-dir`, or remove the folder after checking it |
| `FixtureValidationError` | A generated row broke a clean-fixture rule. Nothing was written. Report the listed problems |
| `FaultSelectionError` | A profile is too small for the faults. This only happens with custom volumes |
| `Load refused: ... does not match its recorded checksum` | A fixture file was edited after generation. Regenerate it |
| `Load refused: ... holds profile ...` | `--profile` does not match the folder's summary |
| `Load refused: ... conflicting ... unrelated` | The database holds different or other rows. Nothing was changed. See 2.6 |
| `MySQL error <errno>` | The load was rolled back. See 1.11 for error codes |

## 3. RMS mock API (T4)

### 3.1 Purpose and boundaries

The API simulates the Records Management System, an independent upstream source, over
local HTTP (architecture sections 2 and 14). It serves one generated records file as an
immutable snapshot. It does not connect to MySQL, reads no `.env` and needs no
credentials.

The T5 extractor (section 4) is responsible for client-side behaviour. The API does not
simulate any of these failures:

- Retrying timeouts, HTTP 429 and transient 5xx responses at most three times with
  increasing delays, and honouring `Retry-After`.
- Stopping on repeated page numbers, missing keys, changed totals or incomplete counts.
- Writing batch manifests.

### 3.2 Prerequisites

Generate the fixture you want to serve (section 2.2). The API reads:

| `RMS_PROFILE` / `RMS_VARIANT` | File, under `RMS_DATA_DIR` (default `data/generated`) |
|---|---|
| `small` / `clean` (default) | `small/clean/rms/records.jsonl` (1,000 records) |
| `small` / `faulty` | `small/faulty/rms/records.jsonl` (1,000 records with the RMS faults of 2.5) |
| `scale` / `clean` | `scale/clean/rms/records.jsonl` (100,000 records) |
| `scale` / `faulty` | `scale/faulty/rms/records.jsonl`, only if generated with `--inject-faults` |

`RMS_PROFILE=demo` stops the command with a configuration error: the demo fixture has no
RMS data, and the API never silently serves another profile. Unknown profiles or
variants are refused the same way.

### 3.3 Start and stop

```bash
.venv/bin/python -m api                                  # small/clean
RMS_VARIANT=faulty .venv/bin/python -m api               # small/faulty
RMS_PROFILE=scale .venv/bin/python -m api                # scale/clean
RMS_DATA_DIR=/path/to/output .venv/bin/python -m api     # another generator --output-dir
```

The server always binds to `127.0.0.1:8000`; use `--port` to change only the port. The
fixture is loaded once at startup. The log shows
`Serving <n> RMS records from fixture <profile>/<variant>`, or an error explaining why
the fixture is unavailable. Stop the server with Ctrl+C. Restart it to serve a
regenerated or different fixture: a running server never rereads its file.

`python -m api` starts Uvicorn with the application factory
`api.main:create_app`. It never binds to `0.0.0.0`. Databricks cannot reach this
service, and it must never be exposed publicly (section 15).

### 3.4 Endpoints

| URL | Result |
|---|---|
| `http://127.0.0.1:8000/health` | 200 `{"status": "ok", "profile": "small", "variant": "clean"}`, or 503 `{"status": "unavailable", "detail": ..., "profile": ..., "variant": ...}`. `profile` and `variant` were added in T5 (4.7) |
| `http://127.0.0.1:8000/api/records` | One page: `items`, `page`, `limit`, `total`, `next_page` |
| `http://127.0.0.1:8000/api/records/{document_id}` | One record by DMS `document_id` |
| `http://127.0.0.1:8000/docs` | Swagger UI |
| `http://127.0.0.1:8000/redoc` | ReDoc |
| `http://127.0.0.1:8000/openapi.json` | OpenAPI schema |

`/docs` and `/redoc` load their JavaScript from a public CDN in the browser. The API
itself makes no outbound connections.

### 3.5 Pagination and filters

- **Order:** `last_updated` ascending, then `record_id`. Records updated at the same
  instant are ordered by `record_id`, so every page is stable.
- **Parameters:** `page` of at least 1 (default 1). `limit` from 1 to 1000 (default 100).
- **Filters:** `updated_from` is inclusive and `updated_before` is exclusive. Both are
  ISO 8601 UTC with a time part and `Z` or `+00:00`, for example
  `2026-01-01T00:00:00Z`. They apply before pagination, and `total` counts the filtered
  records.
- **Paging:** `next_page` is `page + 1` while more records remain, and `null` on the last
  page. A page beyond the end returns `"items": []`, the filtered `total`, and
  `"next_page": null`.
- **HTTP 422 with no echoed input:**
  - `page` below 1, `limit` outside 1 to 1000, or non-integer values.
  - Unknown parameters.
  - Timestamps without a time zone, with a non-UTC offset, date-only, as Unix seconds,
    or otherwise unparseable.
  - `updated_from` equal to or later than `updated_before`.

```bash
# Page through everything, 250 records at a time
curl "http://127.0.0.1:8000/api/records?page=1&limit=250"

# First half of 2026 only
curl "http://127.0.0.1:8000/api/records?updated_from=2026-01-01T00:00:00Z&updated_before=2026-07-01T00:00:00Z"

# Same, with +00:00 (URL-encode + as %2B)
curl "http://127.0.0.1:8000/api/records?updated_from=2026-01-01T00:00:00%2B00:00"

# One document's registration, and the faulty feed's impossible date
curl "http://127.0.0.1:8000/api/records/DOC000007"
```

### 3.6 Source values and fixture errors

Records are served as the exact JSON text of the source file. When loading, the API
checks the structure it depends on:

- every line is a JSON object with exactly the nine contract fields;
- `record_id` and `document_id` are non-empty strings, and `record_id` is unique;
- `last_updated` is a UTC timestamp;
- the other fields are a string, integer, Boolean or null as delivered. No type is
  converted, so `legal_hold: "yes"` stays a string.

A structural failure leaves the server running, with `/health` and the record endpoints
returning 503 and the reason in the server log only. Business-quality faults are
served unchanged for downstream detection, for example `retention_end_date:
"2027-02-30"` (`INVALID_DATE`, DOC000007 in small/faulty).

| Case | Response |
|---|---|
| Document with no record (for example `MISSING_RMS`, DOC000010 in small/faulty) | 404 `{"detail": "No record for this document"}` |
| Lookup by `record_id` instead of `document_id` | 404 |
| `document_id` longer than 20 characters | 422 |
| Two records for one document (a source fault) | 409 on lookup; the list still serves both |

### 3.7 Tests

```bash
.venv/bin/python -m pytest tests/unit/test_rms_api.py tests/unit/test_rms_api_settings.py -v
```

The tests use FastAPI's `TestClient` inside the test process, with fixtures written to
temporary folders. They need no generated data, running server, MySQL or network, so
they also run in GitHub Actions. One test uses the small profile, which the test session
generates in a temporary folder.

When `TestClient` is imported, the locked Starlette version prints
`StarletteDeprecationWarning: Using httpx with starlette.testclient is deprecated`. It
is informational: the tests pass. The warning is not suppressed, and changing
dependencies is outside T4.

### 3.8 Live server check

Run from the project root. Use two terminals: one for the server, one for the requests.

1. Terminal 1: start the server with `.venv/bin/python -m api` (small/clean). Wait for
   the log line `Serving 1000 RMS records from fixture small/clean` and the Uvicorn line
   `Uvicorn running on http://127.0.0.1:8000`.
2. Terminal 2:

   ```bash
   curl -i http://127.0.0.1:8000/health                                   # 200, "status":"ok" (T5 adds profile and variant)
   curl "http://127.0.0.1:8000/api/records?page=1&limit=100"               # first page, next_page 2
   curl "http://127.0.0.1:8000/api/records?page=10&limit=100"              # last page, next_page null
   curl -i "http://127.0.0.1:8000/api/records?page=0"                      # 422
   curl -i http://127.0.0.1:8000/api/records/DOC000001                     # 200
   curl -i http://127.0.0.1:8000/api/records/DOC999999                     # 404
   curl "http://127.0.0.1:8000/api/records?updated_from=2025-01-01T00:00:00Z&updated_before=2026-01-01T00:00:00Z&limit=1"
   ```

   Open `http://127.0.0.1:8000/docs`, `/redoc` and `/openapi.json` in a browser.
3. Page through all ten pages of 100 and check that the 1,000 `record_id` values are
   unique and that repeating a request returns the same order.
4. Stop the server with Ctrl+C in terminal 1, then restart it with the faulty fixture:
   `RMS_VARIANT=faulty .venv/bin/python -m api`. Check:

   ```bash
   curl http://127.0.0.1:8000/api/records/DOC000007     # retention_end_date "2027-02-30"
   curl -i http://127.0.0.1:8000/api/records/DOC000010  # 404, no RMS record
   curl -i http://127.0.0.1:8000/api/records/DOC001001  # 200, orphan registration
   curl http://127.0.0.1:8000/api/records/DOC000014     # archive_status "ARCHIVED"
   curl "http://127.0.0.1:8000/api/records?limit=1"      # total 1000
   ```

5. Stop the server with Ctrl+C. Check that nothing still listens on the port with
   `ss -ltnp 'sport = :8000'`.

### 3.9 Observed results

#### Owner's live verification (WSL, Uvicorn on 127.0.0.1:8000)

Small clean fixture (`python -m api`):

| Check | Result |
|---|---|
| Startup | Uvicorn started on `127.0.0.1:8000` |
| `GET /health` | HTTP 200 |
| `/docs`, `/redoc`, `/openapi.json` | All accessible |
| Full traversal | 1,000 unique records across 10 pages of 100 |
| Ordering | Stable sorting verified |
| First and last page | Verified; the final `next_page` was `null` |
| `GET /api/records/{document_id}` | HTTP 200 for an existing document |
| Invalid `page` | HTTP 422 |
| Unknown document | HTTP 404 |
| UTC timestamp filters | Verified; calendar year 2025 (`updated_from=2025-01-01T00:00:00Z`, `updated_before=2026-01-01T00:00:00Z`) returned 298 records |

Small faulty fixture (`RMS_VARIANT=faulty python -m api`):

| Check | Result |
|---|---|
| DOC000007 | Invalid date `2027-02-30` preserved |
| DOC000010 | HTTP 404, as expected (no RMS record) |
| DOC001001 | HTTP 200 for the orphan registration (no matching DMS document) |
| DOC000014 | `archive_status` `ARCHIVED`, as expected |
| Total | 1,000 records |

All live checks on both fixtures passed.

#### Automated checks (T4 implementation session)

| Check | Result |
|---|---|
| Full suite `pytest -q` | 289 passed, including 99 new API tests; 39 skipped (MySQL integration tests are opt-in); 1 Starlette deprecation warning |
| `ruff check .`, `ruff format --check .` | Passed |
| `pip check` | No broken requirements |
| In-process, small/clean and small/faulty | Health ok, total 1000. DOC000007 served `2027-02-30` from faulty and `2027-11-17` from clean. DOC000010 returned 404 from faulty |
| In-process, scale/clean | Startup load about 3.2 s; one 1,000-record page about 15 ms; peak process memory about 138 MB |

The scale figures are single in-process measurements, not benchmarks. The scale fixture
was not served through a live Uvicorn server. T4 was merged through pull request #9.

### 3.10 Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `[Errno 98] address already in use` | Port 8000 is taken. Find the process with `ss -ltnp 'sport = :8000'` and stop it if it is yours, or run `python -m api --port 8001` and set `RECORDS_API_URL=http://127.0.0.1:8001` for the extractor |
| `Configuration error: RMS_PROFILE=demo is not available` | Use `small` or `scale` |
| `/health` returns 503 | The fixture is missing or malformed. Check the server log line `RMS fixture ... unavailable: ...`, then generate the profile (2.2) and restart |
| 422 on a timestamp | Add `Z` or `+00:00` and a time part, and URL-encode `+` as `%2B` |
| Data looks stale after regenerating | The snapshot is loaded once. Restart the server |

## 4. Data extraction (T5)

### 4.1 Purpose and boundaries

`python -m ingestion` reads the four source systems and writes one immutable batch per
delivery to `data/extracted/<batch_id>/` (architecture sections 4 and 15). It is a local
WSL step only.

What extraction does not do:

- It changes no source system and applies no Silver rules.
- It uploads nothing to Databricks. The batch is the handoff for the manual transfer
  (4.11) and for the future Bronze load (T6).

**Status:**

- Implementation and local verification are complete.
- The owner extracted and verified a live demo batch and a live faulty small batch on
  WSL (4.10).
- Merged through PR #10.
- No scale extraction and no Databricks step have been performed.

### 4.2 Source mapping

| Dataset | System | Access | Batch file | Demo | Full |
|---|---|---|---|---|---|
| departments | EMS | CSV drop `ems/departments.csv`, copied byte for byte | `departments.csv` | Yes | Yes |
| employees | EMS | CSV drop `ems/employees.csv`, copied byte for byte | `employees.csv` | Yes | Yes |
| documents | DMS | MySQL `documents`, read-only | `documents.parquet` | Yes | Yes |
| document_versions | DMS | MySQL `document_versions`, same snapshot | `document_versions.parquet` | No | Yes |
| records | RMS | `GET /api/records`, every page | `records.jsonl` | No | Yes |
| document_activities | WMS | JSON Lines drop `wms/document_activities.jsonl`, copied byte for byte | `document_activities.jsonl` | No | Yes |

The drops are read from `<source-dir>/<profile>/<variant>/`, by default
`data/generated/<profile>/<variant>/` as written by the generator. DMS rows come only
from MySQL and RMS records only from the API. The generator's `dms/*.jsonl` and
`rms/records.jsonl` files are never read by the extractor.

How each source is handled:

- **EMS CSV:**
  - The file is copied unchanged and hashed while it is copied.
  - pandas then reads the copy as text with no null conversion. It checks the header
    against the contract and counts records; quoted fields that span lines count as one
    record.
  - The csv module checks that every record has the header's field count, because pandas
    pads short rows silently.
  - A UTF-8 byte order mark, invalid UTF-8 or a wrong header stops the extraction.
  - Leading zeroes, empty (null) fields and the original quoting are preserved, because
    the bytes are not rewritten.
- **DMS MySQL:**
  - One `READ ONLY` transaction `WITH CONSISTENT SNAPSHOT` at `REPEATABLE READ` covers
    both tables. It is rolled back at the end, because nothing is ever written.
  - Queries are fixed: an allowlisted table, an explicit column list and `ORDER BY` the
    primary key.
  - Rows are fetched `--chunk-size` at a time from an unbuffered cursor, and each chunk
    becomes one Parquet row group, so memory stays bounded.
  - Parquet types follow the DDL:

    | MySQL | Parquet |
    |---|---|
    | VARCHAR, TEXT | string |
    | INT | int32 |
    | BIGINT | int64 |
    | DATE | date32 |
    | DATETIME(6) | `timestamp[us, tz=UTC]` |

    Values are not shifted: DATETIME already holds UTC.
  - NULL stays null. A NULL in a NOT NULL column, or a value of the wrong type, stops
    the extraction.
- **RMS API:** see 4.7. Items are written as received, one compact JSON object per line.
  Values, spellings and key order are unchanged, so faults such as
  `retention_end_date: "2027-02-30"` and `legal_hold: "yes"` reach Silver.
- **WMS JSON Lines:**
  - The file is copied line by line, unchanged.
  - Each line must be one UTF-8 JSON object. A blank line, an array or invalid JSON stops
    the extraction with the line number.
  - Nested `details`, the duplicated event and unknown fields are preserved.

### 4.3 Prerequisites

| Mode | Needs |
|---|---|
| Demo (`--profile demo`) | The demo fixture in `data/generated/demo/` (2.2); MySQL holding the four demo documents (2.6); `MYSQL_PASSWORD` in the environment or `.env` |
| Full (`--profile small` or `scale`) | The profile's fixture in `data/generated/<profile>/` (generated with `--inject-faults` for `--variant faulty`); the profile's bound database (4.7) holding **the same variant**, selected with `MYSQL_DATABASE` (small: `document_management_small_db`, 2.6.1); the RMS API running with the same `RMS_PROFILE` and `RMS_VARIANT` (3.3), which extraction checks through `/health`; `RECORDS_API_URL` if the API is not on `http://127.0.0.1:8000` |

Demo extraction needs no RMS API, WMS file or `document_versions` rows.

### 4.4 Commands

```bash
python -m ingestion extract --profile demo
python -m ingestion extract --profile small
python -m ingestion extract --profile small --variant faulty
python -m ingestion extract --profile scale --chunk-size 5000 --page-size 1000
python -m ingestion extract --profile demo --batch-id demo-001 --output-dir /tmp/batches
python -m ingestion verify --batch-id demo-001 --output-dir /tmp/batches
python -m ingestion --help
python -m ingestion extract --help
python -m ingestion verify --help
```

| Option | Default | Notes |
|---|---|---|
| `--profile` | required | `demo` (3 inputs), `small` or `scale` (6 inputs) |
| `--variant` | `clean` | `clean` or `faulty`; `--profile demo --variant faulty` is refused with exit code 2 |
| `--batch-id` | `demo-<UTC>` or `<profile>-<variant>-<UTC>`, for example `small-faulty-20270101T101500Z` | 1–64 letters, digits, `-` or `_`, starting with a letter or digit |
| `--output-dir` | `data/extracted` | Also used by `verify` |
| `--source-dir` | `data/generated` | Parent of the EMS and WMS drops |
| `--chunk-size` | 1000 | 1 to 100,000 |
| `--page-size` | 1000 | 1 to 1000 |

**Exit codes:**

- `0`: published and verified.
- `1`: extraction or verification failed, or a configuration value is missing (checked
  before any connection).
- `2`: invalid arguments or an unsafe batch ID.

A successful extraction prints:

- the batch ID and mode, for example `demo (3 inputs)` or `full (6 inputs)`
- the profile, variant, `as_of_utc` and `run_id`
- one line per dataset: source system, rows, bytes and full SHA-256
- the number of RMS pages and retries
- the cross-source overlap figures (informational, 4.7)
- `Verification: PASSED (<n> files)`

### 4.5 Batch layout and manifest

```text
data/extracted/
├── demo-20270101T101500Z/
│   ├── departments.csv
│   ├── employees.csv
│   ├── documents.parquet
│   └── manifest.json                  # written last
└── small-faulty-20270101T101500Z/
    ├── departments.csv
    ├── employees.csv
    ├── documents.parquet
    ├── document_versions.parquet
    ├── records.jsonl
    ├── document_activities.jsonl
    └── manifest.json                  # written last
```

While an attempt runs, its files are in `data/extracted/.staging/<batch_id>.<run_id>/`.
That folder is removed when the attempt publishes or fails.

| Manifest field | Meaning |
|---|---|
| `schema_version` | `1` |
| `batch_id` | The immutable delivery ID; equals the folder name |
| `run_id` | A new 32-character hexadecimal ID for every attempt |
| `profile`, `mode` | `demo`/`demo`, or `small`/`full` and `scale`/`full` |
| `variant` | `clean` or `faulty` (demo: `clean`) |
| `as_of_utc` | Start of the extraction, UTC, e.g. `2027-01-01T10:15:00Z` |
| `files` | One entry per dataset, in dependency order |
| `files[].dataset`, `file`, `source_system` | Dataset name, fixed file name in the batch folder, and `EMS`, `DMS`, `RMS` or `WMS` |
| `files[].bytes`, `row_count`, `sha256` | Size, records counted during extraction, and SHA-256 of the file's bytes |

The manifest never holds credentials, host names, absolute paths, the generator's
`generation_summary.json` or expected answers. The demo manifest never lists the three
full-mode datasets, so it cannot be mistaken for a six-input run (architecture
section 8).

### 4.6 Verification

`python -m ingestion verify --batch-id <batch_id>` uses only the batch folder, so it
also works on a copied batch. It checks, in order:

1. **Manifest structure:**
   - exact top-level keys
   - schema version
   - `batch_id` matching the folder
   - run ID format
   - profile and mode agreeing
   - a valid variant
   - a UTC `as_of_utc`
2. **Dataset list:**
   - every dataset the mode requires is listed
   - no dataset is listed twice
   - nothing unexpected is listed, such as `records` in a demo batch
   - each entry has exactly six keys and the fixed file name (`../x`, `/etc/x` and `a/b`
     are refused)
   - the correct source system
   - non-negative integer sizes and counts
   - a 64-character lowercase SHA-256
3. **Files:**
   - each file exists as a regular file, not a link, with the recorded size
   - no unlisted file is present
4. **SHA-256** of the original bytes, **before** anything is parsed.
5. **Independent counts:**
   - CSV with Python's csv module (header excluded, blank lines skipped, quoted line
     breaks handled)
   - JSON Lines as one object per line
   - Parquet from the file metadata, after checking the schema against the contract

Every problem is listed. Any problem gives `Verification: FAILED` and exit code 1.
Extraction runs the same verification on the staged batch before publishing, and again
on the published batch.

### 4.7 Failure handling

| Situation | Behaviour |
|---|---|
| Missing configuration value | Stops before connecting; names the key, never the value |
| Missing EMS or WMS drop | Stops before connecting |
| Batch ID already published | Refused; the existing batch is not touched. Choose a new `--batch-id` |
| Unsafe batch ID | Refused before any work |
| RMS timeout, 429, 500, 502, 503, 504 | Retried at most 3 times after 1 s, 2 s and 4 s. `Retry-After` (seconds or HTTP date) is honoured as a minimum; more than 60 s fails instead of waiting |
| Other HTTP status (including redirects) or a connection error | Fails at once |
| Page with missing keys, wrong `page` or `limit`, changed `total`, invalid `next_page`, a record seen on an earlier page, a short page with a `next_page`, or a final count different from `total` | Fails; partial records are discarded |
| MySQL error | `MySQL error <errno>: <message>`; no settings are printed |
| A dataset with zero records | Fails: an empty full snapshot is not published (architecture section 19) |
| `MYSQL_DATABASE` not bound to the profile | Refused before any connection (below) |
| Connected database differs from `MYSQL_DATABASE` | Refused after `SELECT DATABASE()`, before any table is read |
| RMS API serves another profile or variant, or reports none | Refused before MySQL is contacted (below) |

**Source-profile verification.** The checks are deterministic, run before any source is
read, and never depend on data quality.

| Source | Check |
|---|---|
| EMS, WMS | The drop folder is `<source-dir>/<profile>/<variant>/` |
| DMS | `MYSQL_DATABASE` must be the profile's bound database, and the server must confirm it with `SELECT DATABASE()` |
| RMS | `GET /health` must report `"profile"` and `"variant"` equal to `--profile` and `--variant`. Restart the API with matching `RMS_PROFILE` and `RMS_VARIANT` otherwise |

| Profile | Bound database |
|---|---|
| demo | `document_management_db` |
| small | `document_management_small_db` |
| scale | `document_management_db` (shared with demo; the loader lets it hold one profile at a time) |

**Cross-source overlap (informational).** After extraction, the summary prints how many
keys of one source are found in another. The figures never block a batch, because
legitimate faults lower them by design: the faulty small fixture shows 999/1000 for RMS
records in DMS and for DMS documents with a record.

| Measure | Mode |
|---|---|
| DMS documents whose `department_id` is in EMS departments | Both |
| DMS documents whose `owner_id` (when not null) is in EMS employees | Both |
| RMS records whose `document_id` is in DMS documents | Full |
| DMS documents with an RMS record | Full |
| WMS activity documents that are in DMS documents | Full |

**Remaining limits, which stay operator rules:**

- **The variant in MySQL:** the database does not record whether it holds clean or
  faulty rows. A clean database extracted with `--variant faulty` is therefore not
  detected.
- **Demo versus scale:** both use the default database, so extraction cannot tell which
  of the two it holds. The empty-versions rule stops a demo database from passing as
  scale today.

Keep MySQL, `RMS_VARIANT` and `--variant` in step.

A failed attempt deletes its staging folder. No manifest and no batch folder appear, and
earlier batches are unchanged.

### 4.8 Tests

```bash
python -m pytest tests/unit/test_ingestion_extract.py tests/unit/test_ingestion_sources.py \
  tests/unit/test_ingestion_rms.py tests/unit/test_ingestion_verify.py \
  tests/unit/test_ingestion_cli.py -v
```

| File | Covers |
|---|---|
| `test_ingestion_extract.py` | Demo and full batches end to end: exact files and counts, byte-identical drops, Parquet types, faults preserved, refusal to mix demo MySQL data with small sources, duplicate batch IDs, unsafe IDs, cleanup after failure, chunking |
| `test_ingestion_sources.py` | DMS SQL, read-only snapshot, types, nulls, microseconds, chunks and contract violations; CSV multiline quoting, leading zeroes, BOM and ragged rows; JSON Lines nesting, duplicates and structure errors |
| `test_ingestion_rms.py` | Pagination, final page, timeouts, 429 and 5xx retries, `Retry-After`, non-retryable errors, missing keys, changed totals, repeated and overlapping pages, incomplete counts, sanitized errors |
| `test_ingestion_verify.py` | Valid batches, missing and corrupted files, wrong sizes, checksums and counts, schema changes, unexpected and duplicate entries, unsafe names, manifest header errors |
| `test_ingestion_cli.py` | Help, argument validation, summaries, exit codes, configuration errors before connecting, credential-free MySQL and RMS errors, profile and database mismatches |

Source-profile verification is covered in `test_ingestion_extract.py`, with unbound
databases, a misrouted connection, API fixture mismatches, and overlap that is reported
but never enforced. It is also covered in `test_ingestion_rms.py` (`check_fixture`) and
`test_ingestion_sources.py` (`SELECT DATABASE()`). `test_verify_schema_sql.py` checks
that `003_verify_schema.sql` approves exactly the two databases and stays read-only.

How the sources are simulated:

- **MySQL** is a fake connection holding the rows of a fixture generated in a temporary
  folder.
- **The RMS API** is the real FastAPI application, reached through a Requests adapter
  that calls it in-process with `TestClient`.
- **The RMS client tests** use scripted responses.

No test reads `.env`, contacts MySQL, starts Uvicorn or uses the network, so they run in
GitHub Actions. **They do not prove a live extraction** (4.9).

### 4.9 Live verification (owner)

The owner ran the demo steps and the faulty small run below. The results are in 4.10.
The refusal check and the clean small run are documented procedures; no result is
recorded for them.

**Demo extraction** against the local MySQL database, which holds the four demo
documents:

```bash
ls data/generated/demo/clean/ems                 # departments.csv, employees.csv
python -m ingestion extract --profile demo --batch-id demo-live-001
python -m ingestion verify --batch-id demo-live-001
ls -la data/extracted/demo-live-001              # 3 data files and manifest.json
cat data/extracted/demo-live-001/manifest.json
python -m ingestion extract --profile demo --batch-id demo-live-001   # refused, exit 1
ls -a data/extracted                             # no .staging folder left behind
git status --short                               # nothing under data/ appears
```

Expected results:

- Counts of departments 2, employees 3 and documents 4.
- `Verification: PASSED (3 files)`.
- The second extract reports `already exists and is never overwritten`.
- The database is unchanged: only SELECT statements run, inside a read-only
  transaction.

**Full extraction, safe refusal check.** This runs against the same database while it
still holds only the demo documents. Start the API in terminal 1 with
`python -m api` (small/clean), then in terminal 2:

```bash
python -m ingestion extract --profile small --batch-id small-live-check; echo "exit $?"
ls -a data/extracted                             # no small-live-check, no .staging
```

Expected: exit 1, no batch folder or staging folder, and no MySQL connection. The
message is `Profile small is extracted only from MySQL database
'document_management_small_db'; set MYSQL_DATABASE=document_management_small_db`.

The default `MYSQL_DATABASE` names the demo database, so the demo rows are never read
for a small batch.

**Full extraction, positive run.** This uses the isolated small database (2.6.1), which
holds one variant. The API (`RMS_VARIANT`) and `--variant` must match the loaded
variant. With the clean variant loaded, start `python -m api` in terminal 1, then in
terminal 2:

```bash
MYSQL_DATABASE=document_management_small_db python -m ingestion extract --profile small --batch-id small-clean-live-001
python -m ingestion verify --batch-id small-clean-live-001
```

With the faulty variant loaded instead, start `RMS_VARIANT=faulty python -m api`, then:

```bash
MYSQL_DATABASE=document_management_small_db python -m ingestion extract --profile small --variant faulty --batch-id small-faulty-live-001
python -m ingestion verify --batch-id small-faulty-live-001
```

Expected:

- Counts 10 / 100 / 1,000 / 2,500 / 1,000 / 5,000 for clean.
- 2,499 versions and 5,001 activities for faulty.
- The demo database is not touched.
- An API serving another variant is refused, for example `RMS API serves fixture
  small/clean, but small/faulty was requested`.
- A MySQL database loaded with the other variant is not detected (4.7), so load the
  variant you extract.

### 4.10 Observed results

#### Owner's live verification (WSL, local MySQL 8.0, Uvicorn on 127.0.0.1)

**Demo batch `demo-live-001`** (MySQL `document_management_db`):

| Check | Result |
|---|---|
| Records | Departments 2, employees 3, documents 4 |
| `python -m ingestion verify --batch-id demo-live-001` | All three files verified |
| Second extraction with the same batch ID | Rejected (`already exists and is never overwritten`) |
| Verify on a corrupted temporary copy of a CSV | Rejected |
| Original batch after those checks | Intact |

**Full batch `small-faulty-live-001`** (MySQL `document_management_small_db`, RMS API
serving small/faulty, `--chunk-size 500`, `--page-size 100`):

| Dataset | Source | Records |
|---|---|---:|
| departments | EMS | 10 |
| employees | EMS | 100 |
| documents | DMS | 1,000 |
| document_versions | DMS | 2,499 |
| records | RMS | 1,000 |
| document_activities | WMS | 5,001 |
| **Total** | | **9,610** |

| Check | Result |
|---|---|
| Independent verification | All six files verified; SHA-256 checksums and record counts matched the manifest |
| RMS pagination | 10 pages of 100 records, 0 retries |
| MySQL chunk size | 500 |
| RMS/DMS overlap (informational) | 99.9%, consistent with the injected faults: one missing registration and one orphan record |

The 2,499 versions (one removed for the version gap) and 5,001 activities (one duplicated
event) are the expected faulty counts from 2.5.

**Final local checks (owner):**

| Check | Result |
|---|---|
| `pytest` | 593 passed in 18.62 s, 0 failed, 0 skipped, 1 existing Starlette deprecation warning. 593 equals the 554 unit tests plus the 39 opt-in MySQL integration tests |
| `ruff check .` | Passed |
| `ruff format --check .` | Passed, 57 files already formatted |
| `pip check` | Passed |
| Git | Generated and extracted data excluded |

Not performed: a clean small live run, a scale extraction, the manual transfer (4.11)
and any Databricks step.

#### Automated checks (T5 implementation session, simulated sources)

| Check | Result |
|---|---|
| Extraction tests | 234 passed (the five `test_ingestion_*.py` files) |
| Full suite `pytest -q` | 554 passed, 39 skipped (MySQL integration tests are opt-in), 1 Starlette deprecation warning. Earlier counts were 496, then 520 after the small-database loader tests |
| Demo batch from the demo fixture (fake MySQL) | 2 / 3 / 4 records, 4 files, verification passed |
| Full batch from the small fixture (fake MySQL, in-process API) | Clean 10 / 100 / 1,000 / 2,500 / 1,000 / 5,000; faulty versions 2,499 and activities 5,001; verification passed |

### 4.11 Manual transfer to Databricks

The step-by-step upload procedure is in [5.5](#55-upload-a-batch). In summary, from
architecture section 15:

1. Run `python -m ingestion verify --batch-id <batch_id>` and continue only if it
   passes.
2. Confirm access to the configured volume by uploading one tiny test file first. If
   access fails, record the exact permission error before choosing another method.
3. Upload the data files to `<volume>/batches/<batch_id>/`.
4. Upload `manifest.json` **last**, so a reader never sees a manifest for files that
   have not arrived.
5. Verify presence, sizes, counts and checksums again on the Databricks side (T6
   preflight).

Never expose the laptop's MySQL or API publicly; Databricks cannot reach WSL `localhost`.

### 4.12 Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `Configuration error: Missing required configuration value: MYSQL_PASSWORD` | Set it in the environment or the private `.env` (never in arguments) |
| `Source file for departments not found` | Generate the profile (2.2) or pass `--source-dir` |
| `already exists and is never overwritten` | Batches are immutable. Use a new `--batch-id` |
| `Invalid batch ID` | Use 1–64 letters, digits, `-` or `_`, starting with a letter or digit |
| `RMS API request for /health failed (ConnectionError)` | Start the API (3.3) or set `RECORDS_API_URL` |
| `RMS API returned HTTP 503 ... gave up after 3 retries` | The API has no usable fixture. Check its log and restart it with the right `RMS_PROFILE` and `RMS_VARIANT` |
| `is extracted only from MySQL database ...` | Set `MYSQL_DATABASE` for that run, e.g. `MYSQL_DATABASE=document_management_small_db python -m ingestion extract --profile small` |
| `RMS API serves fixture small/clean, but small/faulty was requested` | Restart the API with `RMS_PROFILE` and `RMS_VARIANT` matching `--profile` and `--variant` |
| `RMS API /health does not report its fixture profile and variant` | The API build predates T5 or was started without `python -m api`. Restart it from this branch |
| `Connected to an unexpected MySQL database` | The server reported a different database from `MYSQL_DATABASE`. Check the connection settings |
| `MySQL error 1045` or `2003` | Wrong credentials, or MySQL is not running (1.11) |
| `documents returned no records` | The table is empty; load a fixture first (2.6) |
| `Verification: FAILED` | A file was changed, removed or added after extraction. Extract again under a new batch ID |
| A `.staging` folder remains after a crash or power loss | It belongs to an interrupted attempt and has no published batch. Delete `data/extracted/.staging/<batch_id>.<run_id>/` by hand after checking it is not in use |

## 5. Databricks Bronze (T6)

**Status: implemented, tested locally and verified on Databricks by the repository
owner.** Both batches (`demo-live-001`, three datasets, and `small-faulty-live-001`, six
datasets) passed preflight, loaded with counts equal to the manifest, and inserted zero
rows on an identical replay. The owner's results are in 5.13; what is still unverified is
in 5.14. T6 was merged through pull request #11.

Three kinds of evidence appear in this section and are kept apart:

| Label | Meaning |
|---|---|
| **Owner-verified on Databricks** | Run by the repository owner in the Databricks workspace; results recorded in 5.13 |
| **Local automated tests** | `pytest` on WSL against temporary batches and an in-memory store; no Spark or Delta |
| **Suggested** | A query or step provided for reproduction whose result has not been recorded |

### 5.1 Purpose and boundaries

- `notebooks/00_preflight.py` checks the Unity Catalog namespace, the volume and one
  uploaded batch. It writes nothing.
- `notebooks/01_bronze.py` runs the same checks again, then loads only the verified
  files into one Delta table per dataset.
- Both are Databricks notebook sources (`# Databricks notebook source`, `# COMMAND`
  cells, Markdown cells). They use the notebook's existing `spark` and `dbutils` and
  never create a Spark session.
- Two plain Python modules sit beside them and are imported as workspace files:
  - `notebooks/bronze_support.py`: batch contract, parameter validation, file preflight,
    readers and row positions, replay decisions and the load sequence. No Spark, so it
    is covered by local pytest.
  - `notebooks/bronze_spark.py`: the Spark/Delta adapter (catalog checks, table
    compatibility, appends). It is exercised only in Databricks.
- The only input is a batch uploaded by hand. Databricks never connects to WSL, MySQL or
  the RMS API. No DBFS mounts are used.
- Out of scope: Silver cleaning, deduplication, reconciliation, ownership flags, Gold,
  incremental loads and the audit framework (T7 onwards).

### 5.2 Required resources (owner-created)

The notebooks create **tables only**. They never create or change catalogs, schemas or
volumes. The names below are examples; none is assumed by the code.

| Resource | Example | Used for |
|---|---|---|
| Catalog | `workspace` | All objects |
| Schema for role `bronze` | `workspace.bronze` | Six dataset tables |
| Schema for role `audit` | `workspace.audit` | `bronze_deliveries` (delivery metadata) |
| Volume | `workspace.landing.batches_volume` | Uploaded batches |
| Permissions | `USE CATALOG`, `USE SCHEMA`, `CREATE TABLE`, `SELECT`, `MODIFY` on the two schemas; `READ VOLUME` on the volume | |

If creating schemas is not allowed, map both roles to one authorized schema and set
`table_prefix` (for example `ddp_`), so the tables are named `ddp_documents` and
`ddp_bronze_deliveries` (architecture section 2). The prefixed layout has not been run
on Databricks.

**Environment used for the owner-verified run:**

| Item | Value |
|---|---|
| Workspace | Databricks Free Edition |
| Notebook compute | Serverless |
| SQL verification | Databricks SQL Editor on a Serverless Starter SQL Warehouse, size 2X-Small |
| Catalog | `workspace` |
| Schemas created | `workspace.bronze`, `workspace.audit`, `workspace.landing` |
| Volume | `workspace.landing.batches_volume` (managed Unity Catalog volume) |
| Volume root | `/Volumes/workspace/landing/batches_volume/` |
| Tables created by `01_bronze` | six `workspace.bronze.<dataset>` tables and `workspace.audit.bronze_deliveries` |

### 5.3 Inspect and create the namespace (SQL editor or a notebook cell)

Inspect first:

```sql
SHOW CATALOGS;
SHOW SCHEMAS IN workspace;
SHOW VOLUMES IN workspace.landing;
SHOW TABLES IN workspace.bronze;
```

Create only what is missing, and only after confirming you are allowed to:

```sql
CREATE SCHEMA IF NOT EXISTS workspace.bronze;
CREATE SCHEMA IF NOT EXISTS workspace.audit;
CREATE SCHEMA IF NOT EXISTS workspace.landing;
CREATE VOLUME IF NOT EXISTS workspace.landing.batches_volume;
```

If a statement fails with a permission error, copy the exact message into 5.13 before
choosing another layout (architecture section 15).

**Owner-verified:** the three schemas and the managed volume above were created in the
`workspace` catalog. No permission error is recorded.

### 5.4 Confirm volume access with a tiny file

Architecture section 15 requires an access check with a tiny file before any batch is
uploaded.

1. In Catalog Explorer, open `workspace` > `landing` > `batches_volume`.
2. Select **Upload to this volume** and upload a small text file, `access-check.txt`, to
   the volume root (not inside `batches/`).
3. In the SQL editor, list the volume and read the file back:

   ```sql
   LIST '/Volumes/workspace/landing/batches_volume/';

   SELECT *
   FROM read_files(
     '/Volumes/workspace/landing/batches_volume/access-check.txt',
     format => 'text'
   );
   ```

**Owner-verified:** `LIST` found `access-check.txt` and `read_files` returned its
contents, so both upload and read access were confirmed. The SQL above reproduces that
check; the owner's exact statement text was not recorded.

The check file may stay in the volume root or be deleted. It must never be placed inside
a batch folder, where it would fail `batch.unexpected_entries`.

### 5.5 Upload a batch

1. On WSL, verify the batch again and continue only if it passes:

   ```bash
   .venv/bin/python -m ingestion verify --batch-id demo-live-001
   ```

2. In the volume, create the folder `batches`, then inside it the folder named exactly
   as the batch ID: `batches/demo-live-001/`.
3. Upload the **data files first**, unchanged, from `data/extracted/demo-live-001/`:
   `departments.csv`, `employees.csv` and `documents.parquet` (full batches add
   `document_versions.parquet`, `records.jsonl` and `document_activities.jsonl`).
4. Upload `manifest.json` **last**, as a separate upload.
5. Do not open or save the files in an editor on the way: a changed line ending
   changes the SHA-256 and preflight will refuse the batch.
6. Put nothing else in the batch folder. Extra files or subfolders fail the
   `batch.unexpected_entries` check.

Expected layout:

```text
/Volumes/workspace/landing/batches_volume/
└── batches/
    ├── demo-live-001/
    │   ├── departments.csv
    │   ├── employees.csv
    │   ├── documents.parquet
    │   └── manifest.json
    └── small-faulty-live-001/
        └── ... six data files, then manifest.json
```

Never expose laptop services (MySQL, Uvicorn) publicly to make the transfer automatic.

**Owner-verified:** both batches were transferred by hand from `data/extracted/` on WSL
through the Catalog Explorer upload. For each batch the data files were uploaded first
and `manifest.json` separately and last:

| Batch folder | Contents |
|---|---|
| `/Volumes/workspace/landing/batches_volume/batches/demo-live-001/` | 3 data files + `manifest.json` |
| `/Volumes/workspace/landing/batches_volume/batches/small-faulty-live-001/` | 6 data files + `manifest.json` |

### 5.6 Import the notebooks

**Manual workspace import (the method used for the owner-verified run).**

1. In the Databricks workspace, create one folder for the T6 sources.
2. Import the four files from `notebooks/` into that same folder:

   | File | Import as |
   |---|---|
   | `00_preflight.py` | Databricks notebook |
   | `01_bronze.py` | Databricks notebook |
   | `bronze_support.py` | Python workspace **file** (not a notebook) |
   | `bronze_spark.py` | Python workspace **file** (not a notebook) |

3. Open each notebook and attach serverless compute.

Both notebooks import the modules with `import bronze_support` and `import bronze_spark`,
which works because Databricks puts the notebook's own folder on the Python path. This is
why all four files must sit in one folder and why the two modules must stay files.

**Alternative, not verified: Git folder.** A Databricks Git folder checked out at the T6
branch would hold the same four files under `notebooks/`. This route has not been run for
T6. After any change to the repository sources, a manual import must be repeated by hand,
because the imported copies do not update themselves.

### 5.7 Parameters (widgets)

Run the first cells once to create the widgets, then fill them in. Both notebooks take
the same values. Every required value starts empty, so nothing is assumed.

| Widget | demo-live-001 | small-faulty-live-001 | Rule |
|---|---|---|---|
| `catalog` | `workspace` | `workspace` | Letters, digits, `_` |
| `schema_mapping` | `{"bronze": "bronze", "audit": "audit"}` | same | JSON with both roles |
| `volume_root` | `/Volumes/workspace/landing/batches_volume` | same | `/Volumes/<catalog>/<schema>/<volume>`, no `dbfs:`, no `..` |
| `profile` | `demo` | `small` | `demo`, `small` or `scale` |
| `batch_id` | `demo-live-001` | `small-faulty-live-001` | Must equal the manifest and the folder |
| `reporting_date` | `2026-12-30` | `2026-12-30` | `YYYY-MM-DD`; validated now, used from T7 |
| `table_prefix` | empty | empty | Optional identifier |
| `chunk_size` | `5000` | `5000` | 1–100000 rows sent to Spark at a time; empty also means 5000 |

Exact values used in the owner-verified runs (the same values in both notebooks and in
the replay):

```text
# demo-live-001 (demo profile, three datasets)
catalog         workspace
schema_mapping  {"bronze":"bronze","audit":"audit"}
volume_root     /Volumes/workspace/landing/batches_volume
profile         demo
batch_id        demo-live-001
reporting_date  2026-12-30
table_prefix    (empty)
chunk_size      5000

# small-faulty-live-001 (small profile, faulty source variant, six datasets)
catalog         workspace
schema_mapping  {"bronze":"bronze","audit":"audit"}
volume_root     /Volumes/workspace/landing/batches_volume
profile         small
batch_id        small-faulty-live-001
reporting_date  2026-12-30
table_prefix    (empty)
chunk_size      5000
```

There is no `variant` widget: the faulty variant is recorded in the batch's manifest and
is copied into `bronze_deliveries.variant`.

### 5.8 Run 00_preflight

Run all cells. The check table lists every check with PASS, FAIL or SKIPPED:

| Order | Checks |
|---|---|
| 1 | `spark.session`, `parameters` |
| 2 | `catalog.access`, `schema.bronze`, `schema.audit`, `volume.access` |
| 3 | `batch.directory`, `manifest.present`, `manifest.json`, `manifest.keys`, `manifest.schema_version`, `manifest.identity`, `manifest.datasets`, `batch.unexpected_entries` |
| 4 (per dataset) | `file.path` (unsafe names refused before any file access), `file.entry`, `file.exists`, `file.bytes`, `file.sha256` (original bytes, before parsing), `file.parse`, `file.count` |
| 5 | `table.compatible` (each existing table and `bronze_deliveries`), `replay.decision` |

**Expected for demo-live-001 on a new workspace** (matched by the owner-verified run,
5.13):

- Every check is PASS.
- `document_versions`, `records` and `document_activities` show `file.checks SKIPPED`
  ("not part of demo mode").
- Verified counts: departments 2, employees 3, documents 4.
- `replay.decision` is `LOAD` for the three datasets.

For small-faulty-live-001 all six datasets are checked and receive `LOAD`.

A FAIL anywhere makes the last cell raise `BronzeError`, so "Run all" and jobs stop.
A failed step marks the steps that depend on it SKIPPED.

### 5.9 Run 01_bronze (first run)

Run all cells with the same widget values. The notebook:

1. Runs every preflight check again and refuses to write if any fails.
2. Stops before any write if any dataset would be `REJECT` or `INCONSISTENT`.
3. Creates missing tables with the default writer mode (no explicit mode string), then
   only appends. Existing tables must already have exactly the expected columns and be
   Delta tables; otherwise nothing is written.
4. Per dataset: saves a `STARTED` delivery event, appends rows in chunks, checks that the
   file's SHA-256 is unchanged, validates the rows **of this batch and file**, then saves
   `COMPLETED`.

**Expected summary (first run, demo-live-001).** The notebook prints the columns
`expected_manifest_count`, `actual_source_count`, `existing_batch_rows`,
`newly_inserted_rows`, `final_batch_row_count`, `validation_status` and `replay_status`,
shortened here. The owner-verified run matched this table (5.13).

| dataset | expected | actual | existing | inserted | final | validation | replay |
|---|---:|---:|---:|---:|---:|---|---|
| departments | 2 | 2 | 0 | 2 | 2 | PASS | FIRST_LOAD |
| employees | 3 | 3 | 0 | 3 | 3 | PASS | FIRST_LOAD |
| documents | 4 | 4 | 0 | 4 | 4 | PASS | FIRST_LOAD |
| document_versions | | | | | | SKIPPED | NOT_IN_MODE |
| records | | | | | | SKIPPED | NOT_IN_MODE |
| document_activities | | | | | | SKIPPED | NOT_IN_MODE |

For small-faulty-live-001 all six are `FIRST_LOAD`, with 10 / 100 / 1,000 / 2,499 /
1,000 / 5,001 rows (9,610 in total).

### 5.10 Replay (run 01_bronze again)

Run `01_bronze` again with identical values. **Expected:** every loaded dataset reports
`REPLAY_SKIPPED`, `newly_inserted_rows` 0, and the final batch count unchanged. No new
delivery events are written for skipped datasets, and by design no table commit either.

**Owner-verified:** the replay behaved this way for both batches (5.13). The audit
table held exactly 18 events afterwards (one `STARTED` and one `COMPLETED` per loaded
dataset, 9 datasets), so the two replays added no delivery events. That no Delta commit
was added was not checked separately (`DESCRIBE HISTORY` in 5.11 is a suggested check).

The T6 acceptance criterion in architecture section 24, "Bronze counts match the manifest
on first run and replay", was met on Databricks for the demo batch and for the full
small batch.

### 5.11 Verification SQL

Run these in the Databricks SQL Editor or in a notebook `%sql` cell. They only read.
Every Bronze check filters or groups on `_batch_id`, because the tables hold more than
one delivery (both batches share them).

Column types matter for the filters:

- `documents` and `document_versions` keep their Parquet types (`current_version` and
  `version_number` are `INT`, timestamps are `TIMESTAMP`).
- `departments`, `employees`, `records` and `document_activities` hold every source field
  as `STRING`. So `records.retention_end_date` is the text `'2027-02-30'`, and
  `document_activities.details` is the nested object as compact JSON text.
- `_source_row_position` is `BIGINT`. In `bronze_deliveries`, `loaded_row_count` is NULL
  on `STARTED` events.

**Which queries are owner-verified.** The owner's exact query text was not recorded.
A query is marked **owner-verified** when 5.13 records the result of that check; the
text below reproduces the check. Queries and result columns marked **suggested** have
no recorded result. Their "expected" values come from the generator's expected-errors
manifest or from the local extract, not from Databricks.

#### a) Bronze and audit tables exist (owner-verified)

```sql
SHOW TABLES IN workspace.bronze;
SHOW TABLES IN workspace.audit;
```

Expected: `departments`, `employees`, `documents`, `document_versions`, `records` and
`document_activities` in `bronze`, and `bronze_deliveries` in `audit`.

#### b) Rows per batch and dataset, with totals (owner-verified counts)

```sql
WITH bronze_rows AS (
  SELECT 'departments' AS dataset, _batch_id FROM workspace.bronze.departments
  UNION ALL SELECT 'employees', _batch_id FROM workspace.bronze.employees
  UNION ALL SELECT 'documents', _batch_id FROM workspace.bronze.documents
  UNION ALL SELECT 'document_versions', _batch_id FROM workspace.bronze.document_versions
  UNION ALL SELECT 'records', _batch_id FROM workspace.bronze.records
  UNION ALL SELECT 'document_activities', _batch_id FROM workspace.bronze.document_activities
)
SELECT COALESCE(_batch_id, 'ALL BATCHES') AS batch_id,
       COALESCE(dataset, 'ALL DATASETS') AS dataset,
       COUNT(*) AS bronze_rows
FROM bronze_rows
-- one row per batch and dataset, one total per batch, and one grand total
GROUP BY GROUPING SETS ((_batch_id, dataset), (_batch_id), ())
ORDER BY batch_id, dataset;
```

Expected: `demo-live-001` 9 rows (2 / 3 / 4), `small-faulty-live-001` 9,610 rows
(10 / 100 / 1,000 / 2,499 / 1,000 / 5,001) and 9,619 in total. The demo rows still being
there after the full load shows that a new batch only appends.

#### c) Positions are complete for one batch and file (suggested)

```sql
SELECT _batch_id, _source_file, COUNT(*) AS batch_rows,
       COUNT(DISTINCT _source_row_position) AS distinct_positions,
       MIN(_source_row_position) AS first_position,
       MAX(_source_row_position) AS last_position
FROM workspace.bronze.document_activities
WHERE _batch_id = 'small-faulty-live-001'
GROUP BY _batch_id, _source_file;
```

Expected: `batch_rows = distinct_positions = last_position` = the manifest count
(5,001 here) and `first_position = 1`. Change the table and batch to check the others.
`01_bronze` runs the same check itself before it saves `COMPLETED`.

#### d) Delivery history in the audit table (owner-verified)

```sql
SELECT batch_id, status, COUNT(*) AS events
FROM workspace.audit.bronze_deliveries
GROUP BY batch_id, status
ORDER BY batch_id, status;
```

Expected: 3 `STARTED` and 3 `COMPLETED` for `demo-live-001`, 6 and 6 for
`small-faulty-live-001`: 9 + 9 = 18 events. Replays add none.

```sql
SELECT batch_id, dataset, variant, manifest_row_count, loaded_row_count,
       loaded_row_count = manifest_row_count AS counts_match,
       bronze_attempt_id, event_utc
FROM workspace.audit.bronze_deliveries
WHERE status = 'COMPLETED'
ORDER BY batch_id, dataset;
```

Expected: nine rows, `counts_match` true on each.

#### e) Duplicate event preserved (owner-verified)

```sql
SELECT activity_id, COUNT(*) AS copies,
       ARRAY_SORT(COLLECT_LIST(_source_row_position)) AS positions,
       COUNT(DISTINCT _raw_payload) AS distinct_payloads
FROM workspace.bronze.document_activities
WHERE _batch_id = 'small-faulty-live-001'
GROUP BY activity_id
HAVING COUNT(*) > 1;
```

Expected: `ACT0000001` with 2 copies at two different positions (owner-verified).
`distinct_payloads` is suggested; it should be 1, because the local extract holds two
byte-identical lines.

#### f) Invalid retention date preserved (owner-verified)

```sql
SELECT record_id, document_id, retention_end_date,
       try_to_date(retention_end_date) AS parsed_if_valid
FROM workspace.bronze.records
WHERE _batch_id = 'small-faulty-live-001' AND document_id = 'DOC000007';
```

Expected: `retention_end_date = '2027-02-30'`, exactly as delivered (owner-verified).
`parsed_if_valid` is suggested; it should be NULL because 30 February does not exist.
Bronze never parses the value, so nothing fails or is dropped here.

#### g) Missing registration (owner-verified)

```sql
SELECT d.document_id, d.document_status, COUNT(r.record_id) AS rms_registrations
FROM workspace.bronze.documents AS d
LEFT JOIN workspace.bronze.records AS r
  ON r.document_id = d.document_id AND r._batch_id = d._batch_id
WHERE d._batch_id = 'small-faulty-live-001' AND d.document_id = 'DOC000010'
GROUP BY d.document_id, d.document_status;
```

Expected: `rms_registrations = 0`. To list every document of the batch without a
registration (suggested), remove the `document_id` condition and add
`HAVING COUNT(r.record_id) = 0`. The fault manifest expects DOC000010 only.

#### h) RMS-only orphan, batch-scoped anti-join (owner-verified)

```sql
SELECT r.record_id, r.document_id
FROM workspace.bronze.records AS r
LEFT ANTI JOIN workspace.bronze.documents AS d
  ON d.document_id = r.document_id AND d._batch_id = r._batch_id
WHERE r._batch_id = 'small-faulty-live-001';
```

Expected: `REC001001` for `DOC001001` (owner-verified); the fault manifest expects no
other row. The `_batch_id` condition in the join is essential. Without it, a document
from a different delivery could hide an orphan or create a false match, because Bronze
keeps every batch side by side.

#### i) Archive conflict (owner-verified)

```sql
SELECT d.document_id, d.document_status AS dms_document_status,
       r.record_id, r.archive_status AS rms_archive_status
FROM workspace.bronze.documents AS d
JOIN workspace.bronze.records AS r
  ON r.document_id = d.document_id AND r._batch_id = d._batch_id
WHERE d._batch_id = 'small-faulty-live-001'
  AND ((d.document_status = 'ACTIVE' AND r.archive_status = 'ARCHIVED')
    OR (d.document_status = 'ARCHIVED' AND r.archive_status = 'ACTIVE'));
```

Expected: `DOC000014` with DMS `ACTIVE` and RMS `ARCHIVED` (owner-verified). These are
raw values: Bronze does not map status spellings yet, so this query is only a probe of
the fixture and not the reconciliation rule.

#### j) Version gap (owner-verified)

```sql
SELECT v.document_id, d.current_version,
       COUNT(DISTINCT v.version_number) AS distinct_versions,
       MAX(v.version_number) AS max_version,
       ARRAY_SORT(COLLECT_SET(v.version_number)) AS versions
FROM workspace.bronze.document_versions AS v
JOIN workspace.bronze.documents AS d
  ON d.document_id = v.document_id AND d._batch_id = v._batch_id
WHERE v._batch_id = 'small-faulty-live-001'
GROUP BY v.document_id, d.current_version
HAVING COUNT(DISTINCT v.version_number) <> MAX(v.version_number);
```

Expected: `DOC000002` with 3 distinct versions and maximum version 4 (owner-verified).
`versions = [1, 3, 4]` and `current_version = 4` are suggested values from the fault
manifest, which removed version 2 only. The join adds one row per version, not more,
because `documents` has one row per document in a batch.

#### k) Original nested payload (owner-verified)

```sql
SELECT activity_id, _source_row_position, details,
       get_json_object(_raw_payload, '$.details.new_status') AS new_status_from_raw,
       _raw_payload
FROM workspace.bronze.document_activities
WHERE _batch_id = 'small-faulty-live-001' AND activity_id = 'ACT0000001'
ORDER BY _source_row_position;
```

Expected: `_raw_payload` holds the original line with its nested
`"details":{"previous_status":null,"new_status":"DRAFT","comments":"Document created"}`
(owner-verified that the nested details were preserved). The `details` column and
`new_status_from_raw` (`DRAFT`) are suggested; the values come from the local extract.

#### l) Delta table details

```sql
DESCRIBE DETAIL workspace.bronze.documents;
```

Owner-verified for `workspace.bronze.documents` only: `format` is `delta`. Running it
for the other five tables and `workspace.audit.bronze_deliveries` is suggested.

```sql
-- Suggested: a skipped replay should add no commit to the table history.
DESCRIBE HISTORY workspace.bronze.documents;
```

#### m) Raw demo documents (suggested)

```sql
SELECT _source_row_position, document_id, department_id, owner_id, document_status,
       created_date, _source_system, _source_file, _ingestion_timestamp
FROM workspace.bronze.documents
WHERE _batch_id = 'demo-live-001'
ORDER BY _source_row_position;
```

Expected: DOC001 to DOC004, with DOC003 keeping its null `owner_id`.

### 5.12 Design notes

**Raw preservation.**

| Format | Bronze columns | Notes |
|---|---|---|
| CSV | Every field as `STRING`, exactly as parsed | No type inference: leading zeroes, invalid dates (`2027-02-30`) and unknown categories stay. An empty field stays an empty string; Silver decides what it means. A quoted field spanning lines is one record. |
| Parquet | Exported types: `TIMESTAMP` (UTC, microseconds), `DATE`, `INT`, `BIGINT`, `STRING` | The schema must equal the contract exactly; nulls stay null. |
| JSON Lines | Each top-level field as `STRING` (strings as is, numbers and booleans in JSON spelling, nested `details` as compact JSON, JSON null as NULL) plus `_raw_payload`, the original line | Unexpected keys and the original JSON types survive in `_raw_payload`. |

A malformed row (wrong field count, blank CSV line, non-object JSON line) fails preflight
with its position; it is never dropped or padded.

**Why Bronze keeps known faults.** The faulty small batch carries deliberate data quality
faults, and Bronze stores every one of them unchanged. That is intentional:

- **Data quality:** Silver can only detect and count a fault it can see. A Bronze layer
  that "fixed" `2027-02-30` or dropped a duplicate would hide the very problems the
  pipeline exists to report, and break `received = accepted + duplicate + superseded +
  rejected`.
- **Reconciliation:** missing registrations, orphans and archive conflicts are
  disagreements between systems. Bronze keeps both sides' values as delivered, because
  the pipeline reports disagreements and never decides them by editing a source.
- **Traceability:** each row keeps its batch, source file and source row position, so a
  Silver quarantine entry or a Gold figure can be traced back to one line of one
  delivered file.
- **Replay:** Bronze is the immutable record of what arrived. Silver and Gold can be
  rebuilt from it at any time, with new rules, without extracting from the sources again.

| Fault in `small-faulty-live-001` | Seen in Bronze (owner-verified) | Planned later handling (not built) |
|---|---|---|
| Duplicate event | `ACT0000001` twice, two distinct `_source_row_position` values | Silver collapses it and counts one duplicate (T7–T8) |
| Invalid date | `DOC000007` record keeps `retention_end_date = 2027-02-30` | Silver rejects the record to quarantine (T7–T8) |
| Missing registration | `DOC000010` has zero RMS records | Reconciliation reports `MISSING_RMS` (T9) |
| RMS-only orphan | `DOC001001` exists only in RMS, as `REC001001` | Reconciliation reports `MISSING_DMS` (T9) |
| Archive conflict | `DOC000014`: DMS `ACTIVE`, RMS `ARCHIVED` | Reconciliation reports `ARCHIVE_CONFLICT` (T9) |
| Version gap | `DOC000002`: 3 distinct version numbers, maximum 4 | Silver flags the gap (T7–T9) |
| Nested JSON | Original nested `details` kept in `_raw_payload` | Silver flattens to `previous_status`, `new_status`, `comments` (T7) |

None of these faults is corrected, quarantined or flagged in T6.

**Metadata columns:** `_batch_id`, `_source_system`, `_source_file` (the manifest file
name), `_source_row_position` (BIGINT, from 1) and `_ingestion_timestamp` (one UTC value
per notebook run).

**Source row positions** are assigned by one sequential reader on the driver before
rows reach Spark. No `monotonically_increasing_id()`, partition order or other
non-deterministic numbering is used:

| Format | Position | Why it is stable |
|---|---|---|
| CSV | Ordinal of the data record from Python's `csv` parser, header excluded | Same bytes give the same records; multiline quoted fields count once |
| JSON Lines | Physical line number | One object per line; blank lines are rejected |
| Parquet | Row ordinal over row groups in file order (PyArrow `iter_batches`) | Independent of the chunk size (tested with 1, 7 and 5,000) |

**Memory and scalability limits.** Hashing and parsing stream the file (1 MiB blocks,
one record or one Parquet batch at a time), and at most `chunk_size` rows are held
before each append. Throughput is limited by one driver thread and one Delta commit
per chunk. That is adequate for the demo and small batches (9,610 rows). The scale
profile (about 955,000 rows) has not been measured; if it is too slow, a later task
could write positions during extraction or use Spark's Parquet row index, with
evidence (architecture section 23).

**Replay and recovery.**

- `bronze_deliveries` keeps append-only events per batch and dataset: the manifest
  fingerprint (extraction run ID, profile, mode, variant, as-of time, file name, bytes,
  SHA-256, row count), the status (`STARTED` or `COMPLETED`), the loaded count, a
  per-run attempt ID and the event time.
- Each dataset gets one decision, and all decisions are made before any write:

| Saved state | Decision | Result |
|---|---|---|
| Nothing saved, no rows | `LOAD` | `FIRST_LOAD` |
| Any saved field differs from the incoming manifest, or a saved dataset is missing from it | `REJECT` | Whole batch refused, nothing written |
| `COMPLETED` and the persisted batch rows match | `SKIP` | `REPLAY_SKIPPED`, 0 inserted |
| `COMPLETED` but the persisted rows differ | `INCONSISTENT` | Whole batch refused; investigate |
| `STARTED` only, or rows without any event | `RECOVER` | Missing keys inserted, then `COMPLETED` |

- Recovery appends only rows whose key `(_batch_id, _source_file, _source_row_position)`
  is not already stored. An interruption therefore never creates duplicates.
- Deliveries are never deduplicated by business ID. Another batch ID is a new delivery,
  and earlier batches' rows are preserved.
- Counts are always compared within the current batch and file, never against the whole
  table.
- The design assumes one loader runs at a time (architecture section 22).

**Idempotency in practice.** A replay is decided from delivery metadata, not by comparing
rows. On the owner-verified replays, each dataset found a saved `COMPLETED` event whose
fingerprint (extraction run ID, file name, bytes, SHA-256, row count and the other
manifest fields) equalled the incoming manifest, and whose batch rows still matched. So
the decision was `SKIP`: zero rows inserted and no event written. The same batch can
therefore be run any number of times without duplicating a row, while a *different*
batch ID is always a new delivery that is appended beside the earlier ones.

**Local test coverage** (`tests/unit/test_bronze_support.py`, no Spark):

- contract parity with `ingestion/`
- parameters and volume paths
- every preflight failure type
- positions and raw preservation
- replay decisions
- first run, replay, changed content, interruption and recovery, against an in-memory
  store

Spark/Delta behaviour is not covered by local tests. The owner-verified runs exercised
table creation with the default writer mode, appends, `tableExists` and the
existing-table compatibility check (`DESCRIBE DETAIL` and exact columns). The last was
needed because the replays and the full-batch load found the tables already there, and
`table.compatible` passed. The recovery anti-join runs only on a `RECOVER` decision, so it
has not run on Databricks (5.14).

### 5.13 Observed results

**Owner-verified on Databricks.** Executed and checked by the repository owner; recorded
here from the owner's evidence. Environment and parameters: 5.2 and 5.7. Runtime and
serverless environment version were not recorded, so no timing figures are given.

#### Setup

| Step | Result |
|---|---|
| Schemas `workspace.bronze`, `workspace.audit`, `workspace.landing` | Created |
| Managed volume `workspace.landing.batches_volume` | Created |
| Volume access check (5.4) | `access-check.txt` uploaded; `LIST` found it; `read_files` returned its contents |
| Batch transfer (5.5) | Manual upload from WSL; data files first, `manifest.json` last; demo 3 + 1 files, full 6 + 1 files |
| Notebook import (5.6) | Manual workspace import: two notebooks and two Python workspace files in one folder |
| Notebook execution | `00_preflight` and `01_bronze` ran successfully on serverless compute |

#### demo-live-001 (demo profile, three datasets)

`00_preflight`: passed.

- All three required files were verified: sizes and SHA-256 checksums matched the
  manifest.
- The manifest row counts matched the independently counted rows.
- `departments`, `employees` and `documents` received `LOAD`.
- The other three datasets were skipped as not part of demo mode.

`01_bronze`:

| Dataset | First run: expected | Inserted | Final | Replay: existing | Inserted | Final |
|---|---:|---:|---:|---:|---:|---:|
| departments | 2 | 2 | 2 | 2 | 0 | 2 |
| employees | 3 | 3 | 3 | 3 | 0 | 3 |
| documents | 4 | 4 | 4 | 4 | 0 | 4 |
| **Total** | **9** | **9** | **9** | **9** | **0** | **9** |

- **First run:** each dataset returned `validation_status = PASS` and
  `replay_status = FIRST_LOAD`.
- **Identical replay:** each returned `PASS` and `REPLAY_SKIPPED`.

#### small-faulty-live-001 (small profile, faulty variant, six datasets)

`00_preflight`: all six datasets passed verification.

- All six checksums matched the manifest.
- The manifest row counts matched the independently counted rows.
- All six datasets received `LOAD`.

`01_bronze`:

| Dataset | First run: expected | Inserted | Final | Replay: existing | Inserted | Final |
|---|---:|---:|---:|---:|---:|---:|
| departments | 10 | 10 | 10 | 10 | 0 | 10 |
| employees | 100 | 100 | 100 | 100 | 0 | 100 |
| documents | 1,000 | 1,000 | 1,000 | 1,000 | 0 | 1,000 |
| document_versions | 2,499 | 2,499 | 2,499 | 2,499 | 0 | 2,499 |
| records | 1,000 | 1,000 | 1,000 | 1,000 | 0 | 1,000 |
| document_activities | 5,001 | 5,001 | 5,001 | 5,001 | 0 | 5,001 |
| **Total** | **9,610** | **9,610** | **9,610** | **9,610** | **0** | **9,610** |

- **First run:** each dataset returned `PASS` and `FIRST_LOAD`.
- **Identical replay:** each returned `PASS` and `REPLAY_SKIPPED`.

#### SQL verification (Databricks SQL Editor)

| Check (5.11) | Result |
|---|---|
| a) Tables | Six Bronze tables: `workspace.bronze.departments`, `employees`, `documents`, `document_versions`, `records`, `document_activities`; audit table `workspace.audit.bronze_deliveries` |
| b) Counts | `demo-live-001` 9, `small-faulty-live-001` 9,610, combined 9,619. The demo rows were intact after the full-batch load |
| d) Audit | 9 `STARTED` and 9 `COMPLETED` events, 18 in total. `COMPLETED` loaded counts matched the manifest counts |
| l) Delta | `DESCRIBE DETAIL workspace.bronze.documents` showed Delta format (this table only) |

#### Intentional faults preserved in Bronze (small-faulty-live-001)

| # | Check (5.11) | Observation |
|---|---|---|
| 1 | e) Duplicate event | `ACT0000001` occurred twice, with two distinct `_source_row_position` values |
| 2 | f) Invalid date | `DOC000007`'s record kept the original `retention_end_date` `2027-02-30` |
| 3 | g) Missing registration | `DOC000010` had zero RMS registrations |
| 4 | h) RMS-only orphan | `DOC001001` was present in RMS records as `REC001001` |
| 5 | i) Archive conflict | `DOC000014`: DMS `document_status = ACTIVE`, RMS `archive_status = ARCHIVED` |
| 6 | j) Version gap | `DOC000002` had three distinct version numbers and maximum version number 4 |
| 7 | k) Nested JSON | The original nested activity `details` were preserved in `_raw_payload` |

These match the generator's expected-errors manifest for the small faulty profile. They
are preserved, not corrected or quarantined; handling them is Silver, quality and
reconciliation work (T7–T9, 5.12).

### 5.14 Limitations and unverified scenarios

| Scenario | Status |
|---|---|
| Demo and full small batch: preflight, first load, identical replay, SQL checks in 5.13 | **Owner-verified on Databricks** |
| Interrupted load and recovery (`RECOVER` / `RECOVERED`, recovery anti-join) | Local automated tests only, simulated against an in-memory store. Not run on Databricks |
| Changed content under an existing batch ID (`REJECTED_CHANGED`) | Local automated tests only. Not run on Databricks |
| Rows of a completed batch changed outside the notebook (`INCONSISTENT`) | Local automated tests only. Not run on Databricks |
| Preflight failure types (bad checksum, missing manifest, extra files, unsafe paths) | Local automated tests only |
| Concurrent ingestion (two loaders at once) | Not supported or tested; the design assumes one loader at a time |
| Scale profile (about 955,000 rows) in Bronze | Not run |
| Performance and benchmarking | Not measured; no runtime was recorded for any run |
| `table_prefix` layout, Git folder import, Databricks jobs | Not run |
| `DESCRIBE DETAIL` on tables other than `bronze.documents`; `DESCRIBE HISTORY` after replay | Not recorded |
| Automated transfer from WSL to the volume | Not implemented; transfer is manual by design |
| Silver, data quality, reconciliation, Gold, publication (T7 onwards) | Not implemented |
| End-to-end pipeline, including the section 9 first demo through Gold | Not complete. Only its Bronze part has run |
| T6 pull request and merge | Done: merged through PR #11 |

The `00_preflight` check table and the `01_bronze` summary were observed in the notebooks
and are summarized above; their full printed output is not stored in the repository,
because notebook output is never committed.

### 5.15 Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `ModuleNotFoundError: No module named 'bronze_support'` | The notebook is not in the same folder as the two modules, or they were imported as notebooks. Import all four into one folder, the two modules as files (5.6) |
| `parameters FAIL ... is required` | A widget is empty. Fill in all widgets (5.7) and rerun |
| `schema.bronze FAIL ... not found or not visible` | Create the schema (5.3) or map the role to an authorized schema |
| `catalog.access FAIL` or `volume.access FAIL PermissionError` | Missing `USE CATALOG` or `READ VOLUME`; record the message (5.13) |
| `batch.directory FAIL` | The folder is not at `<volume_root>/batches/<batch_id>/`, or the name differs from the batch ID |
| `manifest.present FAIL` | The manifest was not uploaded (upload it last) |
| `batch.unexpected_entries FAIL` | Extra files or folders in the batch folder, e.g. the access-check file; remove them |
| `file.bytes` or `file.sha256 FAIL` | The file changed during transfer or was edited. Upload the original again |
| `manifest.identity FAIL ... profile does not match` | The `profile` widget does not match the manifest |
| `table.compatible FAIL` | A table with that name exists with other columns or is not Delta. Do not alter it; choose another schema or `table_prefix` |
| `REJECTED_CHANGED` | Different content was delivered under an existing batch ID. Extract a new batch with a new ID |
| `INCONSISTENT` | Rows of a completed batch were changed or removed outside the notebook. Investigate before any rerun |
| Spark error about message or relation size during an append | Lower `chunk_size`, e.g. to 1000 |
| The run stopped mid-load | Rerun `01_bronze` with the same values. By design, datasets report `RECOVERED` and no row is duplicated. Covered by local tests only; not yet exercised on Databricks (5.14) |

## 6. Databricks Silver (T7)

**Status: implemented, tested locally, and run on Databricks by the repository owner.**
The owner ran `02_silver` for the demo batch `demo-live-001` and the full small faulty
batch `small-faulty-live-001`: a first run and an identical replay of each, on Databricks
Free Edition serverless notebook compute, with SQL checks in a Serverless Starter SQL
Warehouse. The observed results (6.17) match the locally derived expected results
(6.15) exactly. T7 was merged through pull request #12.

Not observed on Databricks: recovery from an interrupted run, the scale profile, several
batches of one scenario, and concurrent runs (6.18).

| Label | Meaning |
|---|---|
| **Local automated tests** | `pytest` on WSL: `tests/unit/test_silver_support.py`, reference engine only, no Spark or Delta |
| **Expected** | Derived locally from the reference engine and the fixture contracts, before the live runs |
| **Owner-verified** | Run by the repository owner on Databricks; recorded in 6.17 |
| **Suggested** | A query or step whose result has not been recorded |

### 6.1 Purpose and boundaries

`notebooks/02_silver.py` reads one completed Bronze batch and maintains the Silver tables
of one scenario:

- it cleans, types and validates the rows;
- it collapses exact duplicates and keeps the latest valid current row per business key;
- it quarantines invalid rows with reason codes;
- it flags ownership and reference exceptions without rejecting the row;
- it accounts for every received row: `received = accepted + duplicate + superseded +
  rejected`.

Out of scope, by task:

| Not in T7 | Task |
|---|---|
| Full quality framework, `audit.data_quality_results`, the 5% gate, publication blocking | T8 |
| Reconciliation: `MISSING_RMS`, `MISSING_DMS`, `ARCHIVE_CONFLICT`, `VERSION_MISMATCH`, approval sequences (`INVALID_SEQUENCE`), `silver.reconciliation_results` | T9 |
| Gold dimensions, facts and reports; use of `reporting_date` | T10 |
| Watermarks, overlap windows, late events, hard-delete detection | T11 |
| Publication records, failure recovery framework, `audit.ingestion_audit` | T12 |

### 6.2 Files and the two engines

| File | Import as | Role |
|---|---|---|
| `notebooks/02_silver.py` | Databricks notebook | Widgets, preflight, engine self-check, transform, write |
| `notebooks/silver_support.py` | Python workspace file | The rules as data, reason codes, preflight decisions, accounting, and a pure-Python reference engine. No Spark; covered by local pytest |
| `notebooks/silver_spark.py` | Python workspace file | Compiles the same rules into Spark expressions; Delta reads and `MERGE` writes. Databricks only |
| `notebooks/bronze_support.py` | Python workspace file (already imported for T6) | Batch contract, Bronze column layout, identifier checks; reused, not changed |

The rules are written once (`silver_support.DATASETS`): fields, types, required flags,
allowed statuses, row checks and reason codes, business keys and update-time columns.
Spark and the reference engine both read them. Only the primitive conversions (trim,
date, timestamp, integer, boolean, JSON details) and the set operations (windows, joins)
exist twice. To connect the two, `02_silver` first runs both engines on a small
synthetic probe batch (`PROBE_INPUTS`, IDs starting with `P`), once as a first run and
once as a replay, and stops before any write if the Spark result differs from the
reference. The probe is never written to a table.

### 6.3 Table mapping

| Silver table | Bronze input (one batch) | Key | Current row chosen by | Added columns |
|---|---|---|---|---|
| `departments` | `bronze.departments` (CSV text) | `department_id` | `last_updated` | `warning_codes` |
| `employees` | `bronze.employees` (CSV text) | `employee_id` | `last_updated` | `warning_codes` |
| `documents` | `bronze.documents` (Parquet types) | `document_id` | `updated_date` | `owner_flag`, `warning_codes` |
| `document_versions` | `bronze.document_versions` (Parquet types) | `version_id`; also unique `(document_id, version_number)` | history, no update time | `is_latest_version`, `warning_codes` |
| `records` | `bronze.records` (JSON Lines text) | `record_id`; also unique `document_id` | `last_updated` | `warning_codes` (always empty in T7) |
| `document_activities` | `bronze.document_activities` (JSON Lines text) | `activity_id` | events, no update time | `previous_status`, `new_status`, `comments` replace `details`; `warning_codes` |
| `quarantine_records` | rejected rows of all datasets | `(batch_id, dataset, source_file, source_row_position)` | insert only | see 6.9 |
| `<audit>.silver_runs` | run log | `run_id`, `dataset`, `status` | append only | see 6.9 |

Every dataset table has the section 3 fields with typed dates (`DATE`), timestamps
(`TIMESTAMP`, UTC, microseconds), `INT`, `BIGINT` and `BOOLEAN`, followed by
`warning_codes ARRAY<STRING>` and the lineage columns `batch_id`, `source_system`,
`source_file`, `source_row_position` and `silver_run_id`, the run that last inserted or
changed the row.

Dependency order (section 16): departments, employees, documents, document_versions,
records, document_activities. Demo mode processes the first three only; the other
three Silver tables are not created or touched.

### 6.4 Batch and scenario isolation

- **Reading:** Silver reads only the Bronze rows with the requested `_batch_id` and the
  delivered `_source_file`. The other batch in the same Bronze tables is never read.
- **Writing:** one Silver namespace (catalog + silver schema + table prefix) holds the
  current state of one scenario, identified by the batch's profile and variant from
  `bronze_deliveries`. The run log records the namespace, and preflight refuses a batch
  of another scenario (`silver.namespace FAIL`).
- **Layout used here:**

  | Scenario | Bronze batch | Silver namespace |
  |---|---|---|
  | demo / clean (section 9 fixture) | `demo-live-001` | `workspace.silver` (the default layout of the section 9 query) |
  | small / faulty | `small-faulty-live-001` | `workspace.silver_small` |

- **Why not key on the batch ID:** inside a namespace the current row is chosen by
  business key and source update time only (section 5). A later batch of the same
  scenario updates, supersedes or conflicts with the rows already there; it does not
  create a second copy of a key. The batch ID is kept as lineage.
- **Why separate namespaces:** the demo and the small fixture are two unrelated
  synthetic organisations. Putting both in one namespace would let a demo employee
  decide a small document's `owner_flag` or current row. Separate namespaces make that
  impossible without adding a scenario column to every key.
- The audit run log is shared; every row names its namespace, batch and run.
- **Owner-verified:** after the full small batch was processed into
  `workspace.silver_small`, `workspace.silver.documents` still held the four demo
  documents.

### 6.5 Transformation rules

Conversions (identical in both engines; patterns in `silver_support.py`):

| Kind | Rule | Invalid value |
|---|---|---|
| Text | Trim spaces, tabs and line breaks; an empty result is NULL. IDs keep their exact characters and leading zeroes | — |
| Status | Trim and upper-case, then check the section 18 list: departments `ACTIVE`, `INACTIVE`; employees `ACTIVE`, `RESIGNED`, `TERMINATED`; documents `DRAFT`, `PENDING`, `ACTIVE`, `EXPIRED`, `ARCHIVED` | `INVALID_STATUS` |
| Code | Trim and upper-case, not validated: `classification`, `archive_status`, `activity_type`, `previous_status`, `new_status` | — |
| Department name | Whole-name HR aliases (`Human Resources`, `Human Resource`, `H.R.`) become `HR` (project assumption) | — |
| Date | `YYYY-MM-DD` and a real calendar date (`try_cast`) | `INVALID_DATE` |
| Timestamp | `YYYY-MM-DDTHH:MM:SS[.ffffff]` with `Z` or `+00:00` only; microseconds kept | `INVALID_TIMESTAMP` |
| Integer | Optional minus and digits, in `INT` or `BIGINT` range | `INVALID_INTEGER` |
| Boolean | `true`/`false`, `yes`/`no`, `1`/`0`, any case, trimmed | `INVALID_BOOLEAN` |
| Details | A JSON object, flattened to `previous_status`, `new_status`, `comments`; NULL details give three NULLs | `INVALID_DETAILS` |
| Parquet values | Already typed by the DMS export: passed through; strings trimmed | — |

The session time zone is set to UTC by the notebook, and preflight checks it, so
timestamps parse and convert to dates in UTC. No cast can stop the job on bad data:
every parse is `try_cast` behind a strict pattern.

Row checks, each with its reason code (checked only when the values parsed):

| Dataset | Rejected when | Reason |
|---|---|---|
| all | primary ID missing | `MISSING_PRIMARY_ID` |
| all | a mandatory field missing | `MISSING_REQUIRED_FIELD` |
| employees | `exit_date` before `joining_date` | `EXIT_BEFORE_JOINING` |
| documents | `expiry_date` before the UTC date of `created_date` | `EXPIRY_BEFORE_CREATION` |
| documents, versions | `current_version` / `version_number` ≤ 0 | `NONPOSITIVE_VERSION` |
| documents, versions | `file_size_kb` < 0 | `NEGATIVE_SIZE` |
| records | `retention_years` ≤ 0 | `NONPOSITIVE_RETENTION` |
| records | `retention_end_date` before `retention_start_date` | `INVERTED_RETENTION_DATES` |

Optional fields that may legitimately be NULL: `department_head_id`, `exit_date`,
`owner_id`, `expiry_date`, `change_description`, `workflow_id` and the three detail
fields.

Warnings keep the row accepted (`warning_codes`), recomputed from the full current
state on every run:

| Dataset | Warning |
|---|---|
| departments | `UNKNOWN_DEPARTMENT_HEAD`: head not a current Silver employee |
| employees | `UNKNOWN_DEPARTMENT` |
| documents | `UNKNOWN_DEPARTMENT` (plus `owner_flag`, 6.7) |
| document_versions | `MISSING_PARENT_DOCUMENT`, `VERSION_GAP`, `UNKNOWN_MODIFIER` |
| document_activities | `UNKNOWN_DOCUMENT`, `UNKNOWN_VERSION` (no such document and version in Silver), `UNKNOWN_ACTOR` |

Activity event time is validated by parsing only. Approval sequences are T9.

### 6.6 Deduplication and current rows

Decisions, in this order, for the rows of one dataset in one batch:

1. **Invalid row** (any reason above): `REJECTED`, quarantined.
2. **Exact duplicate**: valid rows with identical business values after conversion
   (metadata such as ingestion time and position excluded). The lowest
   `source_row_position` is kept; the others are `DUPLICATE`. This is deterministic
   (`row_number` ordered by position), unlike `dropDuplicates`.
3. **Per business key, with an update-time column:** rows older than the newest are
   `SUPERSEDED`. Two or more *different* rows at the newest time are a **conflicting
   tie**: all of them are `REJECTED` with `CONFLICTING_TIE`, and no winner is guessed.
   For versions and activities (no update time), two different rows under one ID are a
   conflicting tie.
4. **Compare the winner with the current Silver row of its key:** none → insert; older →
   update; same time and same values → unchanged (accepted, as section 19 requires for
   replays); same time and other values → `REJECTED` tie; newer → `SUPERSEDED`. For
   versions and activities, equal values are unchanged and other values are a tie.
5. **Secondary uniqueness:** an incoming winner that would give a document a second
   registration (`DUPLICATE_DOCUMENT_REGISTRATION`) or a second row for the same
   document and version number (`DUPLICATE_VERSION_NUMBER`) is `REJECTED`, together
   with the other incoming rows sharing that value.

Documented behaviour:

- **Invalid latest row:** it is rejected before current rows are chosen, so the latest
  *valid* row of the batch becomes current, or the existing Silver row stays. Silver
  then shows older but valid data, and the rejection is visible in the quarantine.
- **Conflicting tie:** the existing Silver row for that key, if any, stays unchanged.
- **Previously valid rows:** rows already in Silver are never deleted. A key missing from
  a later batch keeps its last current row (deletion detection is T11).

### 6.7 Ownership

`owner_flag` on every current document, evaluated against the current Silver employees:

| Condition | Flag |
|---|---|
| `owner_id` is NULL | `MISSING_OWNER` |
| `owner_id` is not a current Silver employee (unknown, or the employee row was quarantined) | `INVALID_OWNER` |
| employee is `RESIGNED` or `TERMINATED` | `INACTIVE_OWNER` |
| otherwise (`ACTIVE`) | `VALID` |

The document stays in Silver in every case; only invalid source values are quarantined.

`owner_flag` is a column of its own and is **not** one of the `warning_codes`. On a
document, `warning_codes` holds only reference warnings (`UNKNOWN_DEPARTMENT`). The run
log's `warning_rows` counts a document when `owner_flag` is not `VALID` **or**
`warning_codes` is not empty. So the two demo warning rows are DOC001
(`INACTIVE_OWNER`) and DOC003 (`MISSING_OWNER`), both with empty `warning_codes`. To find
ownership exceptions, filter on `owner_flag`, not on `warning_codes`.
The flag is recomputed for all documents on every run, so an employee who resigns in a
later batch changes the flag of an unchanged document (the document row is updated,
its lineage still points to the batch that delivered it).

### 6.8 Versions

- Every valid version row is kept; no version is created, renumbered or removed, and
  `documents.current_version` is never changed.
- `is_latest_version` is true for the highest valid `version_number` of the document in
  Silver.
- `VERSION_GAP` is set on a version whose predecessor number is missing: for versions
  1, 3, 4 it is on version 3. A history starting above 1 flags its first version.
- `MISSING_PARENT_DOCUMENT` when the document is not a current Silver document.
- `VERSION_MISMATCH` (current version ≠ highest valid version) is a T9 reconciliation
  rule.

### 6.9 Quarantine and accounting

`<silver>.quarantine_records`, one row per rejected source row, whatever the number of
reasons:

| Column | Type | Meaning |
|---|---|---|
| `run_id` | STRING | First run that quarantined the row |
| `batch_id`, `source_system`, `source_file`, `source_row_position` | STRING, STRING, STRING, BIGINT | Where the row came from |
| `dataset` | STRING | Silver dataset |
| `key_field`, `business_key` | STRING | Key name and trimmed value; NULL when the ID is missing (the position identifies the row) |
| `reason_codes` | ARRAY<STRING> | Sorted, distinct reason codes |
| `payload_format` | STRING | `JSONL_LINE`, `CSV_FIELDS_JSON` or `PARQUET_ROW_JSON` |
| `original_payload` | STRING | JSON Lines: the original line. CSV: the untrimmed fields as a JSON object. Parquet: the typed row as JSON, timestamps in UTC with microseconds |
| `quarantined_utc` | TIMESTAMP | Run time |

The quarantine is insert-only by `(batch_id, dataset, source_file,
source_row_position)`, so a replay adds nothing.

`<audit>.silver_runs`: a `STARTED` event per run (`dataset = ALL`), a `COMPLETED` event
per dataset with the counts, then `COMPLETED` (or `FAILED` with a sanitized error) for
`ALL`. Counts per dataset:

| Column | Meaning |
|---|---|
| `received` | Bronze rows of this batch and file |
| `accepted` | Current rows from this batch (inserted, updated or unchanged); warnings included |
| `duplicate` | Exact duplicates collapsed |
| `superseded` | Valid rows older than the current row |
| `rejected` | Quarantined rows |
| `warning_rows` | Accepted rows with a warning or a non-`VALID` owner flag |
| `inserted`, `updated`, `unchanged` | Rows of the Silver table after the write, compared with before (flag changes count as updates) |
| `quarantine_inserted` | New quarantine rows |

Before writing, the notebook stops if `received ≠ accepted + duplicate + superseded +
rejected`, if `received` differs from the verified Bronze count, or if a key would not be
unique.

Warning versus rejection, as counted:

| Outcome | Where the row goes | Counted as | Example (owner-verified) |
|---|---|---|---|
| Valid, no exception | Silver table | `accepted` | most rows |
| Valid with a business exception or reference warning | Silver table, with `owner_flag` or `warning_codes` | `accepted`, and also `warning_rows` | DOC000005 `INACTIVE_OWNER`; VER0000005 `VERSION_GAP` |
| Exact duplicate | Not stored a second time | `duplicate` | the second ACT0000001 |
| Older valid row of a key | Not current; not stored | `superseded` | none in these batches |
| Invalid source value | `quarantine_records` only, never the Silver table | `rejected` | REC000007 `INVALID_DATE` |

`warning_rows` is a subset of `accepted`, not a fifth category, so it is not part of
the balance.

### 6.10 Writes, replay and partial failure

- Missing tables are created with the writer's default mode (no explicit mode string),
  then changed only with `MERGE`:
  - **datasets:** match on the business key; update only when a value differs; insert
    new keys; never delete;
  - **quarantine:** insert when not already present.
- Existing tables must be Delta with exactly the expected columns, or nothing is written.
- Bronze tables are only read.
- **Replay** of an identical batch produces the same logical state: every row is
  classified as before, `inserted = updated = 0` and `quarantine_inserted = 0`.
- **Why a replay changes nothing** (from `SparkSilverStore.merge_state`):
  - the dataset `MERGE` matches target and source on the business key;
  - its `WHEN MATCHED` clause has the condition `NOT (t.c <=> s.c)` over every data
    column (business values, derived flags, `warning_codes` and lineage). `<=>` is
    null-safe equality, so a NULL compared with a NULL counts as equal;
  - an identical replay produces the same current state, so no matched row satisfies
    the condition and `updated = 0`; every key already exists, so `inserted = 0`;
  - `silver_run_id` is written only on insert or update, so unchanged rows keep the ID
    of the run that last changed them.
- **Why the quarantine does not grow** (`merge_quarantine`): the `MERGE` matches on
  `(batch_id, dataset, source_file, source_row_position)` and has only `WHEN NOT
  MATCHED THEN INSERT *`. A row already quarantined is matched and left as it was,
  including its first `run_id`, so a replay inserts 0.
- **Owner-verified:** both replays reported `inserted = 0`, `updated = 0` and
  `quarantine_inserted = 0` (6.17).
- **Not atomic across tables.** Quarantine first, then each dataset in dependency order,
  each followed by a stored-count and uniqueness check and a `COMPLETED` event. If the run
  stops midway, rerun it with the same widgets (a new `run_id` is generated). Because each
  step is a deterministic merge towards the same state, the rerun completes the missing
  tables and leaves finished ones unchanged. This recovery path is designed and
  locally reasoned about. It has not been tested on Databricks, and no local test
interrupts a write: the local tests cover complete replays with the reference engine
only (6.18).
- One run at a time per namespace; there is no lock.

### 6.11 Required resources and permissions

In addition to the T6 resources (section 5.2):

```sql
SHOW SCHEMAS IN workspace;

-- Create only what is missing, after confirming you are allowed to:
CREATE SCHEMA IF NOT EXISTS workspace.silver;        -- demo scenario
CREATE SCHEMA IF NOT EXISTS workspace.silver_small;  -- small faulty scenario
```

| Object | Privileges |
|---|---|
| `workspace` catalog | `USE CATALOG` |
| `workspace.bronze` | `USE SCHEMA`, `SELECT` |
| `workspace.audit` | `USE SCHEMA`, `SELECT` (reads `bronze_deliveries`), `CREATE TABLE`, `MODIFY` (writes `silver_runs`) |
| `workspace.silver`, `workspace.silver_small` | `USE SCHEMA`, `CREATE TABLE`, `SELECT`, `MODIFY` |

**Owner-verified:** both schemas exist in the owner's workspace and received the
verified runs (6.17).

The notebook creates tables only, never schemas. If creating schemas is not allowed,
map `silver` to another authorized schema per scenario, or use one schema with different
`table_prefix` values. The prefix then also applies to the Bronze and audit table names,
as in T6, so it works only if Bronze was loaded with the same prefix.

### 6.12 Import the notebook and modules

Add three files to the same workspace folder that already holds the T6 sources (manual
workspace import, as used for T6):

| File | Import as |
|---|---|
| `02_silver.py` | Databricks notebook |
| `silver_support.py` | Python workspace **file** |
| `silver_spark.py` | Python workspace **file** |

`bronze_support.py` must be in that folder too: both Silver modules import it. After any
change to these files in the repository, import them again; imported copies do not update
themselves. Attach serverless compute.

**Owner-verified:** the three files were imported by hand into the folder that holds the
T6 sources, next to `bronze_support.py`. `02_silver` ran on serverless compute without
import errors.

### 6.13 Widget values

```text
# demo-live-001 (demo profile, three datasets) -> workspace.silver
catalog         workspace
schema_mapping  {"bronze":"bronze","silver":"silver","audit":"audit"}
profile         demo
batch_id        demo-live-001
reporting_date  2026-12-30
table_prefix    (empty)
run_id          (empty: a new ID is generated per run)

# small-faulty-live-001 (small profile, faulty variant, six datasets) -> workspace.silver_small
catalog         workspace
schema_mapping  {"bronze":"bronze","silver":"silver_small","audit":"audit"}
profile         small
batch_id        small-faulty-live-001
reporting_date  2026-12-30
table_prefix    (empty)
run_id          (empty)
```

`reporting_date` is validated now and used from T10. A non-empty `run_id` must be 32
lowercase hexadecimal characters and never used before.

### 6.14 Run order

1. Create the two schemas (6.11) and import the files (6.12).
2. **Demo, first run:** open `02_silver`, run the first cells to create the widgets,
   enter the demo values (6.13), then **Run all**. Check that the preflight table shows
   no FAIL, the engine self-check passes, and the printed accounting matches 6.15.
3. **Demo, replay:** **Run all** again with the same values. Expect the same
   classification with `inserted = updated = quarantine_inserted = 0`.
4. Run the demo queries of 6.16.
5. **Full small faulty, first run:** change the widgets to the small values (6.13) and
   **Run all**.
6. **Full, replay:** **Run all** again.
7. Run the full-batch queries of 6.16, and record everything in 6.17.

Running the small batch with the demo `schema_mapping` (or the reverse) fails preflight
with `silver.namespace FAIL`, by design.

### 6.15 Expected results

Derived locally, before the live runs, by running the reference engine over the live
batches' extracted files through the T6 reader. The owner-verified results in 6.17
match every figure below.

`demo-live-001` → `workspace.silver`:

| dataset | received | accepted | duplicate | superseded | rejected | warning_rows |
|---|---:|---:|---:|---:|---:|---:|
| departments | 2 | 2 | 0 | 0 | 0 | 0 |
| employees | 3 | 3 | 0 | 0 | 0 | 0 |
| documents | 4 | 4 | 0 | 0 | 0 | 2 |

- `owner_flag`: DOC001 `INACTIVE_OWNER`, DOC002 `VALID`, DOC003 `MISSING_OWNER`, DOC004
  `VALID` (archived, so no active exception).
- Section 9 query: DEP001 `INACTIVE_OWNER` 1, DEP002 `MISSING_OWNER` 1.
- No quarantine rows.
- First run: inserted 2 / 3 / 4. Replay: inserted 0, updated 0, unchanged 2 / 3 / 4.

`small-faulty-live-001` → `workspace.silver_small`:

| dataset | received | accepted | duplicate | superseded | rejected | warning_rows | Silver rows |
|---|---:|---:|---:|---:|---:|---:|---:|
| departments | 10 | 10 | 0 | 0 | 0 | 0 | 10 |
| employees | 100 | 100 | 0 | 0 | 0 | 0 | 100 |
| documents | 1,000 | 1,000 | 0 | 0 | 0 | 2 | 1,000 |
| document_versions | 2,499 | 2,499 | 0 | 0 | 0 | 1 | 2,499 |
| records | 1,000 | 999 | 0 | 0 | 1 | 0 | 999 |
| document_activities | 5,001 | 5,000 | 1 | 0 | 0 | 0 | 5,000 |
| **Total** | **9,610** | **9,608** | **1** | **0** | **1** | **3** | **9,608** |

Fault outcomes (from the fault manifest; T9 items only preserved):

| Fault | Expected Silver outcome |
|---|---|
| DOC000005, resigned owner | Kept, `owner_flag = INACTIVE_OWNER` |
| DOC000006, null owner | Kept, `owner_flag = MISSING_OWNER` |
| ACT0000001 twice | One Silver event; one `duplicate` |
| REC000007, `2027-02-30` | Quarantined, `reason_codes = [INVALID_DATE]`, original JSON line kept |
| DOC000002, version 2 missing | Versions 1, 3, 4 kept; version 3 (VER0000005) has `VERSION_GAP`; version 4 is latest; `current_version` stays 4 |
| DOC000010, no registration | No `records` row (reported by T9) |
| REC001001 / DOC001001, RMS only | Kept in `records` (reported by T9) |
| DOC000014, ACTIVE vs ARCHIVED | Both values kept: `documents.document_status = ACTIVE`, `records.archive_status = ARCHIVED` (reported by T9) |

No other issue was found in the live batches: every other row passed every rule, and
there are no other owner exceptions or warnings. `VER0002501` (version 0) and
`VER0002502` (negative size) exist only in the generator's test extracts; the local
tests confirm their rejection (`NONPOSITIVE_VERSION`, `NEGATIVE_SIZE`). They are not in
the live batch.

### 6.16 Verification SQL

Read-only queries for the SQL Editor. The owner ran checks that cover the results
recorded in 6.17: tables, row counts, ownership, quarantine, deduplication, version
history, flattened details, isolation and Delta format. The queries below reproduce
those checks. Queries marked *(suggested)* were not part of the recorded evidence.

**Both scenarios**

```sql
SHOW TABLES IN workspace.silver;        -- departments, employees, documents, quarantine_records
SHOW TABLES IN workspace.silver_small;  -- six datasets and quarantine_records
DESCRIBE DETAIL workspace.silver.documents;        -- format = delta
DESCRIBE DETAIL workspace.silver_small.documents;  -- format = delta

-- Isolation: each namespace holds only its own batch; demo still 4 documents.
SELECT 'silver' AS namespace, batch_id, COUNT(*) AS documents
FROM workspace.silver.documents GROUP BY batch_id
UNION ALL
SELECT 'silver_small', batch_id, COUNT(*)
FROM workspace.silver_small.documents GROUP BY batch_id;

-- (suggested) Run log: every dataset balances; replays insert and update nothing.
-- The recorded accounting in 6.17 comes from the notebook's printed summary.
SELECT batch_id, run_id, dataset, status, received, accepted, duplicate, superseded,
       rejected, warning_rows, inserted, updated, unchanged, quarantine_inserted,
       received = accepted + duplicate + superseded + rejected AS balanced, event_utc
FROM workspace.audit.silver_runs
ORDER BY event_utc;
```

**Demo (`workspace.silver`)**

```sql
-- Architecture section 9 query: DEP001 INACTIVE_OWNER 1, DEP002 MISSING_OWNER 1.
SELECT department_id, owner_flag, COUNT(*) AS affected_documents
FROM workspace.silver.documents
WHERE document_status = 'ACTIVE' AND owner_flag <> 'VALID'
GROUP BY department_id, owner_flag
ORDER BY department_id, owner_flag;

SELECT document_id, department_id, owner_id, document_status, owner_flag,
       batch_id, source_row_position, silver_run_id
FROM workspace.silver.documents
ORDER BY document_id;
```

**Full small faulty (`workspace.silver_small`)**

```sql
-- Row counts: 10 / 100 / 1000 / 2499 / 999 / 5000.
SELECT 'departments' AS dataset, COUNT(*) AS silver_rows FROM workspace.silver_small.departments
UNION ALL SELECT 'employees', COUNT(*) FROM workspace.silver_small.employees
UNION ALL SELECT 'documents', COUNT(*) FROM workspace.silver_small.documents
UNION ALL SELECT 'document_versions', COUNT(*) FROM workspace.silver_small.document_versions
UNION ALL SELECT 'records', COUNT(*) FROM workspace.silver_small.records
UNION ALL SELECT 'document_activities', COUNT(*) FROM workspace.silver_small.document_activities;

-- Unique keys: every query returns no rows.
SELECT document_id FROM workspace.silver_small.documents GROUP BY document_id HAVING COUNT(*) > 1;
SELECT document_id, version_number FROM workspace.silver_small.document_versions
GROUP BY document_id, version_number HAVING COUNT(*) > 1;
SELECT document_id FROM workspace.silver_small.records GROUP BY document_id HAVING COUNT(*) > 1;
SELECT activity_id FROM workspace.silver_small.document_activities GROUP BY activity_id HAVING COUNT(*) > 1;

-- Ownership: VALID 998, INACTIVE_OWNER 1 (DOC000005), MISSING_OWNER 1 (DOC000006).
SELECT owner_flag, COUNT(*) AS documents
FROM workspace.silver_small.documents GROUP BY owner_flag ORDER BY owner_flag;

SELECT document_id, department_id, owner_id, document_status, owner_flag, warning_codes
FROM workspace.silver_small.documents
WHERE owner_flag <> 'VALID'
ORDER BY document_id;

-- Quarantine: one row, REC000007 with INVALID_DATE and the original JSON line.
SELECT dataset, business_key, reason_codes, source_system, source_file,
       source_row_position, payload_format,
       get_json_object(original_payload, '$.document_id') AS document_id,
       get_json_object(original_payload, '$.retention_end_date') AS retention_end_date,
       original_payload
FROM workspace.silver_small.quarantine_records;

-- The rejected record is not among the accepted records (expect 0).
SELECT COUNT(*) AS accepted_copies FROM workspace.silver_small.records
WHERE record_id = 'REC000007';

-- Duplicate collapsed: 2 rows in Bronze, 1 in Silver.
SELECT 'bronze' AS layer, COUNT(*) AS rows FROM workspace.bronze.document_activities
WHERE _batch_id = 'small-faulty-live-001' AND activity_id = 'ACT0000001'
UNION ALL
SELECT 'silver', COUNT(*) FROM workspace.silver_small.document_activities
WHERE activity_id = 'ACT0000001';

SELECT COUNT(*) AS activities, COUNT(DISTINCT activity_id) AS distinct_ids
FROM workspace.silver_small.document_activities;  -- 5000 and 5000

-- Flattened details: that event, then a sample of workflow transitions.
SELECT activity_id, workflow_id, version_number, activity_type, previous_status,
       new_status, comments, source_row_position
FROM workspace.silver_small.document_activities WHERE activity_id = 'ACT0000001';

SELECT activity_type, previous_status, new_status, COUNT(*) AS events
FROM workspace.silver_small.document_activities
GROUP BY activity_type, previous_status, new_status
ORDER BY events DESC
LIMIT 20;

-- Version gap: versions 1, 3, 4; VERSION_GAP on 3; latest is 4; 1000 latest rows in total.
SELECT v.version_id, v.version_number, v.is_latest_version, v.warning_codes,
       d.current_version
FROM workspace.silver_small.document_versions AS v
JOIN workspace.silver_small.documents AS d ON d.document_id = v.document_id
WHERE v.document_id = 'DOC000002'
ORDER BY v.version_number;

SELECT COUNT_IF(is_latest_version) AS latest_rows,
       COUNT_IF(array_contains(warning_codes, 'VERSION_GAP')) AS gap_rows
FROM workspace.silver_small.document_versions;

-- (suggested) Preserved for T9: no registration for DOC000010, orphan REC001001, archive conflict DOC000014.
SELECT COUNT(*) AS registrations FROM workspace.silver_small.records
WHERE document_id = 'DOC000010';
SELECT record_id, document_id, archive_status FROM workspace.silver_small.records
WHERE record_id = 'REC001001';
SELECT d.document_id, d.document_status, r.archive_status
FROM workspace.silver_small.documents AS d
JOIN workspace.silver_small.records AS r ON r.document_id = d.document_id
WHERE d.document_id = 'DOC000014';

-- (suggested) Typed values: legal_hold is BOOLEAN, dates are DATE.
SELECT legal_hold, COUNT(*) FROM workspace.silver_small.records GROUP BY legal_hold;
DESCRIBE TABLE workspace.silver_small.records;

-- (suggested) Lineage: every Silver document points at its Bronze source row (expect 0).
SELECT COUNT(*) AS unmatched
FROM workspace.silver_small.documents AS s
LEFT ANTI JOIN workspace.bronze.documents AS b
  ON b._batch_id = s.batch_id AND b._source_file = s.source_file
 AND b._source_row_position = s.source_row_position AND b.document_id = s.document_id;
```

**Replay and Bronze unchanged** *(suggested)*

```sql
-- MERGE operation metrics of the replay: numTargetRowsInserted and
-- numTargetRowsUpdated should be 0 (Delta may still record a commit).
DESCRIBE HISTORY workspace.silver_small.documents;

-- Bronze untouched: still 9 and 9,610 rows (query b of section 5.11), and no new
-- Bronze commits after the T6 loads.
DESCRIBE HISTORY workspace.bronze.documents;
```

### 6.17 Observed results

**Owner-verified.** The repository owner ran these on Databricks and reported the
results below. This document only records them.

Environment:

| Item | Value |
|---|---|
| Workspace | Databricks Free Edition |
| Compute | Serverless notebook compute; SQL checks in a Serverless Starter SQL Warehouse |
| Catalog | `workspace` |
| Schemas | `workspace.bronze`, `workspace.silver` (demo), `workspace.silver_small` (full), `workspace.audit` |
| Files | `02_silver` notebook, `silver_support.py` and `silver_spark.py`, imported by hand next to the T6 sources |
| `reporting_date` | `2026-12-30` |

Runs:

| Batch | Run | `run_id` | Preflight | Engine self-check |
|---|---|---|---|---|
| `demo-live-001` (demo) → `workspace.silver` | First run | `5b251b4ac9ed4e79867c847a34eb2283` | Passed | Passed |
| `demo-live-001` | Identical replay | `22df31f33ddc437a84a7974bac5c6b3d` | Passed | Passed |
| `small-faulty-live-001` (small, faulty) → `workspace.silver_small` | First run | `e3e00a0c4e73464c9ee7b4da9ea0ad83` | Passed | Passed |
| `small-faulty-live-001` | Identical replay | `0fc074fed978471e8ab0cf954fbae4a2` | Passed | Passed |

#### Demo batch, first run

| dataset | received | accepted | duplicate | superseded | rejected | warning_rows | inserted |
|---|---:|---:|---:|---:|---:|---:|---:|
| departments | 2 | 2 | 0 | 0 | 0 | 0 | 2 |
| employees | 3 | 3 | 0 | 0 | 0 | 0 | 3 |
| documents | 4 | 4 | 0 | 0 | 0 | 2 | 4 |
| **Total** | **9** | **9** | **0** | **0** | **0** | **2** | **9** |

Quarantine inserted: 0. Balance: 9 = 9 + 0 + 0 + 0.

SQL checks:

- Four tables in `workspace.silver`: `departments`, `employees`, `documents`,
  `quarantine_records`.
- 2 departments, 3 employees, 4 distinct documents, 0 quarantine rows.
- `DESCRIBE DETAIL workspace.silver.documents`: Delta format.

| document_id | department_id | owner_id | document_status | owner_flag |
|---|---|---|---|---|
| DOC001 | DEP001 | EMP001 | ACTIVE | INACTIVE_OWNER |
| DOC002 | DEP001 | EMP002 | ACTIVE | VALID |
| DOC003 | DEP002 | NULL | ACTIVE | MISSING_OWNER |
| DOC004 | DEP002 | EMP003 | ARCHIVED | VALID |

Active ownership exceptions (architecture section 9 query): DEP001 `INACTIVE_OWNER` 1,
DEP002 `MISSING_OWNER` 1, exactly two in total.

#### Demo batch, identical replay

| dataset | unchanged | inserted | updated |
|---|---:|---:|---:|
| departments | 2 | 0 | 0 |
| employees | 3 | 0 | 0 |
| documents | 4 | 0 | 0 |
| **Total** | **9** | **0** | **0** |

Quarantine inserted: 0. The two ownership warning rows were kept.

#### Full small faulty batch, first run

| dataset | received | accepted | duplicate | superseded | rejected | warning_rows | inserted | quarantine_inserted |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| departments | 10 | 10 | 0 | 0 | 0 | 0 | 10 | 0 |
| employees | 100 | 100 | 0 | 0 | 0 | 0 | 100 | 0 |
| documents | 1,000 | 1,000 | 0 | 0 | 0 | 2 | 1,000 | 0 |
| document_versions | 2,499 | 2,499 | 0 | 0 | 0 | 1 | 2,499 | 0 |
| records | 1,000 | 999 | 0 | 0 | 1 | 0 | 999 | 1 |
| document_activities | 5,001 | 5,000 | 1 | 0 | 0 | 0 | 5,000 | 0 |
| **Total** | **9,610** | **9,608** | **1** | **0** | **1** | **3** | **9,608** | **1** |

Updated: 0. Balance: 9,610 = 9,608 accepted + 1 duplicate + 0 superseded + 1 rejected.
The 3 warning rows are part of the 9,608 accepted rows.

SQL checks:

- Seven tables in `workspace.silver_small`: `departments`, `employees`, `documents`,
  `document_versions`, `records`, `document_activities`, `quarantine_records`.
- `DESCRIBE DETAIL workspace.silver_small.documents`: Delta format.
- Ownership: `VALID` 998, `INACTIVE_OWNER` 1, `MISSING_OWNER` 1.

  | document_id | department_id | owner_id | document_status | owner_flag |
  |---|---|---|---|---|
  | DOC000005 | DEP009 | EMP00019 | ACTIVE | INACTIVE_OWNER |
  | DOC000006 | DEP007 | NULL | ACTIVE | MISSING_OWNER |

- Quarantine: exactly one row.

  | Field | Value |
  |---|---|
  | `business_key` | REC000007 |
  | document (from the payload) | DOC000007 |
  | `source_system` | RMS |
  | `source_file` | `records.jsonl` |
  | `source_row_position` | 264 |
  | `reason_codes` | `[INVALID_DATE]` |
  | invalid value | `retention_end_date = 2027-02-30` |
  | `original_payload` | the original JSON line, preserved |

  REC000007 is absent from `workspace.silver_small.records`.
- Deduplication: ACT0000001 occurs once in Silver; 5,000 activities with 5,000 distinct
  IDs.
- Version history of DOC000002: versions 1, 3 and 4; version 2 is missing. Version 3
  carries `VERSION_GAP`. Version 4 has `is_latest_version = true`; versions 1 and 3
  have `false`.
- Nested details: `previous_status`, `new_status` and `comments` are flattened columns;
  sample workflow transitions were checked with SQL.
- Isolation: `workspace.silver.documents` still held the 4 demo documents after the full
  run.

#### Full small faulty batch, identical replay

| dataset | unchanged | inserted | updated |
|---|---:|---:|---:|
| departments | 10 | 0 | 0 |
| employees | 100 | 0 | 0 |
| documents | 1,000 | 0 | 0 |
| document_versions | 2,499 | 0 | 0 |
| records | 999 | 0 | 0 |
| document_activities | 5,000 | 0 | 0 |
| **Total** | **9,608** | **0** | **0** |

The replay classified the batch exactly as the first run did: received 9,610, accepted
9,608, duplicate 1, superseded 0, rejected 1, warning rows 3. No quarantine row was
added.

Both replays confirm idempotent Silver processing of an identical batch.

### 6.18 Limitations and unverified scenarios

| Scenario | Status |
|---|---|
| Rules, decisions, accounting, replay and fault expectations | Local automated tests (85 tests, reference engine) and owner-verified on Databricks for the two live batches |
| Spark compilation of the rules (`silver_spark.py`) | Owner-verified: the engine self-check passed in all four runs. Only the probe batch and the two live batches have exercised it |
| Demo and full runs and identical replays on Databricks | Owner-verified (6.17) |
| Partial failure and rerun recovery | Designed (6.10). Not tested on Databricks, and no local test interrupts a write; only complete replays are tested locally |
| Rules that the live batches do not trigger (ties, superseded rows, most reason codes) | Local tests and the probe self-check only; no live batch contains them |
| Concurrent runs on one namespace | Not supported; no lock |
| Several batches of one scenario | Supported by the current-row rules and covered by local tests; not run on Databricks. Late-event windows and watermarks are T11 |
| Hard deletes, quarantined counterparts, reconciliation | T11 and T9 |
| Cascading secondary-key conflicts across batches | Detected before the write (the run stops with a uniqueness error) rather than resolved |
| Quarantine history | Insert-only: a row quarantined in one run stays even if a later batch makes its key valid |
| Status aliases | Only case and whitespace are normalized, and HR name aliases are a project assumption: section 18 lists no spellings |
| Probe coverage | Synthetic ASCII values only; non-ASCII text and very large numbers are not in the probe |
| Quality gates (T8), reconciliation (T9), Gold (T10) | Not built |
| Scale profile and performance | Not run or measured. Serverless compute does not cache DataFrames, so the plan re-reads Bronze and Silver for each count; adequate for 9,610 rows |

### 6.19 Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `ModuleNotFoundError: silver_support` or `bronze_support` | Import all modules as files into the notebook's folder (6.12) |
| `spark.time_zone FAIL` | The session zone could not be set to UTC. Rerun from the first cell |
| `parameters FAIL ... schema_mapping.silver` | Add the `silver` role; it must differ from `bronze` and `audit` |
| `schema.silver FAIL ... not found` | Create the schema (6.11) |
| `bronze.table FAIL ... run 01_bronze` | The Bronze table of a required dataset does not exist |
| `bronze.deliveries FAIL` or `never completed` | Run or rerun `01_bronze` for this batch first |
| `bronze.batch_identity FAIL ... profile` | The `profile` widget does not match the batch |
| `bronze.rows FAIL` | Bronze rows of the batch differ from the delivery record; investigate Bronze (section 5.15) before continuing |
| `silver.table FAIL` | A table with that name exists with other columns or is not Delta. Do not alter it; use another schema |
| `silver.namespace FAIL ... already holds` | The Silver schema belongs to another scenario. Use that scenario's `schema_mapping` (6.13) |
| `silver.run_id FAIL` | Leave `run_id` empty |
| `Engine self-check FAILED` | Spark and the reference disagree on the probe. Nothing was written; record the message and report it as a defect |
| `Silver accounting FAILED` | Counts do not balance or a key would not be unique. Nothing was written; record the message |
| The run stopped during the write | Rerun with the same widgets (6.10). Check `silver_runs` for the `FAILED` event. This path is designed but has not been exercised live; compare the stored counts with 6.15 afterwards |
| A replay reports `updated > 0` | A value differs from the stored row: the Bronze batch changed (T6 should have refused it), the files imported into the workspace are older or newer than the ones that wrote the rows, or a dependency such as an employee's status changed. Compare the rows with the 6.16 queries before rerunning |

## 7. Databricks data quality (T8)

**Status: implemented, tested locally, and run on Databricks by the repository owner.**
The owner ran `03_quality` for `demo-live-001` and `small-faulty-live-001`, a first
attempt and a replay of each, on Databricks Free Edition serverless notebook compute,
with SQL checks in a Serverless Starter SQL Warehouse. The first demo attempt failed
while creating the audit table (`KeyError: 'double'`); after the fix, all four attempts
succeeded and matched the locally derived expected results (7.13) exactly (7.15). T8
was merged through PR #13.

Not observed on Databricks: a failing gate, incremental feeds, the scale profile,
concurrent runs and downstream enforcement of the gate (7.16).

| Label | Meaning |
|---|---|
| **Local automated tests** | `pytest` on WSL: `tests/unit/test_quality_support.py` (reference engines) and `tests/unit/test_quality_spark_write.py` (write path with a pyspark stand-in); no Spark or Delta |
| **Expected** | Derived locally from the reference engines and the live batches' extracted files, before the live runs |
| **Owner-verified** | Run by the repository owner on Databricks; recorded in 7.15 |
| **Suggested** | A query or step whose result has not been recorded |

### 7.1 Purpose and boundaries

`notebooks/03_quality.py` answers one question for one batch: is the Silver state that
`02_silver` produced complete, consistent and within the section 19 gates? Architecture
section 16 gives it "uniqueness, types, references and counts"; section 19 gives the
gates and `audit.data_quality_results`. T8 acceptance (section 24): **known quality
faults are detected and counts balance.**

It reads, and never writes:

- `<audit>.bronze_deliveries` and the Bronze rows of the batch (T6);
- `<audit>.silver_runs`, the Silver tables and `quarantine_records` of the namespace (T7).

It writes only `<audit>.data_quality_results`.

Out of scope, by task:

| Not in T8 | Task |
|---|---|
| `MISSING_RMS`, `MISSING_DMS`, `ARCHIVE_CONFLICT`, `VERSION_MISMATCH`, `INVALID_SEQUENCE`, records → documents references, `silver.reconciliation_results` | T9 |
| Gold reports, including `data_quality_summary` | T10 |
| Watermarks, real incremental feeds, late events | T11 |
| `audit.ingestion_audit`, publication record, failure-recovery framework | T12 |

Silver's transformations are not repeated: T8 only measures the state and the evidence
Silver left behind, and checks that the Silver classifications (`owner_flag`,
`is_latest_version`) still agree with the data.

### 7.2 Files and the two engines

| File | Import as | Role |
|---|---|---|
| `notebooks/03_quality.py` | Databricks notebook | Widgets, preflight, engine self-check, evaluation, write, gate |
| `notebooks/quality_support.py` | Python workspace file | Rule catalogue, severities, thresholds, Silver-run selection, evaluation, preflight and a pure-Python measurement engine. No Spark; covered by local pytest |
| `notebooks/quality_spark.py` | Python workspace file | The same measurements with DataFrame aggregations; evidence reads and the results `MERGE`. Databricks only |
| `bronze_support.py`, `silver_support.py`, `silver_spark.py` | Python workspace files (already imported for T6 and T7) | Contracts, Silver column layout, the T7 Spark store; reused, not changed |

Every rule is measured as counts: rows evaluated, rows failed and up to five sorted sample
keys. `quality_support.measure_state` computes them from Python rows (the local tests);
`quality_spark.measure_state` computes the same with Spark (aggregates, joins and one
window; no UDFs, `toPandas` or row loops; only aggregates and samples are collected).
Before any write, `03_quality` runs both on a synthetic probe state (T7's probe Silver
state, edited so that every rule fails at least once) and stops if they differ. The
decisions in `evaluate` are shared and covered by the local tests.

### 7.3 Which Silver state is evaluated

- The **latest Silver run of the namespace** (by its `STARTED` event) is selected. It must
  be a run of the requested batch and have a `COMPLETED` `ALL` event. Otherwise the gate
  is blocked (`SILVER_RUN_EVIDENCE FAIL`) with the reason: no run, the run `FAILED`, the
  run never finished, or a later batch has already changed the state.
- The accounting comes from that run's per-dataset `COMPLETED` events only. Earlier
  attempts of the batch stay in `silver_runs` but are never summed, so a Silver replay is
  not double counted.
- The state rules run on the current Silver tables of the namespace. Quarantine rules
  use only the quarantine rows whose `batch_id` is the requested batch.
- **Isolation:** the widgets choose one namespace (`workspace.silver` for the demo,
  `workspace.silver_small` for the small batch). A batch evaluated against the wrong
  namespace finds no Silver run of its own and is blocked; a batch delivered under
  another profile is refused by preflight. The audit table is shared; every row names
  its namespace, batch, profile, variant and mode.

### 7.4 Severities and statuses

| Severity | Meaning | Statuses |
|---|---|---|
| `BLOCKING` | A failure, or missing evidence, fails the gate | `PASS`, `FAIL`, `NOT_EVALUATED`, `SKIPPED` |
| `WARNING` | A finding for human review; never blocks; the rows stay accepted in Silver | `PASS`, `WARN`, `NOT_EVALUATED`, `SKIPPED` |

- `SKIPPED`: the dataset is not part of the profile's mode (section 16), or the rule is
  assigned to another task (records references, T9), or the threshold does not apply
  (an empty source for the rejection threshold).
- `NOT_EVALUATED`: the evidence the rule needs is missing (no Silver counts, no
  delivery, a table that failed its schema check). It is never read as a pass. On a
  blocking rule it fails the gate.

### 7.5 Rule catalogue

Per dataset of the mode (`ALL` marks batch-level rows):

| Rule | Severity | Fails when |
|---|---|---|
| `SILVER_RUN_EVIDENCE` (`ALL`) | BLOCKING | 7.3 conditions not met |
| `UPSTREAM_EVIDENCE` | BLOCKING | No `COMPLETED` Bronze delivery with one fingerprint, or no single `COMPLETED` Silver event with counts for the dataset |
| `SCHEMA_CONTRACT` | BLOCKING | The Silver table is missing, not Delta, or its columns or types differ from the T7 layout |
| `SOURCE_COUNT_MATCH` | BLOCKING | Manifest count, completed Bronze load count, Bronze rows of batch and file, and Silver `received` are not all equal (`failed` = largest difference) |
| `EMPTY_SNAPSHOT` | BLOCKING | A required full snapshot has 0 rows. A zero-change incremental feed passes |
| `ROW_ACCOUNTING` | BLOCKING | `received ≠ accepted + duplicate + superseded + rejected` |
| `REJECTION_THRESHOLD` | BLOCKING | `rejected / received > 5 %` (threshold 0.05, `<=`); `SKIPPED` for an empty source |
| `STATE_ROW_COUNT` | BLOCKING | Silver rows ≠ `inserted + updated + unchanged` of the evaluated run: rows appeared or vanished outside `02_silver` |
| `DUPLICATES_COLLAPSED` | WARNING | Exact duplicate source rows were collapsed (`failed` = `duplicate`) |
| `QUARANTINE_ACCOUNTING` | BLOCKING | Fewer quarantine rows for the batch than `rejected`, or a quarantine row without reason codes, with an unknown code or without its payload |
| `REJECTED_MISSING_VALUES`, `REJECTED_INVALID_DATES`, `REJECTED_INVALID_TYPES`, `REJECTED_INVALID_STATUS`, `REJECTED_RULE_VIOLATIONS`, `REJECTED_CONFLICTS` | WARNING | Quarantined rows of the batch with a reason code of that group (every T7 reason code belongs to exactly one group); samples are business keys, or `row <position>` when the ID was missing |
| `REQUIRED_FIELDS` | BLOCKING | A required field, derived column (`owner_flag`, `is_latest_version`), `warning_codes`, lineage column or `silver_run_id` is NULL |
| `PRIMARY_KEY_UNIQUE` | BLOCKING | A key value occurs more than once, or is NULL |
| `BUSINESS_KEY_UNIQUE` (versions, records) | BLOCKING | `(document_id, version_number)` or the records `document_id` occurs more than once |
| `ALLOWED_VALUES` (departments, employees, documents) | BLOCKING | A status outside the section 18 list, or an `owner_flag` outside the four flags |
| `VALID_RANGES` (employees, documents, versions, records) | BLOCKING | The T7 row rules fail on a stored row: nonpositive version or retention, negative size, exit before joining, expiry before creation, inverted retention dates |
| `REFERENTIAL_INTEGRITY` | WARNING | A department head, department, document, document version, modifier or actor does not exist in Silver. `SKIPPED` for records (T9) |
| `OWNER_FLAG_CONSISTENCY` | BLOCKING | A stored `owner_flag` differs from the flag recomputed from the current employees |
| `OWNER_MISSING`, `OWNER_INVALID`, `OWNER_INACTIVE` | WARNING | Documents with that `owner_flag`, each counted separately |
| `OWNER_COMPLETENESS` | WARNING | Fewer than 98 % of documents have a recorded, known owner (threshold 0.98, `>=`) |
| `VERSION_GAPS` | WARNING | A version whose predecessor number is missing |
| `LATEST_VERSION_FLAG` | BLOCKING | `is_latest_version` is not true exactly for the highest version of each document |
| `QUALITY_GATE` (`ALL`) | BLOCKING | Any blocking rule above is `FAIL` or `NOT_EVALUATED`. `evaluated` = blocking rows checked, `failed` = blocking rows not passing |

The only thresholds are the two of section 19; no other limit is applied.

### 7.6 Thresholds, snapshots and owner completeness

- **5 % rejection, per required nonempty source:** decided in integers,
  `rejected × 100 ≤ received × 5`, so exactly 5 % passes and 5.1 % fails. `measured_value`
  shows the ratio, rounded to six decimals.
- **Empty snapshots:** every T5 batch is a full extract (section 4, "Start with full
  loads"), so every delivery is a `FULL_SNAPSHOT` and an empty one blocks. The
  zero-change incremental case (`INCREMENTAL`, 0 rows → `PASS`) is decided and tested
  now, but no incremental delivery exists until T11. Section 19 also says not to compare
  incremental input with the total table size: `STATE_ROW_COUNT` compares the table with
  the run's own `inserted + updated + unchanged`, never with `received`.
- **Owner completeness:** `complete = documents − MISSING_OWNER − INVALID_OWNER`, over all
  current documents. An inactive owner is recorded and is a known employee, so the owner
  counts as **present**; the document is still flagged separately by `OWNER_INACTIVE`.
  Completeness asks "is an owner recorded and identifiable?"; `OWNER_INACTIVE` asks "is
  that owner still employed?". On the demo, DOC001 (resigned owner) is complete but
  inactive, and DOC003 (no owner) is incomplete, which gives 3 of 4 = 0.75. This split is a project interpretation: section
  19 does not define completeness further. Below 98 % (`complete × 100 < documents × 98`)
  gives `WARN`; exactly 98 % passes. It never blocks.

### 7.7 Audit table design

`<audit>.data_quality_results`, one row per quality attempt, dataset and rule:

| Column | Type | Meaning |
|---|---|---|
| `run_id` | STRING | The quality attempt (new per run) |
| `silver_run_id` | STRING | The evaluated Silver run; NULL when none qualified |
| `batch_id`, `profile`, `variant`, `mode` | STRING | The batch and its identity from the delivery log |
| `silver_namespace` | STRING | `catalog.silver_schema.prefix` evaluated |
| `reporting_date` | DATE | Widget value, recorded for traceability (used from T10) |
| `dataset` | STRING | A dataset, or `ALL` |
| `rule_code`, `category`, `severity` | STRING | 7.5 |
| `status` | STRING | 7.4 |
| `evaluated`, `failed` | BIGINT | Rows (or items) checked and failing; NULL when `SKIPPED` or `NOT_EVALUATED` |
| `measured_value`, `threshold`, `comparison` | DOUBLE, DOUBLE, STRING | For the two threshold rules |
| `sample_keys` | ARRAY<STRING> | Up to five sorted failing keys |
| `detail` | STRING | Counts or the reason, at most 500 characters; no secrets or paths |
| `evaluated_utc` | TIMESTAMP | Attempt time; the same for every row of an attempt |

- **Write:** the table is created with the writer's default mode if missing, then
  changed only by one `MERGE ... WHEN NOT MATCHED THEN INSERT *` keyed on `(run_id,
  dataset, rule_code)`. An attempt's rows arrive in one Delta commit of one table, so
  they appear together or not at all. After the write the notebook checks that exactly
  that many rows are stored for the attempt.
- **Attempts and history:** each run of `03_quality` gets a new `run_id` (a reused one
  is refused), so earlier attempts are never changed. To read the current verdict, take
  the latest attempt per `(silver_namespace, batch_id)` (query in 7.14); never add up
  rows across attempts.
- **Why the audit history grows on replay while Silver does not:** Silver tables hold
  business state, one current row per business key; `02_silver` merges by that key with
  change detection, so an identical replay changes nothing. The quality table holds
  evidence of each evaluation, keyed by the attempt's `run_id`; every attempt is a new
  observation, so a replay adds a new set of rows and leaves the earlier attempt as it
  was. 126 rows per attempt is expected; 252 rows for a batch after two attempts is
  history, not duplication. Readers take the latest attempt, never the sum.
- **Nothing else is written.** Bronze, Silver, the quarantine and both run logs are only
  read. There is no transaction across tables, and none is needed: the only write is the
  single results `MERGE`.

### 7.8 The gate and dependent processing

The notebook raises `QualityGateFailed` after recording the results when the gate fails,
so a job stops and a person running the next notebook sees the failure. `04_reconcile`
(T9, section 8.3) checks the latest quality attempt of its namespace and refuses to
compare unless its `QUALITY_GATE` is `PASS` for the current Silver run (owner-verified,
8.15). `05_gold` (T10, 9.5) applies the same rule; `06_publish` does not exist yet
(T12). Warnings never raise.

### 7.9 Required resources and permissions

No new schema. In addition to sections 5.2 and 6.11:

| Object | Privileges |
|---|---|
| `workspace.bronze` | `USE SCHEMA`, `SELECT` |
| `workspace.silver`, `workspace.silver_small` | `USE SCHEMA`, `SELECT` |
| `workspace.audit` | `USE SCHEMA`, `SELECT`, `CREATE TABLE`, `MODIFY` (creates and writes `data_quality_results`) |

### 7.10 Import the notebook and modules

Add three files to the workspace folder that already holds the T6 and T7 sources (manual
workspace import; **owner-verified**, including the re-import of the two corrected modules
described in 7.15):

| File | Import as |
|---|---|
| `03_quality.py` | Databricks notebook |
| `quality_support.py` | Python workspace **file** |
| `quality_spark.py` | Python workspace **file** |

`bronze_support.py`, `silver_support.py` and `silver_spark.py` must be in the same folder:
the quality modules import them. Re-import after any repository change. Attach
serverless compute.

### 7.11 Widget values

The same widgets and values as `02_silver` (6.13):

```text
# demo-live-001 -> evaluates workspace.silver
catalog         workspace
schema_mapping  {"bronze":"bronze","silver":"silver","audit":"audit"}
profile         demo
batch_id        demo-live-001
reporting_date  2026-12-30
table_prefix    (empty)
run_id          (empty: a new ID is generated per attempt)

# small-faulty-live-001 -> evaluates workspace.silver_small
catalog         workspace
schema_mapping  {"bronze":"bronze","silver":"silver_small","audit":"audit"}
profile         small
batch_id        small-faulty-live-001
reporting_date  2026-12-30
table_prefix    (empty)
run_id          (empty)
```

### 7.12 Run order

1. Import the files (7.10). No `02_silver` rerun is needed: the T7 runs recorded in 6.17
   are the latest Silver runs of both namespaces.
2. **Demo, first attempt:** open `03_quality`, run the first cells to create the
   widgets, enter the demo values, then **Run all**. Check: preflight without FAIL, the
   engine self-check passes, the printed results match 7.13, the gate passes.
3. **Demo, replay:** **Run all** again with the same values (`run_id` empty). Expect the
   same outcomes under a new `run_id`; the first attempt's rows stay unchanged.
4. **Full, first attempt and replay:** the same with the small values.
5. Run the 7.14 queries and record everything in 7.15.

### 7.13 Expected results

Derived locally, before the live runs: the live batches' extracted files went through
the T6 reader, the T7 Silver reference and the T8 evaluation, first run and replay. The
owner-verified results in 7.15 match every figure below.

| Batch → namespace | Silver run evaluated | Rows | PASS | WARN | FAIL | NOT_EVALUATED | SKIPPED | Gate |
|---|---|---:|---:|---:|---:|---:|---:|---|
| `demo-live-001` → `workspace.silver` | `22df31f33ddc437a84a7974bac5c6b3d` (the T7 replay) | 126 | 63 | 3 | 0 | 0 | 60 | PASS (evaluated 37 blocking rows, failed 0) |
| `small-faulty-live-001` → `workspace.silver_small` | `0fc074fed978471e8ab0cf954fbae4a2` (the T7 replay) | 126 | 120 | 5 | 0 | 0 | 1 | PASS (evaluated 72 blocking rows, failed 0) |

Demo warnings (all `documents`):

| Rule | evaluated | failed | measured | sample_keys |
|---|---:|---:|---:|---|
| `OWNER_INACTIVE` | 4 | 1 | | `[DOC001]` |
| `OWNER_MISSING` | 4 | 1 | | `[DOC003]` |
| `OWNER_COMPLETENESS` | 4 | 1 | 0.75 | `[DOC003]` |

The demo's 60 `SKIPPED` rows are every rule of `document_versions`, `records` and
`document_activities` (section 16). Owner completeness is 3 of 4 = 75 %, below 98 %,
so it is flagged for review; the two exceptions stay accepted, and the gate passes.

Full warnings (the known faults of the fault manifest):

| Dataset | Rule | evaluated | failed | sample_keys |
|---|---|---:|---:|---|
| documents | `OWNER_INACTIVE` | 1,000 | 1 | `[DOC000005]` |
| documents | `OWNER_MISSING` | 1,000 | 1 | `[DOC000006]` |
| document_versions | `VERSION_GAPS` | 2,499 | 1 | `[VER0000005]` |
| records | `REJECTED_INVALID_DATES` | 1,000 | 1 | `[REC000007]` |
| document_activities | `DUPLICATES_COLLAPSED` | 5,001 | 1 | `[]` (duplicates are not stored) |

Other full results: `REJECTION_THRESHOLD` passes everywhere (records 1 of 1,000 =
0.001); `OWNER_COMPLETENESS` passes at 999 of 1,000 = 0.999; `QUARANTINE_ACCOUNTING`
passes for records (1 rejected, 1 quarantined); every `ROW_ACCOUNTING`,
`SOURCE_COUNT_MATCH` and `STATE_ROW_COUNT` passes; the one `SKIPPED` row is records
`REFERENTIAL_INTEGRITY` (the orphan REC001001 is T9). The missing registration of
DOC000010 and the archive conflict on DOC000014 are reconciliation faults (T9) and
produce no T8 finding.

Replay of either batch: 126 new rows with the same `status`, `evaluated`, `failed` and
`sample_keys` under a new `run_id`; the earlier attempt's 126 rows are unchanged, so the
table holds 252 rows for the batch after two attempts.

### 7.14 Verification SQL

Read-only queries for the SQL Editor. The owner's final checks (7.15) cover the table
format, the attempts and gates, the row totals, key uniqueness and the absence of `FAIL`
and `NOT_EVALUATED`; the queries below reproduce them. The independent cross-checks at
the end were not part of the recorded evidence and are *suggested*.

```sql
-- The results table exists and is Delta.
SHOW TABLES IN workspace.audit;               -- includes data_quality_results
DESCRIBE DETAIL workspace.audit.data_quality_results;

-- Every attempt: its gate, batch, namespace and evaluated Silver run.
SELECT silver_namespace, batch_id, run_id, silver_run_id, status, evaluated, failed,
       detail, evaluated_utc
FROM workspace.audit.data_quality_results
WHERE rule_code = 'QUALITY_GATE'
ORDER BY evaluated_utc;

-- Status counts per attempt (expected 7.13: 126 rows each).
SELECT batch_id, run_id, COUNT(*) AS result_rows,
       COUNT_IF(status = 'PASS') AS pass, COUNT_IF(status = 'WARN') AS warn,
       COUNT_IF(status = 'FAIL') AS fail, COUNT_IF(status = 'NOT_EVALUATED') AS not_evaluated,
       COUNT_IF(status = 'SKIPPED') AS skipped
FROM workspace.audit.data_quality_results
GROUP BY batch_id, run_id
ORDER BY batch_id, MIN(evaluated_utc);

-- The current verdict: the latest attempt per namespace and batch, findings only.
WITH latest AS (
  SELECT silver_namespace, batch_id, MAX_BY(run_id, evaluated_utc) AS run_id
  FROM workspace.audit.data_quality_results
  GROUP BY silver_namespace, batch_id
)
SELECT r.silver_namespace, r.batch_id, r.dataset, r.rule_code, r.severity, r.status,
       r.evaluated, r.failed, r.measured_value, r.threshold, r.sample_keys
FROM workspace.audit.data_quality_results AS r
JOIN latest AS l USING (silver_namespace, batch_id, run_id)
WHERE r.status NOT IN ('PASS', 'SKIPPED')
ORDER BY r.silver_namespace, r.dataset, r.rule_code;

-- Totals across attempts (expected after two attempts per batch: 4 attempts, 504 rows,
-- 4 passed gates, 0 FAIL, 0 NOT_EVALUATED).
SELECT COUNT(DISTINCT run_id) AS attempts, COUNT(*) AS result_rows,
       COUNT_IF(rule_code = 'QUALITY_GATE' AND status = 'PASS') AS passed_gates,
       COUNT_IF(status = 'FAIL') AS fail, COUNT_IF(status = 'NOT_EVALUATED') AS not_evaluated
FROM workspace.audit.data_quality_results;

SELECT batch_id, silver_namespace, COUNT(DISTINCT run_id) AS attempts, COUNT(*) AS result_rows
FROM workspace.audit.data_quality_results
GROUP BY batch_id, silver_namespace ORDER BY batch_id;

-- Replays reproduce the first attempt: outcomes that differ between attempts of a
-- batch (expect no rows).
SELECT batch_id, dataset, rule_code,
       COUNT(DISTINCT CONCAT_WS('|', status, CAST(evaluated AS STRING), CAST(failed AS STRING),
                                ARRAY_JOIN(sample_keys, ','))) AS distinct_outcomes
FROM workspace.audit.data_quality_results
GROUP BY batch_id, dataset, rule_code
HAVING COUNT(DISTINCT CONCAT_WS('|', status, CAST(evaluated AS STRING), CAST(failed AS STRING),
                                ARRAY_JOIN(sample_keys, ','))) > 1;

-- One row per attempt, dataset and rule (expect no rows).
SELECT run_id, dataset, rule_code, COUNT(*) AS n
FROM workspace.audit.data_quality_results
GROUP BY run_id, dataset, rule_code
HAVING COUNT(*) > 1;

-- Threshold rows of the latest attempts.
SELECT batch_id, dataset, rule_code, status, evaluated, failed, measured_value,
       threshold, comparison
FROM workspace.audit.data_quality_results
WHERE rule_code IN ('REJECTION_THRESHOLD', 'OWNER_COMPLETENESS') AND status <> 'SKIPPED'
ORDER BY evaluated_utc DESC, batch_id, dataset;
```

Independent cross-checks (*suggested*; computed from T7 tables, not from T8 results):

```sql
-- Accounting of the evaluated Silver run: balanced, and the 5 % decision in integers.
SELECT dataset, received, accepted, duplicate, superseded, rejected,
       received = accepted + duplicate + superseded + rejected AS balanced,
       rejected * 100 <= received * 5 AS within_rejection_limit
FROM workspace.audit.silver_runs
WHERE run_id = '0fc074fed978471e8ab0cf954fbae4a2' AND dataset <> 'ALL'
ORDER BY dataset;

-- Owner completeness: 999 of 1000 (small), 3 of 4 (demo).
SELECT 'small' AS scenario, COUNT(*) AS documents,
       COUNT_IF(owner_flag NOT IN ('MISSING_OWNER', 'INVALID_OWNER')) AS complete
FROM workspace.silver_small.documents
UNION ALL
SELECT 'demo', COUNT(*), COUNT_IF(owner_flag NOT IN ('MISSING_OWNER', 'INVALID_OWNER'))
FROM workspace.silver.documents;

-- Version gaps recomputed: VER0000005 only.
SELECT v.version_id, v.document_id, v.version_number
FROM workspace.silver_small.document_versions AS v
LEFT ANTI JOIN workspace.silver_small.document_versions AS p
  ON p.document_id = v.document_id AND p.version_number = v.version_number - 1
WHERE v.version_number > 1;

-- Quarantined rows of the batch by reason: REC000007 with INVALID_DATE.
SELECT dataset, business_key, reason_codes
FROM workspace.silver_small.quarantine_records
WHERE batch_id = 'small-faulty-live-001';

-- 03_quality wrote nothing to Silver or Bronze: no new commits after the T7 runs.
DESCRIBE HISTORY workspace.silver_small.documents;
DESCRIBE HISTORY workspace.bronze.documents;
```

### 7.15 Observed results

**Owner-verified.** The repository owner ran these on Databricks and reported the
results below. This document only records them.

| Item | Value |
|---|---|
| Workspace | Databricks Free Edition |
| Compute | Serverless notebook compute; SQL checks in a Serverless Starter SQL Warehouse |
| Catalog | `workspace` |
| Notebook | `03_quality`, with `quality_support.py` and `quality_spark.py` imported by hand next to the T6 and T7 sources |
| Audit table | `workspace.audit.data_quality_results`, Delta format confirmed |
| `reporting_date` | `2026-12-30` |

#### Failed first attempt and its resolution

The first demo attempt passed preflight and the engine self-check and evaluated the
batch as expected (37 blocking rules, none failed; three warnings; `QUALITY_GATE`
PASS). The write cell, "Record the results (insert only)", then raised
`KeyError: 'double'`, and the gate cell did not run.

- **Cause:** `write_results` used the `ensure_table` inherited from the T7 Silver store,
  whose schema builder uses the Silver type map, which has no `double`;
  `data_quality_results` has two DOUBLE columns (`measured_value`, `threshold`).
- **Effect:** the error was raised while the empty schema was built, before any table
  or row was created, so nothing was written and no cleanup was needed.
- **Fix:** `SparkQualityStore` creates its table with the T8 type map, and
  `measured_value` is always a Python `float`. T6 and T7 code is unchanged. Local
  regression tests: `tests/unit/test_quality_spark_write.py`.
- **Resolution:** the corrected `quality_spark.py` and `quality_support.py` were
  re-imported. The following live attempts confirmed audit-table creation, numeric
  (DOUBLE) measurements, the insert-only `MERGE`, the stored-row check and replay
  history.

#### Successful attempts

| Batch → namespace | Silver run evaluated | Quality run | Attempt |
|---|---|---|---|
| `demo-live-001` → `workspace.silver` | `22df31f33ddc437a84a7974bac5c6b3d` | `c5da749debb54855a04538ee83e4eea8` | First |
| `demo-live-001` → `workspace.silver` | `22df31f33ddc437a84a7974bac5c6b3d` | `c06b11302ce04c47b6ae059038ba6a6e` | Replay |
| `small-faulty-live-001` → `workspace.silver_small` | `0fc074fed978471e8ab0cf954fbae4a2` | `6c2f727888d749678c0ef53fc3682e8a` | First |
| `small-faulty-live-001` → `workspace.silver_small` | `0fc074fed978471e8ab0cf954fbae4a2` | `994cd87615b14cefbc19cf3958ce505c` | Replay |

Each attempt, identical for the first run and the replay of a batch:

| Batch | Result rows | PASS | WARN | SKIPPED | FAIL | NOT_EVALUATED | Blocking checks evaluated | Blocking failures | Gate |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `demo-live-001` | 126 | 63 | 3 | 60 | 0 | 0 | 37 | 0 | PASS |
| `small-faulty-live-001` | 126 | 120 | 5 | 1 | 0 | 0 | 72 | 0 | PASS |

Demo warnings (`documents`):

| Rule | Finding |
|---|---|
| `OWNER_INACTIVE` | DOC001 |
| `OWNER_MISSING` | DOC003 |
| `OWNER_COMPLETENESS` | 0.75 against 0.98 (flagged for review) |

Full warnings:

| Dataset | Rule | Finding |
|---|---|---|
| documents | `OWNER_INACTIVE` | DOC000005 |
| documents | `OWNER_MISSING` | DOC000006 |
| document_versions | `VERSION_GAPS` | VER0000005 |
| records | `REJECTED_INVALID_DATES` | REC000007 |
| document_activities | `DUPLICATES_COLLAPSED` | one activity |

Full thresholds: owner completeness 0.999 against 0.98, `PASS`; records rejection rate
0.001 against 0.05, `PASS`; the other required datasets had zero rejected rows.

Audit rows: 252 for the demo batch and 252 for the full batch (two attempts of 126).

#### Final SQL verification

- `workspace.audit.data_quality_results` is a Delta table.
- Four successful quality attempts, four passed quality gates, 504 result rows in total.
- Zero duplicate `(run_id, dataset, rule_code)` combinations.
- Zero `FAIL` and zero `NOT_EVALUATED` results.
- The original attempts are preserved; each replay has a new `run_id` and identical
  outcomes.

Replays grew the audit history (126 new rows each) while the Silver business tables
stayed unchanged: `03_quality` only reads Silver, and its own table records one set of
results per attempt (7.7).

### 7.16 Limitations and unverified scenarios

| Scenario | Status |
|---|---|
| Rules, thresholds, gate, evidence selection, isolation, replay | Local automated tests (64 tests) and owner-verified on Databricks for the two live batches |
| Spark measurements (`quality_spark.py`) | Owner-verified: the engine self-check passed and the live results matched the reference in all four attempts |
| Results write path | Owner-verified after the fix: table creation, DOUBLE values, insert-only `MERGE`, stored-row check, replay history. Also covered locally by `test_quality_spark_write.py` |
| Demo and full attempts and replays on Databricks | Owner-verified (7.15) |
| A failing gate on live data | Not observed live: both live batches pass. Blocking failures, missing evidence and the threshold boundaries are covered by local tests only |
| Rules that the live batches do not trigger (most blocking failures, `NOT_EVALUATED`, 5 % and 98 % boundaries) | Local tests and the probe self-check only |
| Scale profile | Not run |
| Incremental feeds | None exist (T11); the zero-change rule is tested locally only |
| Evaluating an older batch after a newer one | Refused by design (7.3); quality follows the current state |
| Concurrent `02_silver` and `03_quality` runs on one namespace | Not supported; no lock |
| Dependent notebooks honouring the gate | `04_reconcile` enforces it (T9, local tests only, 8.3); Gold and publication do not exist yet (T10–T12) |
| Duplicate samples | Collapsed duplicates are not stored in Silver, so `DUPLICATES_COLLAPSED` has no sample keys |
| Performance | Not measured. Serverless compute does not cache DataFrames, so each measurement re-reads its table; adequate for 9,610 rows |

### 7.17 Troubleshooting and recovery

| Symptom | Cause and fix |
|---|---|
| `ModuleNotFoundError: quality_support`, `silver_support` or `silver_spark` | Import all modules as files into the notebook's folder (7.10) |
| `parameters FAIL` | Use the 7.11 values; `schema_mapping` needs `bronze`, `silver` and `audit` |
| `schema.* FAIL` | A mapped schema is missing or not visible |
| `audit.quality_table FAIL` | A `data_quality_results` table exists with other columns. Do not alter it; use another audit schema or `table_prefix` |
| `audit.evidence FAIL` | `bronze_deliveries` or `silver_runs` exists with other columns; investigate before continuing |
| `quality.run_id FAIL` | Leave `run_id` empty |
| `bronze.batch_identity FAIL` | The `profile` widget does not match the batch |
| `Engine self-check FAILED` | Spark and the reference disagree on the probe. Nothing was written; record the message and report it as a defect |
| Gate FAIL on `SILVER_RUN_EVIDENCE` | Read its `detail`: run `02_silver` for the batch, rerun a failed or unfinished Silver run, or evaluate the batch the namespace now holds |
| Gate FAIL on `UPSTREAM_EVIDENCE` | Run or rerun `01_bronze` and `02_silver` for the batch |
| Gate FAIL on `SCHEMA_CONTRACT` or `STATE_ROW_COUNT` | A Silver table was changed outside `02_silver`. Do not edit it by hand; investigate with the 6.16 queries |
| Gate FAIL on `REJECTION_THRESHOLD` | More than 5 % of a source was rejected. Inspect `quarantine_records` for the batch; the fix is at the source or in a new batch, never by editing Silver |
| Any gate FAIL | The results are recorded; fix the cause, then run `03_quality` again (new `run_id`). The failed attempt stays in the table as evidence |
| `KeyError: 'double'` in "Record the results" | **Observed in the first live demo attempt (7.15) and resolved.** The inherited T7 `ensure_table` built the schema without a `double` type. If it appears again, the workspace still holds the `quality_spark.py` from before the fix. Re-import `quality_spark.py` (and `quality_support.py`), detach and reattach or restart the Python process so the module is reloaded, then **Run all** with `run_id` empty. Nothing was written by the failed attempt |
| `TypeError: field ...: double can not accept ...` | A result value has the wrong Python type for its column; report the message as a defect. Numeric results are never converted to strings |
| `... result rows stored ..., ... expected` | The write did not store the attempt completely. Rerun with a new `run_id`; report the message |
| The notebook stopped before the write | Nothing was recorded; rerun. Reads have no side effects |

## 8. Databricks cross-system reconciliation (T9)

**Status: implemented, tested locally, and run on Databricks by the repository owner.**
The owner ran `04_reconcile` for `demo-live-001` and `small-faulty-live-001`, a first
attempt and a replay of each, on Databricks Free Edition serverless notebook compute,
with SQL checks in a Serverless SQL Warehouse. Preflight and the Spark engine self-check
passed, all four attempts `COMPLETED`, and every outcome matched the locally derived
expected results (8.13) exactly (8.15). It was merged through PR #14.

Not observed on Databricks: a blocked attempt, incremental reconciliation, concurrent
runs, the scale profile, Gold and end-to-end publication (8.16).

| Label | Meaning |
|---|---|
| **Local automated tests** | `pytest` on WSL: `tests/unit/test_reconcile_support.py` (reference engine, gates, fixtures) and `tests/unit/test_reconcile_spark_write.py` (write path with the T8 pyspark stand-in); no Spark or Delta |
| **Expected** | Derived locally from the reference engines and the live batches' extracted files, before the live runs |
| **Owner-verified** | Run by the repository owner on Databricks; recorded in 8.15 |
| **Suggested** | A query or step whose result has not been recorded |

### 8.1 Purpose and boundaries

`notebooks/04_reconcile.py` compares the systems for one batch and reports where they
disagree, for human review (architecture sections 5, 16 and 20). T9 acceptance (section
24): **missing and conflicting records match expected keys.**

System ownership (section 5): DMS owns lifecycle status, RMS owns archival and retention,
EMS owns employment status, WMS owns approval events. When two systems disagree, both
values are kept in the finding. Nothing is corrected: no source system, Bronze table,
Silver business table, quarantine row or T8 result is changed.

It reads, and never writes:

- `<audit>.bronze_deliveries` (T6), `<audit>.silver_runs` (T7) and
  `<audit>.data_quality_results` (T8);
- the compared Silver tables and `quarantine_records` of the namespace (T7).

It writes only `<silver>.reconciliation_results` and `<audit>.reconciliation_runs`.

Out of scope, by task:

| Not in T9 | Task |
|---|---|
| `gold.reconciliation_summary` (distinct documents per issue type) and other reports | T10 |
| Publication record; Gold refusing to run without a completed reconciliation | T10–T12 |
| Watermarks, incremental feeds, hard deletes and tombstones | T11 |
| Scheduling, locks between notebooks | T11–T12 |

### 8.2 Files and the two engines

| File | Import as | Role |
|---|---|---|
| `notebooks/04_reconcile.py` | Databricks notebook | Widgets, preflight, engine self-check, upstream checks, reconciliation, write |
| `notebooks/reconcile_support.py` | Python workspace file | Rule catalogue, quality-gate and alignment decisions, evaluation, preflight, a pure-Python reference engine and the synthetic probe. No Spark; covered by local pytest |
| `notebooks/reconcile_spark.py` | Python workspace file | The same facts with DataFrame joins, aggregations and one window; evidence reads and the two insert-only `MERGE` writes. Databricks only |
| `bronze_support.py`, `silver_support.py`, `silver_spark.py`, `quality_support.py`, `quality_spark.py` | Python workspace files (already imported for T6–T8) | Contracts, Silver layout, Silver-run selection, the T8 store and type map; reused, not changed |

Both engines produce the same facts: rows from other batches per compared dataset,
repeated `document_id` values on each side, the rows evaluated per rule, two notes
(optional registrations absent, compatible EXPIRED/ARCHIVED pairs) and the sorted
findings. The Spark engine uses joins, aggregates and one window; no UDF, `toPandas` or
row loop, and only aggregates and the findings are collected. Before any write,
`04_reconcile` runs both on a synthetic probe state in which every finding rule fires,
and stops if they differ.

### 8.3 Upstream evidence and the quality gate

T9 runs only on a Silver state that T8 has verified. Two blocking preconditions decide
that from the audit tables, before any Silver row is read:

- **`SILVER_RUN_EVIDENCE`:** the namespace's latest Silver run (by its `STARTED` event)
  must be a `COMPLETED` run of the requested batch. This is the same selection as T8
  (7.3); a `FAILED` or unfinished run, or a namespace that now holds another batch,
  blocks.
- **`QUALITY_GATE_EVIDENCE`:** among the `data_quality_results` rows of the same
  `silver_namespace`, the **latest quality attempt** (by its latest `evaluated_utc`, then
  `run_id`) must:
  - have evaluated exactly that Silver run (`silver_run_id`);
  - be for the same `batch_id`, `profile`, `variant`, `mode` and `reporting_date` as this
    run (the variant comes from the Bronze delivery log);
  - have exactly one `QUALITY_GATE` row, with `status = PASS`, and no blocking `FAIL` or
    `NOT_EVALUATED` row;
  - have rows that agree on their Silver run and identity.

  Only the latest attempt counts. If it failed, an older passing attempt is **not** used
  instead. If it evaluated an older Silver run (for example `02_silver` was replayed and
  `03_quality` was not run again), the stale evidence cannot authorize the newer state.
  A missing table or no attempt for the namespace blocks too. `WARN` rows never block;
  their count is shown in the detail.

### 8.4 Snapshot alignment

Section 20: "Compare only aligned snapshots. Report delayed feeds before judging
conflicts." `SNAPSHOT_ALIGNMENT` (blocking) checks every compared dataset:

| Check | Catches |
|---|---|
| One completed Bronze delivery with one fingerprint | Missing or unfinished delivery |
| All compared deliveries share one `extraction_run_id` and `as_of_utc` | A delayed feed from another extraction |
| The Silver run has exactly one `COMPLETED` event for the dataset, with counts | Incomplete Silver processing |
| That event's `received` is not 0 | An empty full snapshot: absences cannot be judged |
| `received` equals the delivery's manifest count | A partial feed |
| The Silver table exists with the expected columns; `quarantine_records` too | Missing tables; quarantined counterparts could not be told from absent rows |
| Every current Silver row has `batch_id` = this batch | Rows left from another delivery: the state is not one snapshot |

The last check reads the Silver tables, so it runs only after the first two
preconditions and the other alignment checks pass. Every current delivery is a full
snapshot (T5), so in a namespace that holds one batch every row carries that batch's ID.

`ONE_CURRENT_RECORD` (blocking; section 20: "after confirming one current record per
side"): `document_id` is unique in `documents` and in `records`. Silver already enforces
both; T9 checks again because a repeated key would multiply a comparison.

If any precondition fails, the attempt is **`BLOCKED`**: every finding rule is recorded
as `NOT_EVALUATED`, no finding is written, and the notebook raises
`ReconciliationBlocked` after recording the reasons.

### 8.5 Reconciliation rules

All findings have severity `WARNING`: they are issues for human review and never block.
Datasets outside the mode make a rule `SKIPPED` (section 16: "Demo runs only relevant
checks").

| Rule | Compares | Outcome |
|---|---|---|
| `ARCHIVE_CONFLICT` | documents ⟷ records (full outer join on `document_id`) | DMS `ACTIVE` with RMS `ARCHIVED`, or DMS `ARCHIVED` with RMS `ACTIVE`. DMS `EXPIRED` with RMS `ARCHIVED` is compatible and counted in the detail |
| `MISSING_RMS` | documents ⟷ records | An `ACTIVE`, `ARCHIVED` or `EXPIRED` document with no current record and no quarantined record. `DRAFT` and `PENDING` without a record: registration optional, no finding (counted in the detail) |
| `QUARANTINED_RMS` | documents ⟷ records and the batch's quarantine | As `MISSING_RMS`, but the batch delivered a record for the document that Silver quarantined |
| `MISSING_DMS` | records ⟷ documents | A current record whose `document_id` is not a current document, with no quarantined document |
| `QUARANTINED_DMS` | records ⟷ documents and the batch's quarantine | As `MISSING_DMS`, but the document was delivered and quarantined |
| `VERSION_MISMATCH` | documents ⟷ document_versions | `current_version` differs from the highest valid (Silver) `version_number` of the document, or the document has no valid version. A gap below the highest version is not a mismatch |
| `INVALID_SEQUENCE` | document_activities | A decision (`APPROVED` or `REJECTED`) with no earlier `SUBMITTED` in the same document and workflow, after an earlier decision in that workflow, or with no workflow |

Decisions:

- **Lifecycle pairs not listed in section 20** (for example `DRAFT` with RMS `ARCHIVED`,
  or an unknown `archive_status`) are not judged: the architecture defines no outcome
  for them.
- **Quarantined counterparts** (section 20: "If a counterpart was quarantined, report
  that separately from an absent source row"): the counterpart's `document_id` is read
  from the quarantined row's `original_payload` (`$.document_id`, trimmed as Silver
  trims), for rows of **this batch** only. The finding references the quarantine row by
  `counterpart_dataset`, `counterpart_keys` (its business key, or `row N` when the ID
  was missing) and `counterpart_reasons`; the quarantine row itself is not changed. A
  quarantined registration of a `DRAFT` or `PENDING` document is no finding, as the
  registration is optional.
- **Version history:** only Silver versions count, so a quarantined version is not
  "valid history". Version gaps are T7/T8 findings (`VERSION_GAP`, `VERSION_GAPS`).
- **Decisions not named by the architecture** (kept as implemented and owner-verified
  on the live batches): the codes `QUARANTINED_RMS` and `QUARANTINED_DMS` (section 20
  asks for a separate report but names no code); a `REJECTED` decision without a
  submission is also `INVALID_SEQUENCE` (section 20 names approval, section 5 asks to
  "flag missing submissions and conflicting sequences"); lifecycle pairs without a
  section 20 outcome are not judged.
- **Missing versus quarantined:** a `MISSING_*` finding means the counterpart was not
  delivered at all in a complete, aligned snapshot: a gap in the other system. A
  `QUARANTINED_*` finding means the counterpart was delivered but rejected by Silver:
  a data error to fix at the source, which is already visible in the quarantine and in
  T8 (`REJECTED_*`). Reporting it as missing would send the reviewer to the wrong system.
  DOC000007 is the live example: REC000007 was delivered with `retention_end_date`
  2027-02-30.
- **Workflow order:** events are ordered by `activity_timestamp`, then `activity_id`, so
  equal timestamps order deterministically. Pairing is within one document **and** one
  workflow: a resubmission uses a new workflow ID (section 3), and a submission in
  another workflow or document never pairs with a decision. `CREATED` and `VIEWED`
  events are ignored. A workflow left open (submitted, no decision) is a pending
  attempt, not an invalid sequence.

### 8.6 Multiple issues per document

Section 20 allows several distinct issues per document. A finding is one row per attempt,
document and rule (`run_id`, `document_id`, `rule_code`): a document can have, for
example, `ARCHIVE_CONFLICT`, `VERSION_MISMATCH` and `INVALID_SEQUENCE` rows in one
attempt. Several invalid decisions of one document are one `INVALID_SEQUENCE` row with
all their `workflow_ids` and `activity_ids`. The same key never appears twice in one
attempt; the evaluation raises before writing if it would.

### 8.7 Output tables and replay behaviour

**`<silver>.reconciliation_results`** (in the Silver schema of the namespace, so demo and
small findings never meet), one row per attempt, document and rule:

| Column | Type | Meaning |
|---|---|---|
| `run_id` | string | This reconciliation attempt |
| `silver_run_id`, `quality_run_id` | string | The Silver run compared and the quality attempt that authorized it |
| `batch_id`, `profile`, `variant`, `mode`, `silver_namespace` | string | Scenario |
| `reporting_date` | date | Widget value |
| `document_id`, `rule_code` | string | The issue |
| `record_id` | string | RMS record involved (ARCHIVE_CONFLICT, MISSING_DMS, QUARANTINED_DMS) |
| `dms_document_status`, `rms_archive_status` | string | Source values of both sides |
| `dms_current_version`, `max_version_number` | int | DMS current version and highest valid version (NULL: none) |
| `workflow_ids`, `activity_ids` | array<string> | Invalid workflows and decision events |
| `counterpart_dataset`, `counterpart_keys`, `counterpart_reasons` | string, array<string>, array<string> | The quarantined counterpart |
| `category`, `severity` | string | `DMS_RMS`, `VERSIONS` or `WORKFLOW`; `WARNING` |
| `detail` | string | Readable explanation with both values |
| `detected_utc` | timestamp | Detection time of the attempt |

Arrays are empty, never NULL, when they do not apply.

**`<audit>.reconciliation_runs`**, the attempt's run log (the same identity columns, then
`rule_code`, `category`, `severity`, `status`, `evaluated`, `issues`, `detail`,
`event_utc`):

- `rule_code = 'ALL'`, `status = 'STARTED'`: written before the findings.
- One row per rule: the four preconditions and seven finding rules, with `PASS`, `WARN`
  (findings exist), `FAIL`, `NOT_EVALUATED` or `SKIPPED`, the rows evaluated and the
  issues found.
- `rule_code = 'ALL'`, `status = 'COMPLETED'`, `'BLOCKED'` or `'FAILED'`.

Both tables are written with an insert-only `MERGE` (keys `run_id, document_id,
rule_code` and `run_id, rule_code, status`). Missing tables are created with the default
writer mode and the T8 type map, which covers every column type (see the T8 `KeyError:
'double'`, 7.15). Shared tables are never overwritten.

**How attempts are represented:**

| Situation | Run log | Findings |
|---|---|---|
| Completed attempt with findings | `STARTED`, 11 rule rows, `COMPLETED` | One row per document and rule |
| Completed attempt with zero findings | `STARTED`, 11 rule rows (no `WARN`), `COMPLETED` with "0 finding(s)" | None |
| Blocked attempt | `STARTED`, 11 rule rows with the reasons, `BLOCKED` | None |
| Attempt that never finished | `STARTED` only | Possibly some rows; ignore them |
| Failed write | `STARTED`, `FAILED` with a sanitized error | Possibly some rows; ignore them |
| Identical replay | A new `run_id` with the same outcomes | The same findings under the new `run_id` |

Why the history grows while the findings stay the same: a finding is evidence of one
attempt, keyed by its `run_id`, not a business row keyed by document. A replay compares
the same unchanged Silver state, so it finds the same issues and records them under its
own `run_id` (owner-verified: 4 findings and 13 run-log rows per full attempt, 8 stored
findings after the replay). Silver, the quarantine and the T8 results are only read, so
they are unchanged.

Readers use only attempts with a `COMPLETED` event and take the latest per namespace.
Earlier attempts stay as history and are never updated, so the findings table grows by
one set of rows per attempt, while Silver business tables are unchanged by
reconciliation. Rerunning a cell with the same `run_id` inserts nothing new, and a
reused `run_id` is refused by preflight.

### 8.8 Dependent processing

`04_reconcile` raises on a blocked attempt, so a job stops and a person running the next
notebook sees the failure. `05_gold` (T10, section 9) and the future `06_publish` (T12)
must use the latest `COMPLETED` reconciliation attempt of their namespace and refuse to
run without one. Findings never raise.

### 8.9 Required resources and permissions

No new schema. In addition to sections 5.2, 6.11 and 7.9:

| Object | Privileges |
|---|---|
| `workspace.silver`, `workspace.silver_small` | `USE SCHEMA`, `SELECT`, `CREATE TABLE`, `MODIFY` (creates and writes `reconciliation_results`) |
| `workspace.audit` | `USE SCHEMA`, `SELECT`, `CREATE TABLE`, `MODIFY` (creates and writes `reconciliation_runs`) |

### 8.10 Import the notebook and modules

Add three files to the workspace folder that already holds the T6–T8 sources (manual
workspace import; **owner-verified**):

| File | Import as |
|---|---|
| `04_reconcile.py` | Databricks notebook |
| `reconcile_support.py` | Python workspace **file** |
| `reconcile_spark.py` | Python workspace **file** |

`bronze_support.py`, `silver_support.py`, `silver_spark.py`, `quality_support.py` and
`quality_spark.py` must be in the same folder: the reconciliation modules import them.
Re-import after any repository change, then detach and reattach (or restart Python) so
modules are reloaded. Attach serverless compute.

### 8.11 Widget values

The same widgets and values as `02_silver` and `03_quality` (6.13, 7.11):

```text
# demo-live-001 -> reconciles workspace.silver
catalog         workspace
schema_mapping  {"bronze":"bronze","silver":"silver","audit":"audit"}
profile         demo
batch_id        demo-live-001
reporting_date  2026-12-30
table_prefix    (empty)
run_id          (empty: a new ID is generated per attempt)

# small-faulty-live-001 -> reconciles workspace.silver_small
catalog         workspace
schema_mapping  {"bronze":"bronze","silver":"silver_small","audit":"audit"}
profile         small
batch_id        small-faulty-live-001
reporting_date  2026-12-30
table_prefix    (empty)
run_id          (empty)
```

### 8.12 Run order

1. Import the files (8.10). No `02_silver` or `03_quality` rerun is needed: the runs
   recorded in 6.17 and 7.15 are the latest of both namespaces. If `02_silver` is
   replayed, run `03_quality` again before `04_reconcile`, or it blocks (stale evidence).
2. **Demo, first attempt:** open `04_reconcile`, run the first cells to create the
   widgets, enter the demo values, then **Run all**. Check: preflight without FAIL, the
   engine self-check passes, the printed outcomes match 8.13, `COMPLETED`.
3. **Demo, replay:** **Run all** again with the same values (`run_id` empty).
4. **Full, first attempt and replay:** the same with the small values.
5. Run the 8.14 queries and record everything in 8.15 (**owner-verified**, as described).

### 8.13 Expected results

Derived locally, before the live runs: the live batches' extracted files went through the
T6 reader, the T7 Silver reference, the T8 evaluation and the T9 reference engine. The
owner-verified results in 8.15 match every figure below.

Upstream evidence the attempts should use (the latest verified runs, 6.17 and 7.15):

| Batch | Silver run | Quality attempt |
|---|---|---|
| `demo-live-001` | `22df31f33ddc437a84a7974bac5c6b3d` | `c06b11302ce04c47b6ae059038ba6a6e` |
| `small-faulty-live-001` | `0fc074fed978471e8ab0cf954fbae4a2` | `994cd87615b14cefbc19cf3958ce505c` |

These are execution evidence, not configuration: the notebook selects them from the
audit tables.

**Demo (`workspace.silver`), each attempt:** `COMPLETED`, 0 findings.

| Rule | Status | Evaluated | Issues |
|---|---|---:|---:|
| `SILVER_RUN_EVIDENCE` | PASS | 1 | 0 |
| `QUALITY_GATE_EVIDENCE` | PASS ("3 warning(s) do not block") | 1 | 0 |
| `SNAPSHOT_ALIGNMENT`, `ONE_CURRENT_RECORD` and all 7 finding rules | SKIPPED (not part of demo mode) | NULL | NULL |

No RMS, version or WMS data is part of the demo, so no `MISSING_RMS` or other finding
is produced from the absent datasets.

**Full (`workspace.silver_small`), each attempt:** `COMPLETED`, 4 findings for 4
documents.

| Rule | Status | Evaluated | Issues | Notes |
|---|---|---:|---:|---|
| `SILVER_RUN_EVIDENCE` | PASS | 1 | 0 | |
| `QUALITY_GATE_EVIDENCE` | PASS | 1 | 0 | "5 warning(s) do not block" |
| `SNAPSHOT_ALIGNMENT` | PASS | 4 | 0 | documents, document_versions, records, document_activities |
| `ONE_CURRENT_RECORD` | PASS | 1999 | 0 | 1000 documents + 999 records |
| `ARCHIVE_CONFLICT` | WARN | 998 | 1 | DOC000014; 105 compatible EXPIRED/ARCHIVED |
| `MISSING_RMS` | WARN | 848 | 1 | DOC000010; 0 DRAFT or PENDING without registration |
| `QUARANTINED_RMS` | WARN | 848 | 1 | DOC000007 |
| `MISSING_DMS` | WARN | 999 | 1 | DOC001001 |
| `QUARANTINED_DMS` | PASS | 999 | 0 | |
| `VERSION_MISMATCH` | PASS | 1000 | 0 | DOC000002 has versions 1, 3, 4 and current version 4: a gap, not a mismatch |
| `INVALID_SEQUENCE` | PASS | 983 | 0 | 848 approvals and 135 rejections, each after its submission |

Findings:

| `rule_code` | `document_id` | Source values |
|---|---|---|
| `ARCHIVE_CONFLICT` | DOC000014 | `record_id` REC000014, DMS `ACTIVE`, RMS `ARCHIVED` |
| `MISSING_DMS` | DOC001001 | `record_id` REC001001, RMS `ACTIVE` |
| `MISSING_RMS` | DOC000010 | DMS `ACTIVE` |
| `QUARANTINED_RMS` | DOC000007 | DMS `ACTIVE`; counterpart `records`, key REC000007, reason `INVALID_DATE` (`retention_end_date` 2027-02-30) |

The other T7/T8 findings are not T9 issues: DOC000005 (inactive owner) and DOC000006
(missing owner) are ownership flags, VER0000005 is the version gap, and ACT0000001 was
collapsed as an exact duplicate in Silver, so it cannot create an invalid sequence.

**Per attempt:** 13 run log rows (`STARTED`, 11 rule rows, the final event). **After a
first attempt and a replay of both batches:** 52 run log rows for four attempts,
`workspace.silver.reconciliation_results` with 0 rows, and
`workspace.silver_small.reconciliation_results` with 8 rows (the same 4 findings under
two `run_id`s). The Silver business tables and the quarantine are unchanged.

### 8.14 Verification SQL

Read-only queries for the SQL Editor. The owner's final checks (8.15) covered the table
format, attempts and their final status, incomplete attempts, run-log and finding totals,
key uniqueness, replay consistency and the quality and Silver run linkage; the queries
below reproduce them. Replace `silver_small` with `silver` for the demo namespace where a
Silver table is named.

```sql
-- Totals (expected after two attempts per batch: 4 COMPLETED, 0 BLOCKED, 0 FAILED,
-- 52 run-log rows).
SELECT COUNT_IF(rule_code = 'ALL' AND status = 'COMPLETED') AS completed,
       COUNT_IF(rule_code = 'ALL' AND status = 'BLOCKED') AS blocked,
       COUNT_IF(rule_code = 'ALL' AND status = 'FAILED') AS failed,
       COUNT(*) AS run_log_rows
FROM workspace.audit.reconciliation_runs;

-- Stored findings per namespace (expected: demo 0, full 8 across two run IDs).
SELECT 'workspace.silver' AS namespace, COUNT(*) AS findings, COUNT(DISTINCT run_id) AS runs
FROM workspace.silver.reconciliation_results
UNION ALL
SELECT 'workspace.silver_small', COUNT(*), COUNT(DISTINCT run_id)
FROM workspace.silver_small.reconciliation_results;
```

```sql
-- Both tables exist and are Delta.
DESCRIBE DETAIL workspace.silver_small.reconciliation_results;
DESCRIBE DETAIL workspace.audit.reconciliation_runs;

-- Attempts: one row per attempt event (expect STARTED then COMPLETED per attempt).
SELECT silver_namespace, batch_id, run_id, silver_run_id, quality_run_id, status,
       detail, event_utc
FROM workspace.audit.reconciliation_runs
WHERE rule_code = 'ALL'
ORDER BY event_utc, run_id, status;

-- Attempts that never reached a final event (expect no rows).
SELECT run_id, batch_id
FROM workspace.audit.reconciliation_runs
WHERE rule_code = 'ALL'
GROUP BY run_id, batch_id
HAVING COUNT_IF(status IN ('COMPLETED', 'BLOCKED', 'FAILED')) = 0;

-- Rule outcomes of the latest COMPLETED attempt per namespace (expected: 8.13).
WITH latest AS (
  SELECT silver_namespace, MAX_BY(run_id, event_utc) AS run_id
  FROM workspace.audit.reconciliation_runs
  WHERE rule_code = 'ALL' AND status = 'COMPLETED'
  GROUP BY silver_namespace
)
SELECT r.silver_namespace, r.rule_code, r.severity, r.status, r.evaluated, r.issues,
       r.detail
FROM workspace.audit.reconciliation_runs AS r
JOIN latest USING (silver_namespace, run_id)
WHERE r.rule_code <> 'ALL'
ORDER BY r.silver_namespace, r.rule_code;

-- Findings of the latest COMPLETED full attempt (expect the four rows of 8.13).
WITH latest AS (
  SELECT MAX_BY(run_id, event_utc) AS run_id
  FROM workspace.audit.reconciliation_runs
  WHERE rule_code = 'ALL' AND status = 'COMPLETED'
    AND silver_namespace = 'workspace.silver_small.'
)
SELECT f.rule_code, f.document_id, f.record_id, f.dms_document_status,
       f.rms_archive_status, f.dms_current_version, f.max_version_number,
       f.workflow_ids, f.activity_ids, f.counterpart_dataset, f.counterpart_keys,
       f.counterpart_reasons, f.detail
FROM workspace.silver_small.reconciliation_results AS f
JOIN latest USING (run_id)
ORDER BY f.rule_code, f.document_id;

-- Distinct documents per rule and attempt (expect 1 per WARN rule, per attempt).
SELECT run_id, rule_code, COUNT(DISTINCT document_id) AS documents
FROM workspace.silver_small.reconciliation_results
GROUP BY run_id, rule_code
ORDER BY run_id, rule_code;

-- One row per attempt, document and rule (expect no rows).
SELECT run_id, document_id, rule_code, COUNT(*) AS n
FROM workspace.silver_small.reconciliation_results
GROUP BY run_id, document_id, rule_code
HAVING COUNT(*) > 1;

-- Replays reproduce the findings (expect every finding in every COMPLETED attempt).
WITH done AS (
  SELECT run_id FROM workspace.audit.reconciliation_runs
  WHERE rule_code = 'ALL' AND status = 'COMPLETED'
    AND silver_namespace = 'workspace.silver_small.'
)
SELECT f.rule_code, f.document_id, COUNT(DISTINCT f.run_id) AS attempts,
       (SELECT COUNT(*) FROM done) AS completed_attempts
FROM workspace.silver_small.reconciliation_results AS f
JOIN done USING (run_id)
GROUP BY f.rule_code, f.document_id
ORDER BY f.rule_code, f.document_id;

-- Each completed attempt was authorized by a passing quality attempt of the same
-- Silver run (expect gate_status PASS and same_silver_run true).
SELECT r.run_id, r.batch_id, r.quality_run_id, q.status AS gate_status,
       q.silver_run_id = r.silver_run_id AS same_silver_run
FROM workspace.audit.reconciliation_runs AS r
JOIN workspace.audit.data_quality_results AS q
  ON q.run_id = r.quality_run_id AND q.rule_code = 'QUALITY_GATE'
WHERE r.rule_code = 'ALL' AND r.status = 'COMPLETED'
ORDER BY r.event_utc;
```

Independent cross-checks (*suggested*; computed from the Silver tables rather than from
T9 results; the owner's earlier checks recorded 1000 documents, 999 records, 2499
versions, 5000 activities and one quarantined record):

```sql
-- DMS and RMS with a full outer join: absences and archive conflicts.
SELECT d.document_id, d.document_status, r.record_id, r.document_id AS rms_document_id,
       r.archive_status
FROM workspace.silver_small.documents AS d
FULL OUTER JOIN workspace.silver_small.records AS r ON d.document_id = r.document_id
WHERE (r.document_id IS NULL AND d.document_status IN ('ACTIVE', 'ARCHIVED', 'EXPIRED'))
   OR d.document_id IS NULL
   OR (d.document_status = 'ACTIVE' AND r.archive_status = 'ARCHIVED')
   OR (d.document_status = 'ARCHIVED' AND r.archive_status = 'ACTIVE')
ORDER BY COALESCE(d.document_id, r.document_id);

-- Quarantined RMS counterparts of this batch.
SELECT business_key, get_json_object(original_payload, '$.document_id') AS document_id,
       reason_codes
FROM workspace.silver_small.quarantine_records
WHERE batch_id = 'small-faulty-live-001' AND dataset IN ('records', 'documents');

-- current_version against the highest valid version (expect no rows).
SELECT d.document_id, d.current_version, MAX(v.version_number) AS highest
FROM workspace.silver_small.documents AS d
LEFT JOIN workspace.silver_small.document_versions AS v USING (document_id)
GROUP BY d.document_id, d.current_version
HAVING MAX(v.version_number) IS NULL OR MAX(v.version_number) <> d.current_version;

-- Decisions without an earlier submission in the same workflow (expect no rows).
WITH e AS (
  SELECT document_id, workflow_id, activity_id, activity_type,
         SUM(CASE WHEN activity_type = 'SUBMITTED' THEN 1 ELSE 0 END) OVER w AS submitted,
         SUM(CASE WHEN activity_type IN ('APPROVED', 'REJECTED') THEN 1 ELSE 0 END)
           OVER w AS decided
  FROM workspace.silver_small.document_activities
  WINDOW w AS (PARTITION BY document_id, workflow_id
               ORDER BY activity_timestamp, activity_id
               ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)
)
SELECT document_id, workflow_id, activity_id, activity_type
FROM e
WHERE activity_type IN ('APPROVED', 'REJECTED')
  AND (workflow_id IS NULL OR COALESCE(submitted, 0) = 0 OR COALESCE(decided, 0) > 0);

-- Every current row belongs to the batch (expect one row per dataset, the batch ID).
SELECT 'documents' AS dataset, batch_id, COUNT(*) AS n
  FROM workspace.silver_small.documents GROUP BY batch_id
UNION ALL SELECT 'records', batch_id, COUNT(*)
  FROM workspace.silver_small.records GROUP BY batch_id
UNION ALL SELECT 'document_versions', batch_id, COUNT(*)
  FROM workspace.silver_small.document_versions GROUP BY batch_id
UNION ALL SELECT 'document_activities', batch_id, COUNT(*)
  FROM workspace.silver_small.document_activities GROUP BY batch_id;
```

### 8.15 Observed results

**Owner-verified.** The repository owner ran these on Databricks and reported the results
below. This document only records them.

| Item | Value |
|---|---|
| Workspace | Databricks Free Edition |
| Compute | Serverless notebook compute; SQL checks in a Serverless SQL Warehouse |
| Catalog | `workspace` |
| Notebook | `04_reconcile`, with `reconcile_support.py` and `reconcile_spark.py` imported next to the T6–T8 sources |
| Output tables | `workspace.silver.reconciliation_results`, `workspace.silver_small.reconciliation_results`, `workspace.audit.reconciliation_runs`; Delta format confirmed |
| `reporting_date` | `2026-12-30` |

#### Attempts

| Batch → namespace | Silver run | Quality run | Reconciliation run | Attempt | Status | Findings |
|---|---|---|---|---|---|---:|
| `demo-live-001` → `workspace.silver` | `22df31f33ddc437a84a7974bac5c6b3d` | `c06b11302ce04c47b6ae059038ba6a6e` | `c0ba7e4d00714c4b94dff81d21232d30` | First | COMPLETED | 0 |
| `demo-live-001` → `workspace.silver` | `22df31f33ddc437a84a7974bac5c6b3d` | `c06b11302ce04c47b6ae059038ba6a6e` | `a53589c262d94465b9d78d864e3226f0` | Replay | COMPLETED | 0 |
| `small-faulty-live-001` → `workspace.silver_small` | `0fc074fed978471e8ab0cf954fbae4a2` | `994cd87615b14cefbc19cf3958ce505c` | `f6104076c7df4fcfb98fc8abd2730dc4` | First | COMPLETED | 4 |
| `small-faulty-live-001` → `workspace.silver_small` | `0fc074fed978471e8ab0cf954fbae4a2` | `994cd87615b14cefbc19cf3958ce505c` | `44b8f42a4e4f4b5f83141da8efd032a0` | Replay | COMPLETED | 4 |

**Demo, each attempt:** Silver and quality evidence passed; the other nine rules were
`SKIPPED` because demo mode excludes records, versions and activities; zero findings.

**Full, each attempt:** preflight and the Spark engine self-check passed.

| Rule | Status | Evaluated | Issues |
|---|---|---:|---:|
| `SILVER_RUN_EVIDENCE` | PASS | 1 | 0 |
| `QUALITY_GATE_EVIDENCE` | PASS | 1 | 0 |
| `SNAPSHOT_ALIGNMENT` | PASS | 4 | 0 |
| `ONE_CURRENT_RECORD` | PASS | 1999 | 0 |
| `ARCHIVE_CONFLICT` | WARN | 998 (105 compatible EXPIRED/ARCHIVED) | 1 |
| `MISSING_RMS` | WARN | 848 | 1 |
| `QUARANTINED_RMS` | WARN | 848 | 1 |
| `MISSING_DMS` | WARN | 999 | 1 |
| `QUARANTINED_DMS` | PASS | 999 | 0 |
| `VERSION_MISMATCH` | PASS | 1000 | 0 |
| `INVALID_SEQUENCE` | PASS | 983 | 0 |

Findings, identical in both full attempts (4 findings for 4 documents):

| `rule_code` | `document_id` | Evidence |
|---|---|---|
| `ARCHIVE_CONFLICT` | DOC000014 | REC000014; DMS `ACTIVE`, RMS `ARCHIVED` |
| `MISSING_DMS` | DOC001001 | REC001001: an RMS registration without a DMS document |
| `MISSING_RMS` | DOC000010 | The required registration is genuinely absent |
| `QUARANTINED_RMS` | DOC000007 | REC000007 was delivered but quarantined for `INVALID_DATE`; distinguished from an absent registration |

DOC000002 has a version gap, but its current version matches its highest valid version,
so it is correctly not a `VERSION_MISMATCH`.

#### Final SQL verification

- Two completed demo attempts and two completed full attempts; zero blocked and zero
  failed attempts; no incomplete attempt.
- 52 rows in `reconciliation_runs` (13 per attempt).
- Zero demo findings; eight stored full findings, each expected finding exactly twice
  under two distinct run IDs; no duplicate finding within an attempt.
- Every completed attempt was linked to a passing quality attempt of the same Silver run.
- `reconciliation_results` and `reconciliation_runs` are Delta tables.
- Earlier checks: 504 quality result rows, 1000 Silver documents, 999 records, 2499
  document versions, 5000 activities and one quarantined record.

Replays grew the reconciliation history (a new `run_id` with the same findings) while
the business findings and the Silver state stayed identical (8.7).

### 8.16 Limitations and unverified scenarios

| Scenario | Status |
|---|---|
| Rules, upstream gates, alignment, findings, replay, isolation, preflight | Local automated tests (78 tests: reference engine, fixtures through the real chain, write path with a pyspark stand-in) and owner-verified on Databricks for the two live batches |
| Spark engine (`reconcile_spark.measure`) | Owner-verified: the engine self-check passed and the live results matched the reference in all four attempts |
| Both writes on Delta | Owner-verified: table creation, insert-only `MERGE`, stored-row check, replay history |
| Demo and full attempts and replays on Databricks | Owner-verified (8.15) |
| A blocked attempt on live data (failed or stale quality evidence, misaligned snapshot, repeated keys) | Not observed live: both live batches pass. Covered by local tests only |
| Rules that the live batches do not trigger (`QUARANTINED_DMS`, `VERSION_MISMATCH`, `INVALID_SEQUENCE`, `FAILED` events) | Local tests and the probe self-check only |
| Lifecycle pairs without a section 20 outcome; unknown `archive_status` values | Not judged (8.5) |
| Incremental reconciliation, deletions and namespaces that accumulate several full batches | Not supported yet (T11): a row not re-delivered keeps its old `batch_id`, so alignment blocks |
| Concurrent runs of `02_silver`, `03_quality` and `04_reconcile` on one namespace | Not supported; no lock |
| Gold and publication honouring the latest `COMPLETED` attempt | Gold does (T10, 9.5; owner-verified); publication not built (T12) |
| Severity levels | Every finding is `WARNING`; no priority between rules is defined by the architecture |
| Scale profile and performance | Not run or measured. Findings are collected to the driver, adequate for the small batch |

### 8.17 Troubleshooting and recovery

| Symptom | Cause and fix |
|---|---|
| `ModuleNotFoundError: reconcile_support` or a T6–T8 module | Import all modules as files into the notebook's folder (8.10) |
| `parameters FAIL` or `schema.* FAIL` | Use the 8.11 values; a mapped schema is missing or not visible |
| `audit.evidence FAIL` | `bronze_deliveries`, `silver_runs` or `data_quality_results` exists with other columns; investigate before continuing |
| `reconcile.table FAIL` | `reconciliation_results` or `reconciliation_runs` exists with other columns. Do not alter or drop it; use another schema or `table_prefix` |
| `reconcile.run_id FAIL` | Leave `run_id` empty |
| `bronze.batch_identity FAIL` | The `profile` widget does not match the batch |
| `Engine self-check FAILED` | Spark and the reference disagree on the probe. Nothing was written; record the message and report it as a defect |
| `BLOCKED` on `SILVER_RUN_EVIDENCE` | Run or rerun `02_silver` for the batch, or reconcile the batch the namespace now holds |
| `BLOCKED` on `QUALITY_GATE_EVIDENCE`, "stale evidence" | Silver changed after the last quality attempt: run `03_quality`, then `04_reconcile` |
| `BLOCKED` on `QUALITY_GATE_EVIDENCE`, "quality gate FAIL" | The latest quality attempt failed. Fix the cause and rerun `03_quality`; an older passing attempt is never used |
| `BLOCKED` on `QUALITY_GATE_EVIDENCE`, a `batch_id`, `profile`, `variant` or `reporting_date` mismatch | The widgets differ from the quality attempt, or the latest quality attempt was for another batch. Use the same widgets as `03_quality`, or rerun it for this batch |
| `BLOCKED` on `SNAPSHOT_ALIGNMENT` | Read its `detail`: a missing, unfinished, partial, empty or delayed delivery, or rows from another batch. Deliver a complete batch (T5 → T6 → T7 → T8); never edit Silver by hand |
| `BLOCKED` on `ONE_CURRENT_RECORD` | A Silver table has repeated `document_id` values, which 02_silver prevents; investigate with the 6.16 queries |
| Any `BLOCKED` attempt | The reasons are recorded; fix the cause, then run `04_reconcile` again (new `run_id`). The blocked attempt stays as evidence |
| `... findings stored ..., ... expected` or a `FAILED` event | The write did not complete. Rerun with `run_id` empty; readers ignore attempts without `COMPLETED` |
| `TypeError: field ...: ... can not accept ...` | A value has the wrong Python type for its column; report the message as a defect (the T8 lesson, 7.17). Not observed in the live runs |
| More findings than expected after a replay | Not an error: each attempt stores its own findings. Filter on the latest `COMPLETED` `run_id` (8.14), never count across attempts |
| A `MISSING_RMS` the source team says was sent | Check `quarantine_records` for the batch: a rejected registration is reported as `QUARANTINED_RMS` only when its payload carries the `document_id`; a row without one cannot be matched |
| The notebook stopped before the write | Nothing was recorded; rerun. Reads have no side effects |

## 9. Databricks Gold analytics (T10)

**Status: implemented, tested locally, and run on Databricks by the repository owner.**
The owner ran `05_gold` for `demo-live-001` and `small-faulty-live-001`, with a first
attempt and a replay of each. The runs used Databricks Free Edition serverless notebook
compute and Unity Catalog, with SQL checks in a Serverless SQL Warehouse.

- All four attempts `COMPLETED`.
- Every recorded table count and business result matched the locally derived expected
  results (9.13); see 9.15.
- Both replays reported 0 inserted, 0 updated and 0 deleted rows for every table.

The GitHub Actions run and the merge are pending.

Not observed on Databricks:

- a blocked or failed Gold attempt;
- a second reporting date;
- incremental processing, controlled publication and failure recovery;
- the scale profile and performance (9.16).

| Label | Meaning |
|---|---|
| **Local automated tests** | `pytest` on WSL: `tests/unit/test_gold_support.py` (reference engine, gates, fixtures through the real chain) and `tests/unit/test_gold_spark_write.py` (write path with the pyspark stand-in and a fake Gold `MERGE`); no Spark or Delta |
| **Expected** | Derived locally from the reference engines and the live batches' fixtures, before the live runs (9.13) |
| **Owner-verified** | Run by the repository owner on Databricks; recorded in 9.15 |
| **Not recorded** | A value the live evidence does not include; only its expected value is known |

### 9.1 Purpose and boundaries

`05_gold` turns the Silver state of one batch into a dimensional model and the six
architecture section 6 reports for one **reporting date**. It reads only:

- Silver (`departments`, `employees`, `documents`, `document_versions`,
  `document_activities`), with no modification;
- the T9 findings of exactly one reconciliation attempt (`reconciliation_results`);
- the run logs `audit.silver_runs`, `audit.data_quality_results`,
  `audit.reconciliation_runs` and `audit.bronze_deliveries`.

It writes only its own Gold tables and `audit.gold_runs`. It never changes a source system,
Bronze, Silver, quarantine or the T8 and T9 audit tables. Reports are for human review.
Publication, cross-table atomicity and the end-to-end orchestration are T12 and are not
implemented here.

### 9.2 Files and the two engines

| File | Role |
|---|---|
| `notebooks/05_gold.py` | Databricks notebook: widgets, preflight, engine self-check, upstream checks, build, validation, writes, run log |
| `notebooks/gold_support.py` | Pure Python: table catalogue and grains, rules, upstream selection, workflow classification, expiry buckets, a reference engine, preflight, the probe state |
| `notebooks/gold_spark.py` | The same model with native PySpark (joins to deduplicated lookups, aggregations), the read-only evidence store and the `MERGE` writes |
| `sql/gold_reports.sql` | Read-only reports (part A) and validation queries (part B) |

As in T7–T9, the notebook first compares the Spark engine with the reference on a small
synthetic probe state. The probe covers every expiry boundary, every owner flag, every
workflow status, a version gap, orphans and a duplicate activity. If the two engines
disagree, nothing is written.

### 9.3 The model: tables and grains

All tables are in the mapped Gold schema (`workspace.gold` for the demo,
`workspace.gold_small` for the small scenario). Every table carries `gold_run_id` (the
run that last changed the row). Every table except `dim_date` also carries `batch_id`.

| Table | Kind | Grain (key) | Write |
|---|---|---|---|
| `dim_department` | Dimension | `department_id` | Upsert |
| `dim_employee` | Dimension | `employee_id` | Upsert |
| `dim_document` | Dimension | `document_id` | Upsert |
| `dim_date` | Dimension | `calendar_date` | Insert only |
| `fact_document_activity` | Fact | `activity_id` | Upsert |
| `fact_document_workflow` | Fact | `document_id, workflow_id` | Upsert |
| `fact_document_snapshot` | Fact | `reporting_date, document_id` | Dated |
| `document_summary` | Summary | `reporting_date, department_id, document_status` | Dated |
| `ownership_summary` | Summary | `reporting_date, department_id, owner_flag` | Dated |
| `expiry_summary` | Summary | `reporting_date, expiry_bucket` | Dated |
| `reconciliation_summary` | Summary | `reporting_date, rule_code` | Dated |
| `workflow_summary` | Summary | `reporting_date, department_id` | Dated |
| `data_quality_summary` | Summary | `reporting_date, dataset` | Dated |

The demo (three datasets) builds 10 tables. It has no `fact_document_activity`,
`fact_document_workflow` or `workflow_summary`, because it has no activities. No data is
fabricated for the datasets the demo does not have.

**Dimensions** hold the latest Silver values (no SCD2 history). Lookups are joined:

- `department_head_name` from employees;
- `is_active` from `employment_status`;
- `owner_flag` from Silver.

A missing reference stays NULL and is counted by the `REFERENCES` warning. It is never
dropped. `dim_date` covers whole calendar years, from the earliest to the latest date in
the model, and always includes the reporting date, so every fact date joins. Its columns:

- `year`, `quarter`, `month`, `month_name`;
- `day_of_month`, ISO `day_of_week` and `day_name`;
- `iso_week`, `is_weekend`, `year_month`.

**Relationships and lineage:**

```text
Silver departments -> dim_department <- dim_employee (department_id)
Silver employees   -> dim_employee   <- dim_document (owner_id)
Silver documents   -> dim_document   -> fact_document_snapshot (one row per document and date)
Silver document_versions   -> version_count, max_version_number (aggregated per document first)
Silver document_activities -> fact_document_activity -> fact_document_workflow
T9 reconciliation_results (one attempt) -> reconciliation_issue_count, reconciliation_summary
audit.silver_runs (selected run) + data_quality_results (selected attempt) -> data_quality_summary
```

Every child table (versions, activities, workflows, findings) is aggregated to one row per
document before it is joined, so a join can never multiply documents. `KEYS_UNIQUE`
checks every grain before writing, and the stored-row check (9.7) checks it again after
writing.

### 9.4 Report definitions and methodology

All reports are for the `reporting_date` widget. No query or calculation uses
`current_date()`.

- **`fact_document_snapshot`** has one row per document.
  - `is_active` means `document_status = 'ACTIVE'`.
  - `is_active_ownership_exception` means active, with `owner_flag` `INACTIVE_OWNER` or
    `MISSING_OWNER`.
  - `days_to_expiry = expiry_date - reporting_date`, in calendar days.
  - Child measures: `version_count`, `max_version_number`, `activity_count`,
    `workflow_count`, `pending_workflow_count` and `reconciliation_issue_count`.
- **`document_summary`:** documents per department and status.
- **`ownership_summary`:** documents per department and `owner_flag`.
  - `document_count` counts every document.
  - `active_document_count` counts only active documents, so archived, expired, draft and
    pending documents are never active exceptions.
- **`expiry_summary`:** every bucket is listed, even when it is empty.

  | Bucket | `days_to_expiry` |
  |---|---|
  | `EXPIRED` | < 0 |
  | `0-7` | 0 to 7 |
  | `8-30` | 8 to 30 |
  | `31-60` | 31 to 60 |
  | `61-90` | 61 to 90 |
  | `LATER` | > 90 |
  | `NO_DATE` | no expiry date |

  Every boundary (−1, 0, 7, 8, 30, 31, 60, 61, 90, 91) is tested.
- **`reconciliation_summary`:** one row per T9 finding rule, from the single
  reconciliation attempt Gold authorized (9.5).
  - `finding_count`: rows of that attempt.
  - `affected_documents`: distinct documents.
  - RMS-only orphans (`MISSING_DMS`) are kept even though they have no snapshot row.
  - `QUARANTINED_RMS` stays distinct from `MISSING_RMS`.
  - In the demo every rule is `SKIPPED` with NULL counts. NULL means "not evaluated", not
    zero.
- **`fact_document_workflow`:** one row per document and workflow ID (one approval
  attempt).
  - Events are ordered by `(activity_timestamp, activity_id)`, so equal timestamps order
    deterministically.
  - A resubmission has its own workflow ID and is its own attempt.

  | Status | Rule | `elapsed_seconds` |
  |---|---|---|
  | `PENDING` | Submitted, no decision (repeated submissions allowed) | NULL |
  | `APPROVED` / `REJECTED` | One submission, then one decision | Decision − submission, exact to the microsecond |
  | `INVALID` | More than one decision, or a decision without an earlier submission (the events T9 reports as `INVALID_SEQUENCE`) | NULL |
  | `AMBIGUOUS` | One decision after several submissions in one workflow: which submission it answers cannot be told | NULL |

  No duration is ever negative or invented for an incomplete, invalid or ambiguous
  attempt.
- **`workflow_summary`:** attempts per status, per department.
  - `mean_approval_seconds` is the mean over `APPROVED` attempts only (total exact
    microseconds / count / 10^6).
  - It is NULL, not 0, when a department has no approval.
  - Workflows of a document unknown to Silver keep a NULL department row instead of being
    dropped.
- **`data_quality_summary`:** one row per dataset, from the accounting events of the
  selected Silver run only. History is never summed.
  - Counts: `received`, `accepted`, `duplicate`, `superseded`, `rejected`.
  - `is_balanced`: received = accepted + duplicate + superseded + rejected.
  - `rejection_rate`: rejected / received.
  - `warning_rows` stay in `accepted`: warnings never remove rows.
  - `quality_warning_rules`: the WARN rules of the selected quality attempt.

### 9.5 Upstream evidence and the preconditions

All four preconditions are **blocking**. When one fails, the attempt is recorded as
`BLOCKED`, nothing is written to Gold, and the notebook raises `GoldBlocked`.

| Rule | Passes when |
|---|---|
| `SILVER_RUN_EVIDENCE` | The namespace's latest Silver run `COMPLETED` for this batch |
| `QUALITY_GATE_EVIDENCE` | The namespace's latest quality attempt passed its gate for exactly that Silver run, batch, profile, variant, mode and reporting date. Warnings do not block |
| `RECONCILIATION_EVIDENCE` | The namespace's latest reconciliation attempt (by its latest event, then `run_id`) has a `COMPLETED` event, used that Silver run and quality attempt, matches the batch, profile, variant, mode and reporting date, has one run-log row per finding rule, and its stored findings equal its run-log issue count |
| `SILVER_STATE` | The Silver tables Gold reads exist with the T7 layout, and every current row belongs to this batch |

An older successful attempt is **never** used in place of a newer one that is `BLOCKED`,
`FAILED` or unfinished. An attempt based on an older Silver run or quality attempt is
"stale evidence" and blocks. Only the findings of the selected attempt are read, so the
8 historical findings in `workspace.silver_small.reconciliation_results` (two attempts)
count as 4, and the 504 quality rows (four attempts) are never summed.

### 9.6 Validations before writing

| Rule | Severity | Checks |
|---|---|---|
| `KEYS_UNIQUE` | Blocking | Every built table is unique at its grain |
| `SNAPSHOT_TOTALS` | Blocking | One snapshot row per document; document, ownership and expiry summaries add up to the snapshot (total and active) |
| `WORKFLOW_TOTALS` | Blocking (full mode; `SKIPPED` in the demo) | Workflow summaries add up to the workflow fact (attempts and statuses); no negative duration |
| `RECONCILIATION_TOTALS` | Blocking | Findings per rule equal the selected attempt's run log; no finding repeated |
| `ROW_ACCOUNTING` | Blocking | Every dataset balances |
| `REFERENCES` | Warning | Documents to departments and owners, employees to departments, department heads, activities to documents and actors, workflows to documents |

### 9.7 Writes, replay and reporting dates

Every write is a `MERGE` from a temporary view. Keys are compared NULL-safely (`<=>`), so
a NULL department group matches itself.

| Write | Tables | Behaviour |
|---|---|---|
| Upsert | Dimensions except `dim_date`, activity and workflow facts | New keys inserted. A stored row is updated only when a value changed; then `gold_run_id` names this run. Nothing is deleted |
| Dated | Snapshot and the six summaries | As upsert, plus `WHEN NOT MATCHED BY SOURCE AND t.reporting_date = <this date> THEN DELETE`: a group that vanished for this reporting date is removed, so no stale aggregate is left. Other reporting dates are never touched |
| Insert only | `dim_date` | A stored calendar row never changes; new years are added |
| Run log | `audit.gold_runs` | Insert-only `MERGE` on `run_id, item, status` |

Missing tables are created with the default writer mode (never overwrite) and the T8
type map, which includes `double` (the T8 `KeyError: 'double'`, 7.15). After each
`MERGE`, the notebook checks:

- the rows stored in the write's scope (this reporting date, the calendar range, or the
  whole table) equal the rows built;
- no key is repeated.

A mismatch fails the attempt. An upsert table that still holds a row Silver no longer has
therefore fails loudly instead of reporting silently.

**Identical replay:** a new `run_id`, every `MERGE` reports 0 inserted, 0 updated and 0
deleted, and stored rows keep the `gold_run_id` of the run that wrote them. The run log
grows by one attempt.

**A new reporting date** adds its own snapshot and summary rows beside the earlier dates.
Upstream evidence must match that date, so T8 and T9 must be run for it first (otherwise
`QUALITY_GATE_EVIDENCE` blocks).

**No cross-table atomicity:** each table is its own `MERGE`. If an attempt fails midway,
some tables hold the new state and others the old. The run log then has `STARTED` (and
`FAILED` when the error was caught) but no `COMPLETED`. Rerun: the `MERGE` is idempotent,
so the rerun converges. Readers and the later T12 publication must use only attempts with
a `COMPLETED` event.

### 9.8 Run log: `audit.gold_runs`

The columns are:

- `run_id`;
- the upstream runs: `silver_run_id`, `quality_run_id`, `reconciliation_run_id`;
- the scenario: `batch_id`, `profile`, `variant`, `mode`, `silver_namespace`,
  `gold_namespace`, `reporting_date`;
- the outcome: `item`, `category`, `severity`, `status`, `rows`, `inserted`, `updated`,
  `deleted`, `detail`, `event_utc`.

The rows of one attempt:

- `item = 'ALL'`, `STARTED`;
- one row per written table with `WRITTEN`, the rows built and Delta's MERGE metrics;
- one row per precondition, validation and table, with `PASS`, `WARN`, `FAIL`,
  `SKIPPED` or `NOT_EVALUATED`;
- `item = 'ALL'` with `COMPLETED`, `BLOCKED` or `FAILED`.

Preflight refuses to run when:

- the `run_id` is reused;
- the Gold namespace is already bound to another Silver namespace or profile;
- the batch was delivered under another profile.

This keeps `gold` and `gold_small` separate.

### 9.9 Schema setup (owner, once)

`05_gold` never creates schemas. Preflight fails `schema.gold` if the mapped schema is
missing. Create both, in a SQL editor or a `%sql` cell:

```sql
CREATE SCHEMA IF NOT EXISTS workspace.gold;
CREATE SCHEMA IF NOT EXISTS workspace.gold_small;
```

`IF NOT EXISTS` makes this safe to repeat. Required permissions:

- `USE CATALOG` on `workspace`;
- `USE SCHEMA` and `SELECT` on `silver`, `silver_small` and `audit`;
- `USE SCHEMA`, `CREATE TABLE` and `MODIFY` on `gold` and `gold_small`;
- `CREATE TABLE` and `MODIFY` on `audit` (for `gold_runs`).

### 9.10 Import the notebook and modules

Add three files to the workspace folder that already holds the T6–T9 sources (manual
workspace import):

| File | Import as |
|---|---|
| `05_gold.py` | Databricks notebook |
| `gold_support.py` | Python workspace **file** |
| `gold_spark.py` | Python workspace **file** |

The folder must also hold these modules, which the Gold modules import:

- `bronze_support.py`, `silver_support.py`, `silver_spark.py`;
- `quality_support.py`, `quality_spark.py`;
- `reconcile_support.py`, `reconcile_spark.py`.

Re-import after any repository change, then detach and reattach (or restart Python).
Attach serverless compute.

### 9.11 Widget values

```text
# demo-live-001 -> reads workspace.silver, writes workspace.gold
catalog         workspace
schema_mapping  {"bronze":"bronze","silver":"silver","audit":"audit","gold":"gold"}
profile         demo
batch_id        demo-live-001
reporting_date  2026-12-30
table_prefix    (empty)
run_id          (empty: a new ID is generated per attempt)

# small-faulty-live-001 -> reads workspace.silver_small, writes workspace.gold_small
catalog         workspace
schema_mapping  {"bronze":"bronze","silver":"silver_small","audit":"audit","gold":"gold_small"}
profile         small
batch_id        small-faulty-live-001
reporting_date  2026-12-30
table_prefix    (empty)
run_id          (empty)
```

`schema_mapping.gold` is required and must differ from the bronze, silver and audit
schemas.

### 9.12 Run order

1. Create the schemas (9.9) and import the files (9.10). No upstream rerun is needed if
   the latest runs are still those of 8.15. If `02_silver`, `03_quality` or
   `04_reconcile` was rerun since, run the later notebooks in order before `05_gold`.
2. **Demo, first attempt:** open `05_gold`, run the first cells to create the widgets,
   enter the demo values, then **Run all**. Check that:
   - preflight has no FAIL;
   - the engine self-check passes;
   - the printed outcomes match 9.13;
   - the attempt ends `COMPLETED`.
3. **Demo, replay:** **Run all** again with the same values (`run_id` empty). Expect
   0 inserted, updated and deleted for every table.
4. **Full, first attempt and replay:** the same with the small values.
5. Run `sql/gold_reports.sql` (parts A and B) for both namespaces and record the results
   in 9.15.

### 9.13 Expected results

Derived locally from the fixtures through the real chain: generator (T3), extractor (T5),
Bronze reader (T6), Silver reference (T7), quality gate (T8), reconciliation (T9) and the
Gold reference, before the live runs. The owner-verified results in 9.15 match every
figure recorded there. The mean approval durations below are local expectations only:
the live evidence does not record them separately.

Upstream runs Gold should select. These are execution evidence, not configuration: the
notebook selects them from the audit tables.

| Batch | Silver run | Quality attempt | Reconciliation attempt |
|---|---|---|---|
| `demo-live-001` | `22df31f33ddc437a84a7974bac5c6b3d` | `c06b11302ce04c47b6ae059038ba6a6e` | `a53589c262d94465b9d78d864e3226f0` |
| `small-faulty-live-001` | `0fc074fed978471e8ab0cf954fbae4a2` | `994cd87615b14cefbc19cf3958ce505c` | `44b8f42a4e4f4b5f83141da8efd032a0` |

**Demo (`workspace.gold`), each attempt: `COMPLETED`, 10 tables.**

- Preconditions and validations PASS; `WORKFLOW_TOTALS` SKIPPED. The quality gate detail
  reads "3 warning(s) do not block"; the reconciliation detail reads "0 finding(s)".

| Table | Rows |
|---|---|
| `dim_department`, `dim_employee`, `dim_document` | 2, 3, 4 |
| `dim_date` | 4017 (2017-01-01 to 2027-12-31) |
| `fact_document_snapshot` | 4 (3 ACTIVE, 2 active ownership exceptions) |
| `document_summary` | 3: DEP001 ACTIVE 2; DEP002 ACTIVE 1; DEP002 ARCHIVED 1 |
| `ownership_summary` | 4: DEP001 INACTIVE_OWNER 1/1; DEP001 VALID 1/1; DEP002 MISSING_OWNER 1/1; DEP002 VALID 1/0 (document/active) |
| `expiry_summary` | 7: LATER 2/2, NO_DATE 2/1, the other five 0/0 |
| `reconciliation_summary` | 7 rules, all SKIPPED with NULL counts |
| `data_quality_summary` | departments 2, employees 3, documents 4 received and accepted; documents warning_rows 2, quality_warning_rules 3; all balanced |

The two active exceptions are DOC001 (DEP001, `INACTIVE_OWNER`) and DOC003 (DEP002,
`MISSING_OWNER`). DOC004 is ARCHIVED and VALID, so it adds to DEP002's document count
but not its active count.

**Full (`workspace.gold_small`), each attempt: `COMPLETED`, 13 tables.**

- Preconditions and validations PASS, `REFERENCES` included. `KEYS_UNIQUE` evaluates
  17,424 rows. The quality gate detail reads "5 warning(s) do not block"; the
  reconciliation detail reads "4 finding(s)".

| Table | Rows |
|---|---|
| `dim_department`, `dim_employee`, `dim_document` | 10, 100, 1000 |
| `dim_date` | 9131 (2007-01-01 to 2031-12-31) |
| `fact_document_activity` | 5000 (the duplicate activity is not repeated) |
| `fact_document_workflow` | 1091: APPROVED 848, REJECTED 135, PENDING 108; 0 INVALID, 0 AMBIGUOUS |
| `fact_document_snapshot` | 1000: 641 ACTIVE, 2 active ownership exceptions; `version_count` sums to 2499 |
| `document_summary` | 50 (10 departments × 5 statuses) |
| `ownership_summary` | 12; exceptions DEP007 MISSING_OWNER 1/1 and DEP009 INACTIVE_OWNER 1/1 |
| `expiry_summary` | 7 |
| `workflow_summary` | 10 |
| `reconciliation_summary` | 7 |
| `data_quality_summary` | 6 |

Expiry buckets (document count / active count):

| Bucket | Documents | Active |
|---|---|---|
| EXPIRED | 161 | 0 |
| 0-7 | 0 | 0 |
| 8-30 | 1 | 1 |
| 31-60 | 12 | 12 |
| 61-90 | 10 | 10 |
| LATER | 481 | 481 |
| NO_DATE | 335 | 137 |

Reconciliation summary (attempt `44b8f42a4e4f4b5f83141da8efd032a0` only):

| Rule | Status | Evaluated | Findings | Documents |
|---|---|---|---|---|
| ARCHIVE_CONFLICT | WARN | 998 | 1 | 1 (DOC000014) |
| MISSING_DMS | WARN | 999 | 1 | 1 (DOC001001, no snapshot row) |
| MISSING_RMS | WARN | 848 | 1 | 1 (DOC000010) |
| QUARANTINED_RMS | WARN | 848 | 1 | 1 (DOC000007) |
| QUARANTINED_DMS | PASS | 999 | 0 | 0 |
| VERSION_MISMATCH | PASS | 1000 | 0 | 0 |
| INVALID_SEQUENCE | PASS | 983 | 0 | 0 |

In the snapshot, DOC000007, DOC000010 and DOC000014 have `reconciliation_issue_count` 1.

Workflow summary:

| Department | Attempts | Pending | Approved | Rejected | Mean approval (s) |
|---|---|---|---|---|---|
| DEP001 | 93 | 13 | 72 | 8 | 12384522.337759666 |
| DEP002 | 88 | 7 | 68 | 13 | 14054010.912450045 |
| DEP003 | 119 | 11 | 93 | 15 | 12378793.859371688 |
| DEP004 | 116 | 15 | 81 | 20 | 12568550.620812815 |
| DEP005 | 90 | 10 | 74 | 6 | 14353283.188010244 |
| DEP006 | 124 | 13 | 99 | 12 | 12087847.13675514 |
| DEP007 | 112 | 8 | 92 | 12 | 13825550.27835888 |
| DEP008 | 112 | 8 | 83 | 21 | 15615222.946379734 |
| DEP009 | 111 | 7 | 89 | 15 | 11287713.61752264 |
| DEP010 | 126 | 16 | 97 | 13 | 12891105.615966382 |

Over all departments: 848 approvals, mean 13087896.80 seconds (about 151.5 days). Spark
may differ from these values in the last floating-point digits; the counts must match
exactly.

Data quality summary (all balanced):

| Dataset | Received | Accepted | Duplicate | Rejected | Warning rows | Warning rules |
|---|---|---|---|---|---|---|
| departments | 10 | 10 | 0 | 0 | 0 | 0 |
| employees | 100 | 100 | 0 | 0 | 0 | 0 |
| documents | 1000 | 1000 | 0 | 0 | 2 | 2 |
| document_versions | 2499 | 2499 | 0 | 0 | 1 | 1 |
| records | 1000 | 999 | 0 | 1 (rate 0.001) | 0 | 1 |
| document_activities | 5001 | 5000 | 1 | 0 | 0 | 1 |

**Replay (both scenarios):** `COMPLETED` again with the same outcomes. Every `WRITTEN`
row shows 0 inserted, 0 updated and 0 deleted. Stored Gold rows are unchanged, and
`audit.gold_runs` gains one attempt.

### 9.14 Verification SQL

`sql/gold_reports.sql` is read-only and written for `workspace.gold_small`. Replace
`gold_small` with `gold` and `silver_small` with `silver` for the demo; skip the workflow
queries there.

- Part A: the six reports and two review lists (ownership exceptions, documents expiring
  within 30 days).
- Part B: the latest attempt and its rule outcomes, changes per attempt (replay), grains,
  stored rows per date, one snapshot row per document, summary totals, workflow totals,
  durations, dates in `dim_date`, the reconciliation summary against the selected T9
  attempt, row accounting, and the activity fact against Silver.

Except for B1–B3, B5, B7 and B13 (which list values), every part B query should return
no rows.

### 9.15 Observed results

**Owner-verified.** The environment was:

- Databricks Free Edition;
- serverless notebook compute;
- a Serverless SQL Warehouse;
- Unity Catalog, catalog `workspace`;
- notebook `05_gold`, reporting date 2026-12-30.

The owner executed the runs and the SQL; this section only records them.

| Batch → Gold namespace | First run | Replay | Outcome |
|---|---|---|---|
| `demo-live-001` → `workspace.gold` | `0b2360ed845247e4a426048776671d5c` | `95f50b0401184ccca43e0285e436ef1f` | Both `COMPLETED` |
| `small-faulty-live-001` → `workspace.gold_small` | `5da8b26ca8514d0b81a105ab33468d6b` | `32822f9df36347e29e40c14ddaf62b4c` | Both `COMPLETED` |

**Demo (`workspace.gold`), 10 tables:**

| Table | Rows |
|---|---|
| `dim_department`, `dim_employee`, `dim_document` | 2, 3, 4 |
| `dim_date` | 4017 (2017-01-01 to 2027-12-31) |
| `fact_document_snapshot` | 4 |
| `document_summary`, `ownership_summary`, `expiry_summary` | 3, 4, 7 |
| `reconciliation_summary`, `data_quality_summary` | 7, 3 |

- **Documents:** four in total, three ACTIVE and one ARCHIVED.
- **Ownership:** two active exceptions, DEP001 one `INACTIVE_OWNER` and DEP002 one
  `MISSING_OWNER`. DOC004 (ARCHIVED) is excluded from the active exceptions.
- **Expiry:** two documents in `LATER`, two in `NO_DATE`.
- **Accounting:** all three source datasets balanced.
- **Reconciliation:** every rule the demo cannot evaluate is `SKIPPED` with NULL
  measures, not zero.
- **Storage:** Delta format confirmed for `fact_document_snapshot`.
- **Replay:** all ten tables reported 0 inserted, 0 updated and 0 deleted.

**Full (`workspace.gold_small`), 13 tables.** The upstream runs selected were:

- Silver run `0fc074fed978471e8ab0cf954fbae4a2`;
- quality attempt `994cd87615b14cefbc19cf3958ce505c`;
- reconciliation attempt `44b8f42a4e4f4b5f83141da8efd032a0`.

All applicable upstream evidence and validation checks passed.

| Table | Rows |
|---|---|
| `dim_department`, `dim_employee`, `dim_document` | 10, 100, 1000 |
| `dim_date` | 9131 |
| `fact_document_activity` | 5000 |
| `fact_document_workflow` | 1091 |
| `fact_document_snapshot` | 1000 |
| `document_summary`, `ownership_summary`, `expiry_summary` | 50, 12, 7 |
| `reconciliation_summary`, `workflow_summary`, `data_quality_summary` | 7, 10, 6 |

The 13 tables hold 17,424 rows in total. This is a sum of rows across tables with
different grains (dimensions, facts and summaries), not a count of any one business
entity. It equals the rows `KEYS_UNIQUE` evaluates.

- **Documents:** 1000, of which 641 ACTIVE.
- **Activities:** 5000 distinct activity facts.
- **Workflow attempts:** 1091 in total: 848 approved, 135 rejected and 108 pending, with
  zero invalid and zero ambiguous attempts.
- **Ownership exceptions:**
  - DOC000005, DEP009, `INACTIVE_OWNER`;
  - DOC000006, DEP007, `MISSING_OWNER`.
- **Expiry:** EXPIRED 161, 0-7 0, 8-30 1, 31-60 12, 61-90 10, LATER 481, NO_DATE 335.
  DOC000179 expires in exactly 30 days, the upper limit of the `8-30` bucket.
- **Reconciliation:** only the applicable completed attempt was counted. It gives
  `ARCHIVE_CONFLICT` 1, `MISSING_DMS` 1, `MISSING_RMS` 1, `QUARANTINED_RMS` 1, and 0 for
  `VERSION_MISMATCH`, `INVALID_SEQUENCE` and `QUARANTINED_DMS`: four findings, with no
  inflation from historical attempts.
- **Quality accounting:** received 9610, accepted 9608, duplicate 1, superseded 0,
  rejected 1. All six source datasets balanced.

**SQL verification (`sql/gold_reports.sql` part B, full namespace):**

| Check | Result |
|---|---|
| B4 grain, repeated keys | No rows |
| B6 one snapshot row per document | No rows |
| B7 summary totals against the snapshot | Every difference 0 (document, ownership, active ownership, expiry, active expiry) |
| B8 workflow summary against the fact | No rows |
| B9 durations | No rows |
| B10 dates in `dim_date` | No rows |
| B11 reconciliation summary against the selected T9 attempt | No rows |
| B12 row accounting | No rows |
| B13 activities | Silver 5000, Gold 5000, distinct Gold activity IDs 5000 |

The SQL results were collected before the final full replay. That replay is verified by
its notebook execution summary: all thirteen tables completed with 0 inserted, 0 updated
and 0 deleted, and every stored row count was unchanged.

**Not recorded live:**

- the per-department mean approval durations (9.13 lists their local expectations; they
  are not claimed as independently verified);
- part B results for the demo namespace, apart from the Delta format check.

### 9.16 Limitations and unverified scenarios

| Scenario | Status |
|---|---|
| Model, reports, gates, replay, reporting dates, isolation, preflight | Local automated tests (81 tests); first runs and replays of both live batches owner-verified (9.15) |
| Spark engine (`gold_spark.build`) | No local Spark. On Databricks all four attempts completed (the notebook writes only after its engine self-check passes), and the recorded counts match the reference expectations |
| Delta `MERGE` writes, including `WHEN NOT MATCHED BY SOURCE` | Owner-verified on serverless: first runs inserted, and replays reported 0 inserted, updated and deleted. A vanished group deleted for one date is covered only by local tests |
| Exact mean approval durations | Not recorded live; local expectations only (9.13) |
| A blocked or failed Gold attempt | Not observed live: all four attempts completed. Covered by local tests only |
| A second reporting date stored beside the first | Not run live; local tests only |
| Cross-table atomicity and publication | Not provided (9.7); T12 |
| A new reporting date | Needs T8 and T9 rerun for that date first |
| Point-in-time history | Dimensions and the activity and workflow facts hold the latest state (no SCD2). Only the snapshot and summaries are per date |
| Rows deleted from Silver | Upsert tables keep them and the stored-row check fails the attempt; no automatic removal |
| Incremental processing, watermarks, controlled publication, failure recovery, concurrent runs, the scale profile, performance | Not supported, run or measured (T11–T13) |
| Power BI, dashboards, scheduling | Not built |

### 9.17 Troubleshooting and recovery

| Symptom | Cause and fix |
|---|---|
| `ModuleNotFoundError: gold_support` or a T6–T9 module | Import all nine modules as files into the notebook's folder (9.10) |
| `parameters FAIL` mentioning `schema_mapping.gold` | Add `"gold": "gold"` (demo) or `"gold": "gold_small"` (small) to the mapping |
| `schema.gold FAIL` | The Gold schema does not exist or is not visible: create it (9.9) |
| `gold.table FAIL` | A Gold table or `gold_runs` exists with other columns. Do not alter or drop it; use another schema or `table_prefix` |
| `gold.namespace_binding FAIL` | This Gold namespace already reports another Silver namespace or profile; use the mapping of 9.11 |
| `gold.run_id FAIL` | Leave `run_id` empty |
| `audit.evidence FAIL` | An upstream audit table exists with other columns; investigate before continuing |
| `bronze.batch_identity FAIL` | The `profile` widget does not match the batch |
| `Engine self-check FAILED` | Spark and the reference disagree on the probe. Nothing was written; record the message and report it as a defect |
| `BLOCKED` on `SILVER_RUN_EVIDENCE` | Run `02_silver` for the batch, or use the batch the namespace holds |
| `BLOCKED` on `QUALITY_GATE_EVIDENCE` | Stale, failed or mismatched quality attempt: run `03_quality`, then `04_reconcile`, then `05_gold` |
| `BLOCKED` on `RECONCILIATION_EVIDENCE` | The latest T9 attempt is blocked, failed, unfinished, stale, for another date, or has incomplete findings: rerun `04_reconcile` |
| `BLOCKED` on `SILVER_STATE` | A Silver table is missing or changed, or rows of another batch remain; investigate with the 6.16 queries |
| A validation `FAIL` | A model defect or inconsistent Silver state; nothing was written. Record the `detail` |
| `... rows stored, ... expected` | A table holds rows Silver no longer has, or a write was partial. Investigate before rerunning; never delete rows by hand without review |
| `TypeError: field ...: ... can not accept ...` | A value has the wrong Python type for its column; report it as a defect (the T8 lesson) |
| A `FAILED` event or no `COMPLETED` | Some tables may be updated, others not. Rerun with `run_id` empty: the MERGEs converge |
| More rows than expected in a summary | Filter on `reporting_date`: each date keeps its own rows |
