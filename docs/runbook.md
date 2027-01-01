# Runbook

How to set up, verify and recover each part of the pipeline, with the results actually
observed. Architecture section 23 requires MySQL and Delta to be tested separately and
their real results recorded here.

**Current scope:** the local DMS MySQL schema (T2), the synthetic data generator (T3)
and the RMS mock API (T4). Later tasks (extraction and the Databricks layers) will add
their own sections. Nothing in this runbook has been run on Databricks.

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

1. Refuses a non-loopback host or a database other than `document_management_db`.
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

The future T5 extractor is responsible for client-side behaviour. The API does not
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
| `http://127.0.0.1:8000/health` | 200 `{"status": "ok"}`, or 503 `{"status": "unavailable", "detail": ...}` |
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
   curl -i http://127.0.0.1:8000/health                                   # 200 {"status":"ok"}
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
was not served through a live Uvicorn server. GitHub CI and the merge are still pending.

### 3.10 Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `[Errno 98] address already in use` | Port 8000 is taken. Find the process with `ss -ltnp 'sport = :8000'` and stop it if it is yours, or run `python -m api --port 8001` and set `RECORDS_API_URL=http://127.0.0.1:8001` for the extractor |
| `Configuration error: RMS_PROFILE=demo is not available` | Use `small` or `scale` |
| `/health` returns 503 | The fixture is missing or malformed. Check the server log line `RMS fixture ... unavailable: ...`, then generate the profile (2.2) and restart |
| 422 on a timestamp | Add `Z` or `+00:00` and a time part, and URL-encode `+` as `%2B` |
| Data looks stale after regenerating | The snapshot is loaded once. Restart the server |
