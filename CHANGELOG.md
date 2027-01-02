# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
No versions have been released yet.

## [Unreleased]

### Added

- Gold dimensional model and business reports (T10). Implemented, tested locally without
  Spark, and verified on Databricks by the owner (see Changed). The GitHub Actions run
  and the merge are pending:
  - **`notebooks/05_gold.py`:** a Databricks notebook source with the T7–T9 widgets.
    `schema_mapping` also maps `gold` (`workspace.gold` for the demo, `workspace.gold_small`
    for the small scenario). It runs, in order:
    - preflight;
    - an engine self-check on a synthetic probe state;
    - the upstream checks;
    - the build and its validations;
    - the replay-safe writes and the run log.

    It raises `GoldBlocked` after recording a blocked attempt.
  - **`notebooks/gold_support.py`:** pure Python, no Spark. It holds:
    - the table catalogue with grains and write strategies;
    - the preconditions and validations;
    - the selection of the latest reconciliation attempt;
    - workflow classification and expiry buckets;
    - the reference engine, preflight and the probe state.
  - **`notebooks/gold_spark.py`:** the same model with native PySpark. Every child table
    is aggregated per document, and every lookup is deduplicated before joining. It also
    holds the read-only evidence store and the `MERGE` writes:
    - by business key for the dimensions and the activity and workflow facts (changed
      rows only, nothing deleted);
    - by reporting date and group for the snapshot and summaries, with
      `WHEN NOT MATCHED BY SOURCE` limited to this reporting date, so vanished groups
      leave no stale aggregate and other dates are preserved;
    - insert only for `dim_date`;
    - insert only for `audit.gold_runs`.

    After each write, a stored-row and grain check runs.
  - **Tables:**
    - `dim_department`, `dim_employee`, `dim_document`, `dim_date`;
    - `fact_document_activity` (per `activity_id`), `fact_document_workflow` (per
      document and workflow ID), `fact_document_snapshot` (per reporting date and
      document);
    - `document_summary`, `ownership_summary`, `expiry_summary`,
      `reconciliation_summary`, `workflow_summary`, `data_quality_summary`.

    The demo builds 10 tables; no data is fabricated for versions, records or
    activities.
  - **Preconditions (blocking):**
    - `SILVER_RUN_EVIDENCE`;
    - `QUALITY_GATE_EVIDENCE`;
    - `RECONCILIATION_EVIDENCE`: the namespace's latest attempt must be `COMPLETED`, use
      the same Silver run and quality attempt, and have its findings stored. There is
      no fallback to an older attempt, and stale evidence blocks;
    - `SILVER_STATE`.

    Warnings do not block.
  - **Validations before writing:**
    - blocking: `KEYS_UNIQUE`, `SNAPSHOT_TOTALS`, `WORKFLOW_TOTALS`,
      `RECONCILIATION_TOTALS`, `ROW_ACCOUNTING`;
    - warning: `REFERENCES`.
  - **Methodology:**
    - ownership exceptions count ACTIVE documents only;
    - expiry buckets use calendar days from `reporting_date`, never `current_date()`;
    - workflow attempts are ordered by timestamp then activity ID, with `PENDING`,
      `APPROVED`, `REJECTED`, `INVALID` and `AMBIGUOUS` attempts;
    - durations exist only for one submission followed by one decision, exact to the
      microsecond, and are never negative;
    - the mean approval time covers approvals only and is NULL when there are none;
    - reconciliation counts come from the selected attempt only (RMS-only orphans kept;
      quarantined distinct from missing);
    - row accounting comes from the selected Silver run only.
  - **`tests/unit/test_gold_support.py`:** 67 local tests, covering:
    - the demo and faulty full fixtures through the real T3 → T9 chain, compared with
      independent counts;
    - every expiry boundary and workflow case, microsecond durations and resubmissions;
    - join inflation and duplicate keys;
    - every upstream block (stale, newer failed or unfinished attempts, historical
      attempts not summed, incomplete findings, foreign rows);
    - warnings that do not block;
    - replay, reporting dates, namespace isolation and preflight.
  - **`tests/unit/test_gold_spark_write.py`:** 14 tests of the real `gold_spark` writes
    against the pyspark stand-in, extended with a fake Gold `MERGE` and Delta metrics:
    - column types, including `double`;
    - table creation and existing tables;
    - first run and identical replay (0 changes);
    - a dated write replacing only its own reporting date;
    - upsert tables never deleting rows, insert-only `dim_date`;
    - repeated keys, empty tables, the run log, demo tables;
    - exact value types.
  - **`sql/gold_reports.sql`:** read-only reports and validation queries.
  - **`docs/runbook.md` section 9:** the model, grains, lineage, report definitions,
    upstream gates, validations, replay strategy, schema setup SQL, import, widget
    values, run order, expected results, verification SQL, limitations and
    troubleshooting.

- Cross-system reconciliation (T9). Implemented, tested locally without Spark, and
  verified on Databricks by the owner (see Changed):
  - **`notebooks/04_reconcile.py`:** a Databricks notebook source with the same widgets
    as `02_silver` and `03_quality`. It runs preflight, an engine self-check on a
    synthetic probe state, the upstream checks, the comparison, and the writes; it
    raises `ReconciliationBlocked` after recording a blocked attempt.
  - **`notebooks/reconcile_support.py`:** pure Python, no Spark. It holds the rule
    catalogue, the quality-gate and snapshot-alignment decisions, `evaluate`, preflight,
    a reference engine and the probe state.
  - **`notebooks/reconcile_spark.py`:** the same facts with native PySpark joins,
    aggregations and one window, the read-only evidence store and two insert-only
    `MERGE` writes. Missing tables are created with the T8 type map.
  - **Preconditions (blocking):** `SILVER_RUN_EVIDENCE`; `QUALITY_GATE_EVIDENCE` (the
    namespace's latest quality attempt passed for exactly the current Silver run, batch,
    profile, variant, mode and reporting date; no fallback to an older attempt; stale
    evidence blocks; warnings do not); `SNAPSHOT_ALIGNMENT` (complete, nonempty,
    one-snapshot deliveries fully processed by Silver, every current row from the
    batch); `ONE_CURRENT_RECORD`.
  - **Findings (warnings for review):** `ARCHIVE_CONFLICT`, `MISSING_RMS` (optional for
    `DRAFT` and `PENDING`), `QUARANTINED_RMS`, `MISSING_DMS`, `QUARANTINED_DMS`,
    `VERSION_MISMATCH` and `INVALID_SEQUENCE` (per document and workflow, ordered by
    timestamp then activity ID). Quarantined counterparts are read from the batch's
    quarantine payloads and referenced, never changed. Demo mode skips every comparison.
  - **`silver.reconciliation_results`:** one row per attempt, document and rule with the
    Silver and quality runs used, both systems' values, version numbers, workflow and
    activity IDs, the quarantined counterpart, severity, detail and detection time.
  - **`audit.reconciliation_runs`:** `STARTED`, one outcome per rule, then `COMPLETED`,
    `BLOCKED` or `FAILED`, so a completed attempt with zero findings is distinguishable
    from one that never finished. Replays add a new attempt; history is kept.
  - **`tests/unit/test_reconcile_support.py`:** 70 local tests: the demo, clean full and
    faulty full fixtures through the real chain (the faulty findings match the injected
    keys: DOC000010, DOC001001, DOC000014 and the quarantined DOC000007), every rule and
    its compatible or optional cases, workflows and resubmissions, several issues per
    document, missing, failed, stale and mismatched quality evidence, warnings that do
    not block, delayed, empty and misaligned snapshots, repeated keys, isolation, replay,
    run records and preflight.
  - **`tests/unit/test_reconcile_spark_write.py`:** 8 tests of the real `reconcile_spark`
    writes against the T8 pyspark stand-in: column types, table creation, existing
    tables, insert-only `MERGE`, replay history, blocked attempts, empty findings and
    value types.
  - **`docs/runbook.md` section 8:** purpose, upstream gates, alignment, rules, output
    tables and replay behaviour, permissions, import, widget values, run order, expected
    results, suggested verification SQL, limitations and troubleshooting.

- Data quality checks and quality gates (T8). Implemented, tested locally without
  Spark, and verified on Databricks by the owner (see Changed):
  - **`notebooks/03_quality.py`:** a Databricks notebook source. It runs preflight, an
    engine self-check on a synthetic probe state, gathers the evidence, evaluates every
    rule, records the results, and raises `QualityGateFailed` when a blocking rule fails
    or lacks evidence, so no dependent step runs. It uses the notebook's `spark` session
    and the same widgets as `02_silver`.
  - **`notebooks/quality_support.py`:** pure Python, no Spark. It holds the rule
    catalogue, the two section 19 thresholds, the selection of the evaluated Silver run
    (the namespace's latest run must be a completed run of the batch; earlier attempts
    are never summed), `evaluate`, preflight, and a reference measurement engine.
  - **`notebooks/quality_spark.py`:** the same measurements with native PySpark
    aggregations, joins and one window, reusing the T7 Spark store for reads and table
    checks. It writes results with an insert-only `MERGE`.
  - **Rules:** schema contract, upstream evidence, source-to-Silver counts, empty
    snapshots, row accounting, the 5 % rejection threshold (exactly 5 % passes), state
    row count, collapsed duplicates, quarantine accounting, rejected rows by reason
    group, required fields, primary and secondary key uniqueness, allowed values, value
    ranges, references, owner-flag consistency, missing, invalid and inactive owners,
    owner completeness (below 98 % flagged for review), version gaps, latest-version
    flags and the `QUALITY_GATE`. `BLOCKING` and `WARNING` severities are kept apart;
    missing evidence is `NOT_EVALUATED`, never a pass; out-of-mode datasets are
    `SKIPPED`. Reconciliation rules stay in T9.
  - **`audit.data_quality_results`:** one row per quality attempt, dataset and rule with
    the evaluated Silver run, batch, profile, variant, mode, namespace, reporting date,
    status, severity, evaluated and failed counts, measured value, threshold, sample keys
    and detail. Earlier attempts are preserved.
  - **`tests/unit/test_quality_support.py`:** 57 local tests, with no Spark needed. They
    cover the demo, clean full and faulty full fixtures through the real chain, every
    rule family, the 5 % and 98 % boundaries, empty and zero-change feeds, warning versus
    blocking, missing evidence, failed and unfinished Silver runs, replay without double
    counting, profile isolation, schema drift and preflight failures.
  - **`docs/runbook.md` section 7:** purpose, rule catalogue, severities, thresholds,
    audit design, import, widget values, run order, expected results, suggested
    verification SQL, limitations and troubleshooting.

- Databricks Silver layer (T7). Implemented, tested locally, and verified on Databricks
  by the repository owner (see Changed):
  - **`notebooks/02_silver.py`:** a Databricks notebook source. It reads one Bronze batch,
    runs preflight, runs an engine parity self-check on a synthetic probe batch, cleans
    and validates the rows, checks the accounting, and merges the result into Silver.
    It uses the notebook's `spark` session; demo mode processes 3 datasets, full mode 6.
  - **`notebooks/silver_support.py`:** pure Python, no Spark. It holds:
    - parameters (with a `silver` role in `schema_mapping`) and the Silver table contract
    - the rules as data: field kinds, required fields, status lists, row rules, business
      keys, ordering columns and secondary uniqueness
    - a reference engine used by the local tests and the on-Databricks parity check
    - preflight: Bronze table compatibility, `COMPLETED` deliveries with one
      fingerprint, Bronze counts equal to delivery counts, UTC session time zone,
      `SKIPPED` checks outside the mode, and scenario binding of the Silver namespace
  - **`notebooks/silver_spark.py`:** compiles the same rules to native PySpark (ANSI-safe
    `try_cast` behind strict patterns, no UDFs, `collect` or `toPandas`) and writes with
    SQL `MERGE` by business key with change detection. Quarantine is insert-only.
  - **Rules:** trimming, status and HR alias normalization, ISO date and UTC timestamp
    parsing, safe integer and Boolean conversion, activity `details` flattened into
    `previous_status`, `new_status` and `comments`, `owner_flag` recomputed from current
    employees, `VERSION_GAP` and `is_latest_version` (`current_version` unchanged),
    record date, range and retention checks. Orphans and archive conflicts are kept for
    T9.
  - **Deduplication:** exact duplicates collapsed, older rows `superseded`, latest valid
    row by update timestamp wins, conflicting ties quarantined (`CONFLICTING_TIE`).
  - **`silver.quarantine_records`:** reason codes plus the original payload and its
    format, keyed by batch, dataset, source file and row position.
  - **`audit.silver_runs`:** `STARTED`, `COMPLETED` and `FAILED` events with
    `received = accepted + duplicate + superseded + rejected` per dataset.
  - **`tests/unit/test_silver_support.py`:** 85 local tests, with no Spark needed. They
    cover conversions, quarantine payloads, deduplication and ties, cross-batch updates,
    ownership, versions, records, activities, accounting, replay, preflight failures,
    scenario isolation, probe coverage, and the real extraction-to-Bronze-reader chain
    for the demo and small batches.
  - **`docs/runbook.md` section 6:** design, isolation, rules, schema SQL, manual import,
    widget values, run order, expected and observed results, read-only verification SQL,
    MERGE and quarantine idempotency, warning versus rejection, limitations and
    troubleshooting.

- Databricks batch preflight and Bronze load (T6). Implemented, tested locally, and
  verified on Databricks by the repository owner (see Changed):
  - **`notebooks/00_preflight.py`:** a Databricks notebook source. It checks the Spark
    session, parameters, catalog, schemas, volume, batch folder and manifest, then for
    each file its safe name, size, SHA-256 of the original bytes and parsed count, then
    table compatibility and the replay decision. It reports PASS, FAIL or SKIPPED,
    writes nothing, and raises on any FAIL.
  - **`notebooks/01_bronze.py`:** repeats every preflight check, then loads the verified
    files into one Delta table per dataset. Demo loads 3; full loads 6.
  - **`notebooks/bronze_support.py`:** pure Python, no Spark. It holds:
    - the consumer-side batch contract
    - parameter and volume-path validation
    - streaming readers with deterministic source row positions (CSV record ordinal,
      JSONL line number, Parquet row ordinal)
    - replay and recovery decisions and the load sequence
  - **`notebooks/bronze_spark.py`:** the Spark/Delta adapter. Tables are created with
    the default writer mode, then append only. It adds an anti-join on
    `(_batch_id, _source_file, _source_row_position)` during recovery, and checks that
    existing tables are Delta with the exact expected columns.
  - **Bronze metadata columns:** `_batch_id`, `_source_system`, `_source_file`,
    `_source_row_position` and `_ingestion_timestamp`. JSON Lines tables also keep the
    original line in `_raw_payload`.
  - **`<audit>.bronze_deliveries`:** append-only `STARTED` and `COMPLETED` delivery
    events.
    - Identical replays are skipped.
    - Changed content under an existing batch ID is rejected before any write.
    - Interrupted loads recover without duplicates.
  - **`tests/unit/test_bronze_support.py`:** 82 local tests, with no Spark or Databricks
    needed. They cover:
    - contract parity with `ingestion/`
    - parameters and paths
    - every preflight failure type
    - positions and raw preservation
    - first run, replay, changed content, partial failure and recovery, against an
      in-memory store
  - **`docs/runbook.md` section 5:** required resources, namespace SQL, the volume access
    check, upload layout, notebook import, widget values, expected results, verification
    SQL, design notes and troubleshooting.

- Deterministic source-profile verification for extraction, replacing the 95%
  cross-source alignment threshold (T5):
  - **Database binding:** each profile is bound to one MySQL database. demo uses
    `document_management_db`, small uses `document_management_small_db`, and scale uses
    `document_management_db`. An unbound `MYSQL_DATABASE` is refused before connecting.
  - **Connected database:** after connecting, `SELECT DATABASE()` must confirm the
    configured database.
  - **RMS identity:** before full extraction, `/health` must report the requested
    profile and variant.
  - **Overlap:** cross-source overlap figures are printed for information only and never
    block a batch, so legitimate orphans and missing registrations are not rejected.
- `GET /health` reports the served fixture's `profile` and `variant` beside `status`, in
  both the 200 and 503 responses and in OpenAPI (T5).
- `database/003_verify_schema.sql` reports `OK` for both approved databases,
  `document_management_db` and `document_management_small_db`, and still reports
  `UNEXPECTED DATABASE` for any other (T5).
- 34 regression tests (T5):
  - database bindings and misrouted connections
  - API fixture mismatches
  - `check_fixture`
  - `/health` identity
  - informational overlap
  - the `003` identity check and its read-only statements
- The DMS loader accepts a second allowlisted local database,
  `document_management_small_db`, restricted to the small profile and selected with the
  existing `MYSQL_DATABASE` variable. It lets a live six-dataset small extraction run
  without changing the demo rows in `document_management_db`, which still accepts every
  profile (T5).
  - Any other database name is refused before connecting.
  - The loopback-host rule and the mixed-profile and mixed-variant protection are
    unchanged.
  - After connecting, `SELECT DATABASE()` must now match the configured database.
  - 24 regression tests cover both databases, wrong profiles, unknown names, non-local
    hosts, mismatched connected databases and selection through `MYSQL_DATABASE`.
- `ingestion/` local source extraction into immutable batches under
  `data/extracted/<batch_id>/` (T5):
  - **Sources:**
    - EMS CSV and WMS JSON Lines drops are copied byte for byte. CSV is checked with
      pandas plus a field-count check; each JSON Lines line must be one object.
    - DMS `documents` and `document_versions` are read from MySQL in one read-only,
      consistent-snapshot transaction, with allowlisted tables, explicit columns and
      primary-key ordering. They are written in chunks to Parquet with DDL types,
      nulls and microsecond UTC timestamps.
    - RMS records come from every page of `GET /api/records` and are written unchanged
      as JSON Lines.
  - **Modes:** `demo` (departments, employees and documents only; no RMS, WMS or
    versions) and full (`small` or `scale`, `clean` or `faulty`, all six datasets).
  - **RMS client:**
    - Connection and read timeouts, and no redirects.
    - At most three retries for timeouts, 429 and 500/502/503/504 with 1/2/4 s delays;
      `Retry-After` honoured up to 60 s.
    - Stops on missing keys, wrong page or limit, changed totals, invalid `next_page`,
      repeated or overlapping pages, short pages and incomplete counts.
  - **Publication:**
    - A new run ID per attempt, in a hidden staging folder.
    - `manifest.json` written last with `schema_version`, `batch_id`, `run_id`,
      `profile`, `mode`, `variant`, `as_of_utc` and per-file `dataset`, `file`,
      `source_system`, `bytes`, `row_count` and streaming `sha256`.
    - The staged batch is verified before one atomic rename.
    - Published batches are never overwritten, and failed attempts leave nothing
      behind.
  - **Source alignment check:** before publishing, at least 95% of cross-source keys
    had to match. This was superseded in the same task by deterministic source-profile
    verification (above).
  - **Empty datasets:** refused.
  - **Errors:** sanitized; no credentials, URL, source content or absolute paths.
- `python -m ingestion verify --batch-id <id>`, an independent batch check that needs no
  MySQL or API (T5):
  - manifest keys, the datasets the mode requires, duplicate and unexpected entries
  - fixed file names, so no path traversal, and no links or unlisted files
  - sizes and SHA-256 before parsing
  - independent CSV, JSON Lines and Parquet (schema and row) counts

  Exit code 1 on any problem.
- `python -m ingestion extract` with `--profile`, `--variant`, `--batch-id`,
  `--output-dir`, `--source-dir`, `--chunk-size` and `--page-size`. It prints a summary of
  datasets, counts, checksums, RMS pages and retries, and the verification status (T5).
- 207 unit tests for extraction, sources, the RMS client, verification and the CLI (T5).
  They use a fake MySQL connection, scripted HTTP responses and the real RMS API called
  in-process, with fixtures in temporary folders. No database, server, network or
  `.env` is needed.
- `api/` mock Records Management System (RMS) built with FastAPI (T4). It has three
  business endpoints:
  - `GET /health`: 200 `{"status": "ok"}`, or 503 when the fixture is unavailable.
  - `GET /api/records`: `page` (from 1), `limit` (1 to 1000, default 100), inclusive
    `updated_from` and exclusive `updated_before` UTC filters, and a response of
    `items`, `page`, `limit`, `total` and `next_page`.
  - `GET /api/records/{document_id}`: 404 for an unknown document, 409 when the source
    holds two records for one document.

  Plus `/docs`, `/redoc` and `/openapi.json`. The fixture is loaded once at startup into
  an immutable snapshot, sorted by `last_updated` and then `record_id`, and filtered
  with binary search. Records are served as their original JSON text, so intentional
  faults such as the `2027-02-30` retention date reach downstream checks unchanged. A
  structurally unusable fixture returns 503 with a sanitized message. Invalid or unknown
  query parameters, naive or non-UTC timestamps and reversed ranges return 422 without
  echoing input.
- Fixture selection through allowlisted `RMS_PROFILE` (`small`, `scale`), `RMS_VARIANT`
  (`clean`, `faulty`) and `RMS_DATA_DIR`; the `demo` profile is refused. The
  `python -m api` entry point always binds Uvicorn to `127.0.0.1` (port 8000 by default,
  `--port` to change it) (T4).
- 99 unit tests using FastAPI `TestClient` and temporary fixtures (T4):
  - health and fixture errors
  - every pagination case, filters and invalid input
  - ordering of equal timestamps
  - lookups, preserved source values and snapshot immutability
  - OpenAPI and documentation pages
  - fixture selection and the entry point

  No generated data, server, MySQL or network is needed.

- `data_generator/` deterministic synthetic data generator (T3) with `demo`, `small` and
  `scale` profiles (exact volumes from architecture sections 3 and 9), seed 42 and
  reference date 2026-12-30 by default. It generates departments, employees (seeded Faker
  `en_IN` names) and department heads (EMS CSV), documents and chronological versions
  (DMS JSON Lines), one RMS record per document, and workflow activities with nested
  details (WMS JSON Lines). NumPy allocates profile-wide statuses and counts so totals
  are exact. Each document has its own seeded random stream, so output is byte-identical
  for any chunk size. The demo profile reproduces the section 9 fixture, with its
  expected owner flags in `expected/demo_expected_results.json`.
- Clean-fixture validation before writing, chunked streaming output (default 1,000
  documents) and `generation_summary.json` with row counts and SHA-256 checksums. Output
  goes to `data/generated/<profile>/`; an existing folder is never overwritten, and a
  failed run leaves no partial folder (T3).
- Controlled fault injection (`--inject-faults`) into a separate `faulty/` copy:
  duplicate event, resigned owner, missing owner, invalid retention date, missing RMS
  registration, RMS-only orphan, version gap and archive conflict, each on a different
  ACTIVE document. Rows MySQL would reject (version 0, negative size) go to
  `test_extracts/` only. `expected/expected_errors.json` lists the affected IDs, expected
  rules and outcomes, clean and injected values, secondary effects and row counts (T3).
- `python -m data_generator` command-line interface, and a separate explicit
  `python -m data_generator.mysql_loader` that loads DMS fixtures in one transaction
  (documents before versions, parameterized batches, loopback host and
  `document_management_db` only, checksum and profile checks). It reports inserted,
  unchanged and conflicting rows and rolls back on any conflict, unrelated existing row
  or error. It never updates or deletes. Verified locally with the demo profile (T3).
- T3 local verification results recorded in `docs/runbook.md` section 2.7 (owner runs
  on WSL, MySQL 8.0.46):
  - Demo loaded into MySQL; a repeated load gave 0 inserted, 4 unchanged, 0 conflicts.
  - Small clean and faulty dry runs succeeded.
  - Clean scale profile (955,050 rows, 244 MB, seed 42) generated twice in 38.847 s and
    38.175 s with identical output.
  - DDL rerun with the demo rows loaded: note 1050 and exit code 0, all four documents
    preserved, `document_versions` still empty, so version-row preservation is not yet
    verified.
  - 229 tests passed with MySQL integration enabled.
  - No scale data was loaded into MySQL, and nothing ran on Databricks (T3).
- 98 unit tests for the generator, faults, determinism, chunk boundaries, CLI and the
  loader. The loader tests use an in-memory fake database with transaction semantics.
  No test connects to MySQL (T3).

- `docs/runbook.md` (architecture section 23) for the DMS MySQL schema: prerequisites,
  configuration, execution order, MySQL CLI and SQLTools steps, schema verification,
  integration tests, transaction rollback, idempotency checks, observed results,
  troubleshooting for errors 1216 and 1452 and other MySQL errors, and safe recovery.
  Records the owner's local results on MySQL 8.0.46: both tables created, schema check
  passed, 39 of 39 integration tests passed after the test correction, zero rows left
  after rollback, and a second DDL run with note 1050, exit code 0 and identical
  verification output. Repeated initialization was verified against empty tables only
  in T2; see the T3 entry for the populated `documents` table (T2).
- `database/001_create_documents.sql` and `database/002_create_document_versions.sql`
  creating the DMS `documents` and `document_versions` tables with
  `CREATE TABLE IF NOT EXISTS` (InnoDB, utf8mb4, `utf8mb4_0900_ai_ci`, `DATETIME(6)` UTC
  timestamps). Named constraints enforce positive versions, non-negative file sizes,
  unique `(document_id, version_number)` pairs and a `RESTRICT` foreign key from versions
  to documents. Composite indexes `(updated_date, document_id)` and
  `(modified_date, version_id)` support incremental extraction. No drop, truncate or
  reset logic (T2).
- `database/003_verify_schema.sql` with read-only metadata queries that check database
  identity, tables, columns, types, precision, nullability, keys, foreign key rules,
  CHECK constraints, indexes, engine and character settings against the contract, label
  each object `OK`, `DRIFT` or `UNEXPECTED`, and report exact row counts (T2).
- `tests/integration/test_mysql_schema.py` with opt-in MySQL integration tests
  (`RUN_MYSQL_INTEGRATION=1`, marker `mysql_integration`). They detect schema drift from
  `information_schema` metadata and test constraint behaviour in explicit transactions
  that are always rolled back. They refuse to run against a non-local host or an
  unexpected database, and are skipped in the default test run and CI (T2).
- `.github/workflows/ci.yml` GitHub Actions workflow (`CI`) for pull requests to
  `main`, pushes to `main` and manual runs. On Ubuntu 24.04 with Python 3.12 it
  installs the locked dependencies (with pip caching keyed on `requirements-lock.txt`),
  runs `pip check`, `ruff check`, `ruff format --check` and `pytest -v`. It uses
  read-only permissions, does not persist credentials at checkout, uses no secrets,
  pins official actions to commit SHAs, has a 10-minute timeout and cancels superseded
  pull request runs (T1.6).
- `pyproject.toml` with pytest configuration (test discovery in `tests/`, imports from
  the repository root, strict config, marker and xfail checks) and Ruff configuration
  (Python 3.12, line length 88, rule sets E, W, F, I, B and UP, double-quote formatting).
  Dependencies remain in the requirements files (T1.5).
- `tests/unit/test_settings.py` with unit tests for `config/settings.py`: defaults,
  required password, port validation, blank values, records API URL validation, dotenv
  loading and precedence, path resolution and secret masking. All values are synthetic,
  and no database, network or real `.env` is needed (T1.5).
- Regression tests for `RECORDS_API_URL` hostname, port, IPv6 and malformed-URL cases,
  including checks that error messages never echo the URL (T1.5).
- `.env.example` documenting the local MySQL and RMS API settings with safe example
  values and a blank password (T1.4).
- `config/settings.py` to load settings from the OS environment and an optional
  project-local `.env` (OS values take precedence). It applies non-secret defaults,
  validates the required password, port range and API URL, keeps the password out of
  object representations and errors, and validates from the command line with
  `python -m config.settings` (T1.4).
- `CHANGELOG.md` to record notable repository changes (T1.3).
- MIT `LICENSE` (T1.3).
- `CLAUDE.md` with development rules for Claude Code sessions: scope, environment,
  local and cloud boundaries, Git workflow, coding standards, data engineering rules,
  security, testing, documentation and completion reports (T1.2).
- `docs/ARCHITECTURE.md` (Design v2) with business goals, source contracts, ingestion,
  Delta processing, reporting, reliability rules, first demo acceptance fixture and
  task acceptance checklist (T1.1).
- `.gitignore` rule for local SQLTools session files (`*.session.sql`) (T1.1).
- `requirements.txt` with direct Python dependencies for data processing, MySQL
  connectivity, the REST API, configuration, testing and code quality.
- `requirements-lock.txt` with pinned dependency versions for reproducible setup.
- `.gitignore` rule for local VS Code workspace settings (`.vscode/`).
- Initial repository with `README.md` and a `.gitignore` covering virtual environments,
  Python caches, environment and credential files, test and lint caches, generated
  datasets, Spark artifacts, logs and operating system files.

### Changed

- Recorded the owner's Databricks verification of T10. The environment was Databricks
  Free Edition with serverless notebook compute, a Serverless SQL Warehouse and Unity
  Catalog; notebook `05_gold`; reporting date 2026-12-30. The owner executed it; this
  entry only documents it:
  - **Demo (`demo-live-001` → `workspace.gold`):** Gold runs
    `0b2360ed845247e4a426048776671d5c` and replay `95f50b0401184ccca43e0285e436ef1f`,
    both `COMPLETED`.
    - 10 tables: departments 2, employees 3, documents 4, `dim_date` 4017 (2017-01-01
      to 2027-12-31), snapshot 4, document summary 3, ownership summary 4, expiry
      summary 7, reconciliation summary 7, data quality summary 3.
    - Four documents, three ACTIVE and one ARCHIVED.
    - Two active ownership exceptions: DEP001 `INACTIVE_OWNER` and DEP002
      `MISSING_OWNER`. DOC004 is excluded.
    - Two documents LATER and two NO_DATE.
    - Unavailable reconciliation rules `SKIPPED` with NULL measures.
    - Three datasets balanced.
    - Delta format confirmed for `fact_document_snapshot`.
    - The replay reported 0 inserted, updated and deleted rows for all ten tables.
  - **Full (`small-faulty-live-001` → `workspace.gold_small`):** Gold runs
    `5da8b26ca8514d0b81a105ab33468d6b` and replay `32822f9df36347e29e40c14ddaf62b4c`,
    both `COMPLETED`.
    - Upstream: Silver run `0fc074fed978471e8ab0cf954fbae4a2`, quality attempt
      `994cd87615b14cefbc19cf3958ce505c`, reconciliation attempt
      `44b8f42a4e4f4b5f83141da8efd032a0`. All applicable evidence and validation
      checks passed.
    - 13 tables: 10 / 100 / 1000 dimensions, `dim_date` 9131, activity facts 5000,
      workflow attempts 1091, snapshot 1000, summaries 50 / 12 / 7 / 7 / 10 / 6. The
      total is 17,424 rows, a sum across tables of different grains.
    - 641 ACTIVE documents.
    - 848 approved, 135 rejected and 108 pending attempts; 0 invalid, 0 ambiguous.
    - Ownership exceptions: DOC000005 (DEP009, `INACTIVE_OWNER`) and DOC000006 (DEP007,
      `MISSING_OWNER`).
    - Expiry: EXPIRED 161, 0-7 0, 8-30 1, 31-60 12, 61-90 10, LATER 481, NO_DATE 335.
      DOC000179 expires in exactly 30 days.
    - Reconciliation from the applicable attempt only: `ARCHIVE_CONFLICT`,
      `MISSING_DMS`, `MISSING_RMS` and `QUARANTINED_RMS` 1 each, the other three rules
      0. Four findings, with no inflation from replay history.
    - Accounting: 9610 received, 9608 accepted, 1 duplicate, 0 superseded, 1 rejected.
      Six datasets balanced.
    - The replay reported 0 inserted, updated and deleted rows for all thirteen tables,
      and stored counts were unchanged.
  - **SQL checks (`sql/gold_reports.sql`, full):**
    - no grain, snapshot, workflow, duration, date-dimension, reconciliation or
      accounting discrepancy;
    - every summary-total difference 0;
    - activities: Silver 5000, Gold 5000, 5000 distinct IDs.

    The SQL was collected before the final full replay. That replay is verified by its
    notebook execution summary.
  - **Documentation:**
    - `README.md`: status, technology stack, medallion, Gold analytics (definitions and
      observed results), first demonstration, roadmap (T10 verified; GitHub Actions run
      and merge pending) and closing paragraph.
    - `docs/runbook.md`: scope, section 9 status and labels, observed results (9.15)
      and limitations (9.16), plus stale Gold references in sections 7.8, 8.8 and 8.16.
  - **Not verified live:**
    - exact mean approval durations (local expectations only);
    - a blocked or failed Gold attempt, and a second reporting date;
    - incremental processing, controlled publication and failure recovery;
    - scale, performance and production readiness.

- T9 merged through PR #14. `README.md`: status, technology stack, medallion,
  repository structure, testing, first demonstration and roadmap updated for T10 (Gold
  implemented and tested locally, Databricks run pending) and T9 (merged).
  `docs/runbook.md`: the scope lists T10, and section 8 records the merge.

- Recorded the owner's Databricks verification of T9 (Free Edition, serverless notebook
  compute, Serverless SQL Warehouse, catalog `workspace`, reporting date 2026-12-30). The
  owner executed it; this entry only documents it:
  - **Demo (`demo-live-001` → `workspace.silver`, Silver run
    `22df31f33ddc437a84a7974bac5c6b3d`, quality run
    `c06b11302ce04c47b6ae059038ba6a6e`):** reconciliation runs
    `c0ba7e4d00714c4b94dff81d21232d30` and `a53589c262d94465b9d78d864e3226f0`, both
    `COMPLETED` with zero findings; Silver and quality evidence passed; nine rules
    `SKIPPED` (demo mode).
  - **Full (`small-faulty-live-001` → `workspace.silver_small`, Silver run
    `0fc074fed978471e8ab0cf954fbae4a2`, quality run
    `994cd87615b14cefbc19cf3958ce505c`):** reconciliation runs
    `f6104076c7df4fcfb98fc8abd2730dc4` and `44b8f42a4e4f4b5f83141da8efd032a0`, both
    `COMPLETED`. Preflight and the Spark engine self-check passed; all four
    preconditions passed (alignment over four datasets, 1999 rows checked for one current
    record). Findings per attempt: `ARCHIVE_CONFLICT` DOC000014 (REC000014),
    `MISSING_DMS` DOC001001 (REC001001), `MISSING_RMS` DOC000010, `QUARANTINED_RMS`
    DOC000007 (REC000007, `INVALID_DATE`). 998 archive comparisons with 105 compatible
    EXPIRED/ARCHIVED, 848 documents requiring registration, 999 records, 1000 documents
    without version mismatch (DOC000002's gap is not one), 983 decisions without an
    invalid sequence, no quarantined DMS counterpart.
  - **Final SQL checks:** four completed attempts, none blocked or failed; 52 run-log
    rows; 0 demo findings and 8 stored full findings, each expected finding twice under
    two distinct run IDs; no duplicate within an attempt; no incomplete attempt; quality
    and Silver run linkage verified; both tables Delta. Earlier checks: 504 quality rows,
    1000 documents, 999 records, 2499 versions, 5000 activities, one quarantined record.
  - **Documentation:** `README.md` status, technology stack, medallion and
    reconciliation status, owner-verified results, missing versus quarantined
    counterparts, implementation decisions, first-demo progress, roadmap (T9 verified;
    GitHub Actions run and merge pending) and closing paragraph. `docs/runbook.md`
    section 8: status and labels, observed results, verification SQL, limitations and
    troubleshooting.
  - **Not verified live:** a blocked attempt, incremental reconciliation, concurrent
    runs, the scale profile, Gold and end-to-end publication.

- T8 merged through PR #13. `README.md`: status, technology stack, medallion and data
  quality status, the new Cross-System Reconciliation section, repository structure,
  test counts, first-demo progress and roadmap updated for T9 (implemented locally,
  Databricks verification pending). `docs/runbook.md`: the scope lists T9, section 7
  records the T8 merge, and 7.8 and 7.16 note that `04_reconcile` enforces the gate.

- Recorded the owner's Databricks verification of T8 (Free Edition, serverless notebook
  compute, Serverless Starter SQL Warehouse, catalog `workspace`, reporting date
  2026-12-30). The owner executed it; this entry only documents it:
  - **Failed first attempt, resolved:** the first demo attempt failed while creating
    `audit.data_quality_results` (`KeyError: 'double'`, see Fixed). After the corrected
    `quality_spark.py` and `quality_support.py` were re-imported, later runs confirmed
    table creation, DOUBLE measurements, the insert-only `MERGE`, the stored-row check
    and replay history.
  - **Demo (`demo-live-001` → `workspace.silver`, Silver run
    `22df31f33ddc437a84a7974bac5c6b3d`):** quality runs
    `c5da749debb54855a04538ee83e4eea8` and `c06b11302ce04c47b6ae059038ba6a6e`, each 126
    rows (63 PASS, 3 WARN, 60 SKIPPED, 0 FAIL, 0 NOT_EVALUATED), 37 blocking checks
    evaluated, none failed, gate PASS. Warnings: DOC001 inactive owner, DOC003 missing
    owner, owner completeness 0.75 against 0.98. 252 audit rows.
  - **Full (`small-faulty-live-001` → `workspace.silver_small`, Silver run
    `0fc074fed978471e8ab0cf954fbae4a2`):** quality runs
    `6c2f727888d749678c0ef53fc3682e8a` and `994cd87615b14cefbc19cf3958ce505c`, each 126
    rows (120 PASS, 5 WARN, 1 SKIPPED, 0 FAIL, 0 NOT_EVALUATED), 72 blocking checks
    evaluated, none failed, gate PASS. Warnings: DOC000005 inactive owner, DOC000006
    missing owner, VER0000005 version gap, REC000007 invalid dates, one collapsed
    duplicate activity. Owner completeness 0.999 and records rejection 0.001 pass; the
    other datasets had no rejected rows. 252 audit rows.
  - **Final SQL checks:** Delta table; four attempts and four passed gates; 504 rows; no
    duplicate `(run_id, dataset, rule_code)`; no `FAIL` or `NOT_EVALUATED`; original
    attempts preserved, replays under new run IDs with identical outcomes.
  - **Documentation:** `README.md` status, technology stack, medallion and data quality
    status, the Data Quality Checks and Gates results, first-demo progress, roadmap (T8
    verified; GitHub Actions run and merge pending) and closing paragraph.
    `docs/runbook.md` section 7: status and labels, the owner-completeness
    interpretation, why audit history grows on replay while Silver does not, the
    verification SQL (totals, attempts per batch, replay consistency), observed results,
    limitations and the resolved `KeyError` troubleshooting row.
  - **Not verified live:** a failing gate, incremental feeds, the scale profile,
    concurrent runs, downstream enforcement of the gate, reconciliation and Gold.

- T7 merged through PR #12. `README.md`: status, technology stack, medallion layer
  status, data quality status, repository structure, test counts, first-demo progress
  and roadmap updated for T8 (implemented locally, Databricks verification pending),
  plus a new Data Quality Checks and Gates section. `docs/runbook.md`: the scope lists
  T8, section 6 records the T7 merge, and the T5 status line records its merge (PR #10).

- T6 merged through PR #11. `README.md`: status, technology stack, medallion layer
  status, data quality status, repository structure, test counts, first-demo progress
  and roadmap updated for T7, plus a new Databricks Silver Layer section that explains
  how Bronze and Silver differ. `docs/runbook.md`: the scope lists T7 and section 5
  records the T6 merge. The T7 GitHub Actions run and merge are pending.
- Recorded the owner's Databricks verification of T7 (Free Edition, serverless notebook
  compute, Serverless Starter SQL Warehouse, catalog `workspace`, reporting date
  2026-12-30). The owner executed it; this entry only documents it:
  - **Setup:** `02_silver`, `silver_support.py` and `silver_spark.py` imported by hand
    next to the T6 sources. Demo Silver in `workspace.silver`, full Silver in
    `workspace.silver_small`, run log in `workspace.audit`.
  - **`demo-live-001`:** preflight and the Spark engine self-check passed. The first
    run accepted and inserted 2 / 3 / 4 = 9 rows with 0 duplicate, superseded or
    rejected, and 2 ownership warning rows. DOC001 `INACTIVE_OWNER`, DOC003
    `MISSING_OWNER`, DOC002 and DOC004 `VALID`: exactly two active ownership exceptions
    (DEP001 and DEP002). No quarantine rows. The replay left all 9 rows unchanged
    (0 inserted, 0 updated, 0 quarantined).
  - **`small-faulty-live-001`:** preflight and the engine self-check passed. 9,610
    received = 9,608 accepted + 1 duplicate + 0 superseded + 1 rejected, with 3 warning
    rows among the accepted. 9,608 inserted and 1 quarantine row.
  - **Transformation and quarantine:** REC000007 (DOC000007, RMS `records.jsonl` row
    264) quarantined with `INVALID_DATE` for `retention_end_date = 2027-02-30`, with its
    original JSON line kept and no accepted copy. Activity details flattened into
    `previous_status`, `new_status` and `comments`.
  - **Deduplication:** ACT0000001 kept once; 5,000 activities, 5,000 distinct IDs.
  - **Ownership classification:** `VALID` 998, `INACTIVE_OWNER` 1 (DOC000005),
    `MISSING_OWNER` 1 (DOC000006).
  - **Version validation:** DOC000002 has versions 1, 3 and 4; version 3 has
    `VERSION_GAP`; only version 4 has `is_latest_version = true`.
  - **Replay:** all 9,608 rows unchanged, 0 inserted, 0 updated, 0 quarantine rows
    added. Seven Silver tables present, with Delta format confirmed for
    `documents`; the demo schema still held its 4 documents.
  - **Not verified live:** interruption recovery, the scale profile, quality gates,
    reconciliation and Gold.
- `README.md`: T5 marked completed and merged (PR #10). T6 marked current. Added a
  Databricks Bronze Layer section, and updated the notebooks in the repository structure
  and the test counts.
- `docs/runbook.md`: the scope now lists T6. Section 4.11 is no longer marked as a
  future step and points to the upload procedure in 5.5.
- Recorded the owner's Databricks verification of T6 (Free Edition, serverless notebook
  compute, Serverless Starter SQL Warehouse 2X-Small, catalog `workspace`). The owner
  executed it; this entry only documents it:
  - **Setup:** schemas `workspace.bronze`, `workspace.audit` and `workspace.landing` and
    the managed volume `workspace.landing.batches_volume` were created. Access was
    checked with `access-check.txt`, `LIST` and `read_files`. Both batches were uploaded
    by hand with `manifest.json` last, and the four notebook sources were imported
    manually into one workspace folder.
  - **`demo-live-001`:** preflight passed. The first run inserted 2 / 3 / 4 rows
    (`PASS`, `FIRST_LOAD`), and an identical replay inserted 0 (`REPLAY_SKIPPED`).
  - **`small-faulty-live-001`:** all six datasets passed preflight. The first run
    inserted 10 / 100 / 1,000 / 2,499 / 1,000 / 5,001 = 9,610 rows, and an identical
    replay inserted 0.
  - **SQL checks:** six Bronze tables and `audit.bronze_deliveries`, 9,619 Bronze rows
    in total, demo rows intact, and 18 delivery events (9 `STARTED`, 9 `COMPLETED`) with
    completed counts equal to the manifests. `DESCRIBE DETAIL` showed Delta format for
    `bronze.documents`.
  - **Faults preserved unchanged** for later layers: the duplicate `ACT0000001`, the date
    `2027-02-30` on `DOC000007`, no registration for `DOC000010`, the orphan
    `REC001001`/`DOC001001`, the archive conflict on `DOC000014`, the version gap on
    `DOC000002`, and the nested details in `_raw_payload`.
- `README.md`: status, technology stack, medallion layer status, Bronze results,
  first-demo progress and roadmap updated with the owner-verified results. Silver, Gold
  and T7–T14 stay planned.
- `docs/runbook.md` section 5:
  - **Evidence labels:** each result is marked owner-verified, local test or suggested.
  - **Setup as actually run:** environment, volume access check with `LIST` and
    `read_files`, manual notebook import (Git folder now an unverified alternative),
    exact widget values.
  - **5.11 verification SQL:** table existence, batch counts with totals, audit
    history, and each preserved fault, including a batch-scoped anti-join for orphans.
  - **New sections:** 5.13 owner-verified results, and 5.14 limitations and unverified
    scenarios. Troubleshooting moves to 5.15.

- Recorded the owner's live T5 results in `README.md` and `docs/runbook.md` (sections 2.7,
  4.1, 4.9 and 4.10):
  - **`document_management_small_db`:** created separately, with the demo database
    preserved. The faulty small load committed, and a repeated dry run reported 0
    inserts and 0 conflicts.
  - **Demo batch `demo-live-001`:**
    - 2 / 3 / 4 records; all three files verified.
    - A duplicate batch ID and a corrupted CSV copy were rejected, and the original
      stayed intact.
  - **Full batch `small-faulty-live-001`:**
    - 10 / 100 / 1,000 / 2,499 / 1,000 / 5,001 records, 9,610 in total.
    - All six files verified, with checksums and counts matching.
    - RMS took 10 pages of 100 records with 0 retries, using MySQL chunk size 500.
    - RMS/DMS overlap was 99.9%, consistent with the injected faults.
  - **Final checks:** 593 tests passed in 18.62 s with none skipped; Ruff, the format
    check (57 files) and `pip check` passed.

  T5 implementation and local verification are marked complete; GitHub Actions and the
  merge remain pending. No scale extraction or Databricks step was performed (T5).
- Updated the T4 health test for the new `/health` body (`profile` and `variant` are
  null for a fixture without identity).
- Documented source-profile verification, the new `/health` body and the `003` identity
  check in `README.md` and `docs/runbook.md` (sections 2.6.1, 3.4, 4.3, 4.7, 4.8, 4.9
  and 4.12) (T5).
- Documented the isolated small-profile database (T5):
  - `README.md`: the configuration table, the loader and the extraction sections.
  - `docs/runbook.md` 2.6.1: `CREATE DATABASE`, minimum grants, DDL and loading steps.
  - `docs/runbook.md` 4.9: the positive live full-extraction steps.
- Added a Data Extraction section to `README.md` and section 4 to `docs/runbook.md`
  (source mapping, prerequisites, commands, batch layout, manifest format,
  verification, failure handling, tests, owner live-verification steps, the future
  manual Databricks transfer with the manifest uploaded last, and troubleshooting).
  Updated the technology stack, repository structure, testing notes, first-demo status
  and roadmap: T4 completed and merged through PR #9, T5 current with live extraction,
  CI and merge pending (T5).
- Recorded the owner's live Uvicorn verification of the RMS API in `README.md` and
  `docs/runbook.md` sections 3.8 and 3.9:
  - small clean: health 200; docs pages reachable; 1,000 unique records over 10 stable
    pages ending with `next_page: null`; lookup 200, invalid page 422, unknown
    document 404; 298 records for calendar year 2025.
  - small faulty: `2027-02-30` preserved for DOC000007; DOC000010 404; orphan DOC001001
    200; DOC000014 `ARCHIVED`; total 1,000.

  T4 implementation and local verification are marked complete; GitHub CI and the merge
  remain pending (T4).
- Added an RMS Mock API section to `README.md` and section 3 to `docs/runbook.md` (start
  and stop, fixture selection, endpoints, pagination and filter examples, source-value
  handling, tests, the live-server check, observed results and troubleshooting). Updated
  the technology stack, repository structure and roadmap: T3 completed and merged
  through PR #8, T4 current (T4).
- Updated `README.md` with a Synthetic Data Generator section, the technology stack,
  repository structure and roadmap (T2 completed and merged through PR #7). T3
  implementation and local verification are marked complete; GitHub CI and the merge
  remain pending.
  Added section 2 to `docs/runbook.md` for generation, determinism checks, faults, MySQL
  loading, observed local results, limitations and troubleshooting, and updated the T2
  status lines (T3).
- Rewrote `README.md` as public project documentation: business problem, source
  systems, target architecture, technology stack, medallion layers, data quality
  approach, repository structure, setup, planned first demo and roadmap (T1.3).
- Added local configuration and validation instructions to `README.md`, updated the
  repository structure and marked T1.3 complete (T1.4).
- Wrapped two long lines in `config/settings.py` to meet the 88-character limit. Behavior
  is unchanged (T1.5).
- Added a testing and code quality section to `README.md`, updated the technology stack,
  repository structure and roadmap, and marked T1.4 complete (T1.5).
- Added a CI status badge and a Continuous Integration section to `README.md`, updated
  the technology stack, repository structure and roadmap, and marked T1.5 complete (T1.6).
- Registered the `mysql_integration` pytest marker in `pyproject.toml` (T2).
- Added a DMS MySQL Schema section to `README.md` (tables, relationship, privileges,
  execution order, CLI and SQLTools steps, schema inspection, safe reruns, drift
  detection, integration tests and UTC convention), updated the technology stack,
  repository structure, testing section and roadmap, and marked T1.6 complete (T2).
- Updated `README.md` with the actual T2 results: technology stack, DMS MySQL Schema
  status, rerun evidence (empty tables only), integration test results and the
  1216/1452 note, a link to the runbook, and the roadmap. T2 implementation and local
  verification are marked complete; GitHub CI and the merge remain pending (T2).

### Fixed

- `notebooks/quality_spark.py` (T8): the first live `03_quality` run on Databricks
  failed in the results write with `KeyError: 'double'`. `write_results` used the
  `ensure_table` inherited from the T7 `SparkSilverStore`, whose schema builder uses the
  Silver type map without `double`, while `data_quality_results` has two DOUBLE columns.
  `SparkQualityStore` now creates its table with the T8 type map (same default writer
  mode, never an overwrite); T6 and T7 code is unchanged. `quality_support.py` now
  records `measured_value` as a Python `float`, because Spark's DOUBLE refuses `int`.
  Nothing was written by the failed attempt. Added
  `tests/unit/test_quality_spark_write.py` (7 tests): the real `quality_spark` write
  path against a minimal pyspark stand-in that verifies value types, covering table
  creation, an existing table, the insert-only `MERGE`, the stored-row check, replay
  under a new run ID, history preservation and nullable doubles. Confirmed on
  Databricks by the owner after the corrected modules were re-imported.

- `test_version_for_missing_document_rejected` now accepts both MySQL foreign key errors
  for a missing parent row: 1452 (`ER_NO_REFERENCED_ROW_2`, detailed message) and 1216
  (`ER_NO_REFERENCED_ROW`, generic message, observed on MySQL 8.0.46). It requires an
  `IntegrityError` with SQLSTATE 23000, checks the constraint name when the message
  includes it, and for 1216 checks that the parent is absent and that the foreign key
  metadata matches the contract. Other errors still fail the test (T2).
- `RECORDS_API_URL` validation now requires a hostname and rejects explicit ports that
  are non-numeric, empty, zero, negative or above 65535, as well as malformed URLs.
  Previously only the network-location part was checked, so `http://:8000` and
  `http://127.0.0.1:99999` were accepted. Error messages no longer include the URL,
  because it could embed credentials (T1.5).
