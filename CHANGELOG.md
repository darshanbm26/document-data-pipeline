# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
No versions have been released yet.

## [Unreleased]

### Added

- `docs/runbook.md` (architecture section 23) for the DMS MySQL schema: prerequisites,
  configuration, execution order, MySQL CLI and SQLTools steps, schema verification,
  integration tests, transaction rollback, idempotency checks, observed results,
  troubleshooting for errors 1216 and 1452 and other MySQL errors, and safe recovery.
  Records the owner's local results on MySQL 8.0.46: both tables created, schema check
  passed, 39 of 39 integration tests passed after the test correction, zero rows left
  after rollback, and a second DDL run with note 1050, exit code 0 and identical
  verification output. Repeated initialization was verified against empty tables only;
  preservation of existing rows is not yet verified (T2).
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
