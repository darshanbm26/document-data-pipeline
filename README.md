# Enterprise Document and Records Management Data Pipeline

[![CI](https://github.com/darshanbm26/document-data-pipeline/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/darshanbm26/document-data-pipeline/actions/workflows/ci.yml)

An end-to-end data engineering project that integrates, validates, reconciles and
reports on document metadata from four simulated enterprise systems. The pipeline
runs local extraction on WSL and processes data through Bronze, Silver and Gold
Delta Lake layers on Databricks.

> **Status: under development.** The environment and individual tools have been
> verified. The end-to-end pipeline has not been built yet. See the
> [Project Roadmap](#project-roadmap) for progress.

## Business Problem

Aarohan Insurance is a fictional insurance company. Its policy and operational
documents are spread across separate systems for employees, documents, records
retention and approval workflows. No single system shows whether a document is
owned, registered and approved correctly, so operations analysts cannot easily
answer basic governance questions.

The pipeline targets these operational challenges:

- **Documents without active owners:** documents whose owner is missing, unknown
  or no longer an active employee (resigned or terminated).
- **Missing records:** active, archived or expired documents with no registration
  in the records management system, and records that have no matching document.
- **Inconsistent document information:** the document and records systems disagree
  about the same document. Both values are kept and the issue is reported, and
  neither source is changed.
- **Document version mismatches:** a document's current version differs from the
  highest valid version in its history, or the version history has gaps.
- **Delayed approvals:** workflow attempts that were submitted but never got a final
  decision, and approval time for completed workflows.
- **Lifecycle and archival inconsistencies:** for example, a document that is active
  in the document system but archived in the records system. An expired document
  that is archived is treated as compatible.

The project reports issues for human review. It never changes source system records
to resolve disagreements.

## Project Objectives

- Integrate six datasets from four source systems that use different delivery formats.
- Automate ingestion from CSV files, a MySQL database, a paginated REST API and JSON Lines files.
- Validate source data against defined contracts and quarantine invalid rows with reason codes.
- Identify ownership, versioning, workflow and lifecycle inconsistencies.
- Reconcile document information with records information across systems.
- Produce reliable, analysis-ready Gold datasets at clearly defined grains.
- Support repeatable, idempotent and incremental processing with auditable runs.

## Source Systems

| Source system | Full system name | Source format | Dataset name | Business purpose |
|---|---|---|---|---|
| EMS | Employee Management System | Daily CSV | `departments` | Organizational units, business units and department heads |
| EMS | Employee Management System | Daily CSV | `employees` | Employee details, department and employment status |
| DMS | Document Management System | MySQL database | `documents` | Current document metadata, owner, lifecycle status and expiry |
| DMS | Document Management System | MySQL database | `document_versions` | Version history of each document |
| RMS | Records Management System | Paginated REST API | `records` | Record registration, classification, retention, archive status and legal hold |
| WMS | Workflow Management System | JSON Lines | `document_activities` | Document workflow events such as submissions and approvals |

Full field contracts are in [section 3 of the architecture](docs/ARCHITECTURE.md#3-source-contracts).

## System Architecture

Target architecture. Components are planned unless the
[roadmap](#project-roadmap) marks them complete.

```mermaid
flowchart LR
    subgraph LOCAL["Local WSL environment"]
        GEN["Synthetic data generator"]
        EMS["EMS: CSV files<br/>departments, employees"]
        DMS["DMS: MySQL database<br/>documents, document_versions"]
        RMS["RMS: FastAPI REST API<br/>records"]
        WMS["WMS: JSON Lines files<br/>document_activities"]
        EXT["Python extraction"]
        BATCH["Batch files and manifest<br/>data/extracted/batch_id/"]
        GEN --> EMS
        GEN --> DMS
        GEN --> RMS
        GEN --> WMS
        EMS --> EXT
        DMS --> EXT
        RMS --> EXT
        WMS --> EXT
        EXT --> BATCH
    end

    BATCH -. "Manual upload" .-> VOL

    subgraph CLOUD["Databricks"]
        VOL["Databricks volume<br/>batches/batch_id/"]
        BRONZE["Bronze Delta tables"]
        SILVER["Silver Delta tables"]
        DQ["Data quality checks<br/>and quarantine"]
        REC["Reconciliation"]
        GOLD["Gold analytical tables"]
        AUDIT["Audit and monitoring"]
        VOL --> BRONZE
        BRONZE --> SILVER
        SILVER --> DQ
        SILVER --> REC
        DQ --> GOLD
        REC --> GOLD
        BRONZE -.-> AUDIT
        SILVER -.-> AUDIT
        GOLD -.-> AUDIT
    end
```

Databricks cannot reach services on the WSL machine. Batch files cross from WSL to
Databricks only by manual upload to a Databricks volume, and file counts and
checksums are verified against the manifest after transfer.

## Technology Stack

| Technology | Purpose | Execution environment | Status |
|---|---|---|---|
| Python 3.12 | Generation, extraction, API and tests | Local WSL | Installed |
| SQL | MySQL DDL and queries, Databricks reporting and reconciliation | Local WSL and Databricks | MySQL DDL and verification queries verified locally on MySQL 8.0.46 (T2) |
| Pandas | CSV processing and tabular transformations | Local WSL | Installed; used in generator tests to read CSV fixtures (T3) |
| NumPy | Seeded numeric generation | Local WSL | Used for profile-wide allocations in the generator (T3) |
| Faker | Deterministic synthetic data generation | Local WSL | Seeded `en_IN` employee names in the generator (T3) |
| MySQL 8.0 | DMS source database | Local WSL | DMS schema created and verified (8.0.46) |
| MySQL Connector/Python | MySQL connectivity from Python | Local WSL | Used by the integration tests and the DMS fixture loader; demo load verified locally (T3) |
| SQLAlchemy | Database access layer for MySQL extraction | Local WSL | Installed |
| FastAPI | Mock RMS REST API | Local WSL | RMS mock API implemented and verified locally (T4) |
| Uvicorn, Pydantic | API server and response models | Local WSL | Used by the RMS API; live Uvicorn run verified on WSL (T4) |
| Requests | Paginated API extraction | Local WSL | Installed |
| PyArrow | Parquet export of database extracts | Local WSL | Installed, smoke-tested |
| python-dotenv | Loading local configuration from an ignored `.env` file | Local WSL | Installed |
| PySpark | Distributed processing of Bronze, Silver and Gold | Databricks | Smoke-tested |
| Databricks | Cloud compute, volumes and managed tables | Databricks | Smoke-tested |
| Delta Lake | Bronze, Silver, Gold and audit tables | Databricks | Smoke-tested |
| Pytest | Automated unit tests and opt-in MySQL integration tests | Local WSL | 289 unit tests; 39 opt-in MySQL integration tests (229 passed locally with them enabled in T3) |
| HTTPX | API tests through FastAPI's test client | Local WSL | Used by the RMS API tests (T4) |
| Ruff | Linting and format checks | Local WSL | Configured in `pyproject.toml` |
| Git and GitHub | Version control, feature branches and pull requests | Local WSL and GitHub | In use |
| GitHub Actions | Pull request lint, format and test automation | GitHub | In use for pull requests and pushes to `main` |

"Smoke-tested" means the tool itself was checked on its own. No pipeline stage uses
it yet.

## Medallion Architecture

| Layer | Responsibility | Example output |
|---|---|---|
| Bronze | Keeps original source values for all six datasets. Adds `_batch_id`, `_source_system`, `_source_file`, `_ingestion_timestamp` and a stable source row position. Skips identical deliveries on replay. | `bronze.documents` with raw DMS rows and batch metadata |
| Silver | Trims and standardizes values, parses dates, flattens event details, deduplicates, validates, flags business exceptions and reconciles systems. | `silver.documents` with `owner_flag`, `silver.quarantine_records`, `silver.reconciliation_results` |
| Gold | Builds dimensions, facts and reporting summaries per reporting date. | `ownership_summary`, `reconciliation_summary`, `workflow_summary`, `fact_document_snapshot` |

Schema names follow the default layout (`bronze`, `silver`, `gold`, `audit`) and are
configurable.

## Data Quality and Reconciliation

Planned approach. Detailed rules are in sections 5, 18, 19 and 20 of the
[architecture](docs/ARCHITECTURE.md).

The pipeline separates **invalid source data** from **valid records that contain business
exceptions**:

| Category | Examples | Handling |
|---|---|---|
| Invalid source data | Missing primary ID, invalid mandatory date, negative file size, version or retention period that is not positive, expiry before creation | Rejected to `silver.quarantine_records` with the original row, run ID and reason codes |
| Business exception | Missing owner, unknown owner, inactive owner, missing registration, archive conflict | Row kept in Silver, flagged and reported in Gold |

- **Missing identifiers:** rows without a primary ID are rejected. When business IDs are
  missing, the source row position identifies the row.
- **Duplicate records:** exact duplicates are collapsed, and conflicting ties are quarantined.
  The latest current row is chosen by source update time. Genuine versions and distinct
  events are kept.
- **Invalid values:** known status spellings are mapped. Unknown Boolean values, inverted
  date ranges and ambiguous dates are rejected.
- **Referential integrity:** references between systems are checked in the pipeline. MySQL
  enforces the foreign key between `document_versions` and `documents` and uniqueness on
  `(document_id, version_number)`.
- **Inactive and missing owners:** `owner_flag` is `MISSING_OWNER` (null), `INVALID_OWNER`
  (unknown employee), `INACTIVE_OWNER` (known inactive employee) or `VALID`.
- **Version mismatches:** `current_version` is compared with the maximum valid version, and
  gaps are detected (`VERSION_MISMATCH`).
- **Cross-system reconciliation:** documents and records are compared with a full outer join
  on `document_id`. Rules include `MISSING_RMS`, `MISSING_DMS`, `ARCHIVE_CONFLICT` and
  `INVALID_SEQUENCE` (approval without submission in the same workflow).
- **Quarantine:** rejected rows are stored with their payload and reasons, never dropped silently.
- **Auditability:** run state, counts, checksums and sanitized errors go to `audit.ingestion_audit`.
  Rule outcomes go to `audit.data_quality_results`.
- **Record count validation:** every input row falls into exactly one category:
  `received = accepted + duplicate + superseded + rejected`. Publication is blocked when
  counts don't add up, a feed is missing, Silver has duplicate keys or rejections exceed
  5% per source (a project assumption).
- **Idempotency:** immutable batch IDs and manifest checksums make replays safe. Replaying an
  identical batch skips the load, and changed content under an existing batch ID is rejected.
  Incremental loads use watermarks with an overlap window and `MERGE` by business key.

## Repository Structure

### Current

```text
document-data-pipeline/
├── api/
│   ├── __main__.py            # python -m api: Uvicorn on 127.0.0.1:8000
│   ├── main.py                # FastAPI application factory and endpoints
│   ├── models.py              # RMS record contract, query parameters, responses
│   ├── repository.py          # Load once, validate, sort and page the snapshot
│   └── settings.py            # RMS_PROFILE / RMS_VARIANT / RMS_DATA_DIR allowlist
├── .github/
│   └── workflows/
│       └── ci.yml             # GitHub Actions CI: lint, format check and unit tests
├── config/
│   ├── __init__.py
│   └── settings.py            # Non-secret defaults, environment parsing and validation
├── data_generator/
│   ├── __main__.py, cli.py    # python -m data_generator (generation only)
│   ├── profiles.py            # demo, small and scale volumes; seed and date defaults
│   ├── ems.py, dms.py, rms.py, wms.py  # one module per source system
│   ├── demo.py                # section 9 fixture and its expected results
│   ├── generator.py           # chunked orchestration, validation and summary
│   ├── validation.py          # clean fixture checks before faults are injected
│   ├── faults.py              # fault injection and expected-errors manifest
│   ├── writer.py, common.py   # stable CSV/JSON Lines output; seeds, IDs and dates
│   └── mysql_loader.py        # explicit, transactional DMS load into MySQL
├── database/
│   ├── 001_create_documents.sql          # DMS documents table (run first)
│   ├── 002_create_document_versions.sql  # DMS document_versions table (run second)
│   └── 003_verify_schema.sql             # Read-only schema and drift checks (run third)
├── docs/
│   ├── ARCHITECTURE.md        # Design v2 project specification
│   └── runbook.md             # Setup, verification, recovery and observed results
├── tests/
│   ├── integration/
│   │   └── test_mysql_schema.py  # Opt-in MySQL schema and constraint tests
│   └── unit/
│       ├── conftest.py, fixture_reader.py  # Shared generated fixtures and file readers
│       ├── test_settings.py   # Unit tests for config/settings.py
│       ├── test_generator_demo.py, test_generator_small.py
│       ├── test_generator_determinism.py, test_fault_injection.py
│       ├── test_mysql_loader.py, test_data_generator_cli.py
│       └── test_rms_api.py, test_rms_api_settings.py  # RMS API (TestClient)
├── .env.example               # Secret-free configuration template
├── .gitignore                 # Excludes .venv, credentials, generated data, local settings
├── CHANGELOG.md               # Notable repository changes
├── CLAUDE.md                  # Development instructions for Claude Code sessions
├── LICENSE                    # MIT License
├── pyproject.toml             # pytest and Ruff configuration (not dependencies)
├── README.md                  # Project overview (this file)
├── requirements.txt           # Direct Python dependencies
└── requirements-lock.txt      # Pinned dependency versions for reproducible setup
```

### Planned

Planned paths and contents. Each new directory will be created with its first useful file.

| Path | Planned contents |
|---|---|
| `docs/` | Data dictionary and demo evidence (in addition to the architecture and runbook) |
| `ingestion/` | MySQL, API, CSV and JSON readers and the manifest writer |
| `notebooks/` | Numbered Databricks Python notebook sources |
| `sql/` | Reporting and reconciliation queries |
| `tests/` | More unit tests and small synthetic fixtures as components are built |
| `data/extracted/` | Batch exports (ignored by Git). `data/generated/` is already used by the generator and is also ignored |

## Getting Started

These steps set up the current repository: the Python environment, dependencies and
local configuration.

### Prerequisites

- Linux or Windows with WSL 2 (developed on Ubuntu 24.04)
- Python 3.12 with the `venv` module
- Git

Later stages will also need MySQL 8.0 and a Databricks workspace (developed on
Databricks Free Edition).

### Setup

```bash
# Clone the repository
git clone https://github.com/darshanbm26/document-data-pipeline.git

# Navigate to the repository
cd document-data-pipeline

# Create a project-local virtual environment
python3.12 -m venv .venv

# Activate the virtual environment
source .venv/bin/activate

# Install the locked dependency versions
pip install -r requirements-lock.txt

# Verify dependency consistency
pip check
pip freeze | diff - requirements-lock.txt && echo "Environment matches lock file"
```

### Local configuration

Settings are read from environment variables, with an optional private `.env` file in
the project root. [`.env.example`](.env.example) documents every variable using safe
example values and a blank password. It is the template to copy, and it is the only
environment file tracked by Git.

| Variable | Purpose | Default | Required |
|---|---|---|---|
| `MYSQL_HOST` | DMS MySQL host | `127.0.0.1` | No |
| `MYSQL_PORT` | DMS MySQL port (1–65535) | `3306` | No |
| `MYSQL_DATABASE` | DMS database name | `document_management_db` | No |
| `MYSQL_USER` | MySQL development user | `pipeline_user` | No |
| `MYSQL_PASSWORD` | MySQL password | none | Yes, for database access |
| `RECORDS_API_URL` | Base URL of the local RMS mock API | `http://127.0.0.1:8000` | No |

Create the private `.env` without overwriting an existing one, and restrict its permissions:

```bash
[ -e .env ] || cp .env.example .env
chmod 600 .env
```

Open `.env` in an editor and set `MYSQL_PASSWORD`. Don't use `echo` or pass the password
as a command argument, because that leaves it in shell history. Variables already set in
the operating system environment take precedence over values in `.env`.

Validate the configuration from the project root. No database or network connection is made:

```bash
python -m config.settings
```

The command prints the resolved settings with the password masked, or exits with status 1
and names the missing or invalid key. `.env` is ignored by Git and must never be committed.

Database setup is described in [DMS MySQL Schema](#dms-mysql-schema). Instructions for
data generation, source extraction and Databricks will be added as each part is built.

## DMS MySQL Schema

**Status: implemented and verified locally on MySQL 8.0.46 (T2).** Both tables were
created, the schema check passed, all 39 integration tests passed, and a second run of
the DDL succeeded with an identical schema. T2 was merged through pull request #7. Full
commands, observed results and recovery steps are in the [runbook](docs/runbook.md).

The Document Management System (DMS) is simulated by two tables in the existing local
database `document_management_db`:

| Table | One row represents | Primary key |
|---|---|---|
| `documents` | One current document: name, type, department, optional owner, lifecycle status, current version, expiry, file format and size | `document_id` |
| `document_versions` | One historical version of a document: version number, who modified it, when, size and an optional change description | `version_id` |

**Relationship:** one document has many versions (one-to-many). The foreign key
`fk_document_versions_document_id` requires every version to reference an existing
document. It uses `RESTRICT`, so a document that still has versions can't be deleted and
version history is never removed by cascade. The unique constraint
`uq_document_versions_document_id_version_number` allows each version number only once per
document; other documents can reuse it.

**Enforced in MySQL:** the primary keys, the foreign key, the unique version pair, positive
`current_version` and `version_number`, and non-negative `file_size_kb` in both tables.
The composite indexes `(updated_date, document_id)` and `(modified_date, version_id)`
support ordered incremental extraction.

**Deliberately not enforced in MySQL:** links to EMS departments and employees, status
values, expiry after creation, and gap-free versions. These cross systems or are business
rules, so the pipeline checks and reports them instead (architecture sections 5 and 18).
`owner_id`, `expiry_date` and `change_description` are optional.

**UTC timestamps:** `created_date`, `updated_date` and `modified_date` are `DATETIME(6)`
(microsecond precision, no time zone). By project convention every stored value is UTC.
Convert to UTC before writing and treat values as UTC when reading. `DATETIME` never
shifts with the session time zone, unlike `TIMESTAMP`.

### Required privileges

The scripts create no database, user or grant. `pipeline_user` needs these privileges on
`document_management_db`:

| Privilege | Needed for |
|---|---|
| `CREATE` | Creating the two tables and their indexes |
| `REFERENCES` | Creating the foreign key |
| `SELECT` | Verification queries and integration tests |
| `INSERT` | Integration tests only. Their rows are always rolled back |

`DROP` is not needed: nothing in this project drops or empties a table.

### Execution order

Run the scripts in this order, against `document_management_db`:

1. `database/001_create_documents.sql`
2. `database/002_create_document_versions.sql`: needs `documents` for the foreign key
3. `database/003_verify_schema.sql`: read-only, checks the result

**With the MySQL CLI**, from the project root. `-p` without a value makes `mysql` prompt
for the password, so it never appears in the command line or shell history:

```bash
mysql -h 127.0.0.1 -P 3306 -u pipeline_user -p --show-warnings \
  document_management_db < database/001_create_documents.sql

mysql -h 127.0.0.1 -P 3306 -u pipeline_user -p --show-warnings \
  document_management_db < database/002_create_document_versions.sql

mysql -h 127.0.0.1 -P 3306 -u pipeline_user -p --table \
  document_management_db < database/003_verify_schema.sql
```

Never pass the password as `-pPASSWORD` or `--password=...`.

**With VS Code SQLTools:** use a connection to `127.0.0.1:3306`, database
`document_management_db`, user `pipeline_user`, with the password set to be asked on
connect rather than saved. Open each script in order and run the whole file on the active
connection. Each result set of `003_verify_schema.sql` opens in its own results tab.
SQLTools session files (`*.session.sql`) are ignored by Git.

### Inspecting the schema

`003_verify_schema.sql` only reads: it contains `SELECT` and `SHOW` statements only. Each
section returns a status column:

| Section | Checks |
|---|---|
| 1 | Current database, MySQL version and connected user |
| 2 | Both tables exist (`FOUND` or `MISSING`) |
| 3 | InnoDB engine, utf8mb4 character set and `utf8mb4_0900_ai_ci` collation |
| 4 | Column names, order, types, lengths, datetime precision, nullability and collation |
| 5 | Primary keys, unique version pair and extraction indexes, with column order |
| 6 | Foreign key target and `RESTRICT` delete and update rules |
| 7 | CHECK constraint expressions and enforcement |
| 8 | Number of columns, indexes, foreign keys and checks per table |
| 9 | `SHOW CREATE TABLE` and exact `COUNT(*)` row counts |

Every row should show `OK` or `FOUND`. If section 2 shows `MISSING`, stop after section 8:
section 9 queries the tables directly and would fail.

### Rerunning safely and schema drift

The DDL uses `CREATE TABLE IF NOT EXISTS`. Rerunning it against existing tables changes
nothing, keeps every row, and only prints note 1050 ("Table already exists"). The scripts
contain no `DROP`, `TRUNCATE` or reset logic.

`IF NOT EXISTS` does not check whether an existing table matches the script. A table
created earlier with a different definition would be kept as it is. That is **schema
drift**, and it is detected in two ways:

- `003_verify_schema.sql` labels each column, index and constraint `OK`, `DRIFT` or
  `UNEXPECTED ...`, and compares object counts to find missing ones.
- The integration tests compare the live `information_schema` metadata with the expected
  contract. Each difference is reported with the table and the column, index or
  constraint it affects.

Run both after every first setup and every rerun.

**Verified so far:**

- **Empty tables (T2):** a second run of both scripts printed note 1050 for each table,
  both exit codes were 0, and the schema check output was identical to the first run.
- **Populated `documents` table (T3):** after the demo fixture was loaded (4 documents),
  both scripts were run again. Each printed note 1050 and exited with 0, and all four
  documents were preserved unchanged.
- **Not yet verified:** `document_versions` was still empty in that rerun (the demo has
  no versions), so preserving existing version rows has not been shown.

If drift is found, nothing is repaired
automatically: review it and make a deliberate change by hand. Never drop or recreate a
populated table to fix it. If `documents` exists with an incompatible definition,
`002_create_document_versions.sql` can fail while creating the foreign key. That error is
intended and should be fixed the same way.

### MySQL integration tests

`tests/integration/test_mysql_schema.py` checks the schema and proves the constraints
work: valid rows are accepted, and duplicate keys, duplicate version pairs, missing parent
documents, non-positive versions and negative sizes are rejected with the expected MySQL
error and constraint name. For a missing parent document MySQL may return either 1452
(detailed message with the constraint name) or 1216 (generic message). MySQL 8.0.46 returned
1216 here, and the test accepts both under strict conditions (see the
[runbook](docs/runbook.md#111-troubleshooting)).

They are **opt-in**. Without `RUN_MYSQL_INTEGRATION=1` they are reported as skipped, so the
default `pytest` run and CI need no database or credentials. To run them after executing
the three scripts:

```bash
RUN_MYSQL_INTEGRATION=1 python -m pytest -m mysql_integration -v
```

Observed locally: 39 passed in 2.38 s after the first DDL run and 39 passed in 2.82 s
after the second. Afterwards both tables contained zero rows, confirming the rollback.

Connection settings come from `config.settings` (environment variables and the private
`.env`). The tests refuse to run unless the host is a loopback address (`127.0.0.1`,
`localhost` or `::1`) and the database is `document_management_db`. Write tests only run
after the schema check finds no drift.

**Transactional cleanup:** each write test opens its own connection with autocommit
disabled and starts an explicit transaction. It inserts synthetic rows whose IDs start with
`IT` and end in a random suffix, then always rolls back in a `finally` block. Nothing is
committed, and no `DELETE`, `TRUNCATE`, `DROP` or DDL is run. One test confirms from a
separate connection that rolled-back rows are gone. The tests don't assume the tables are
empty, so they keep working after the generator loads data (T3).

## Synthetic Data Generator

**Status (T3): completed and merged through pull request #8.** Verified on local WSL:

- All three profiles were generated. The full clean scale profile (955,050 rows, 244 MB)
  was generated twice with identical output, in about 38 s each.
- The demo fixture was loaded into MySQL, and a repeated load changed nothing.
- The small profile passed clean and faulty dry runs.

Scale data was not loaded into MySQL, and nothing has run on Databricks. Commands,
verification steps and observed results are in the
[runbook](docs/runbook.md#2-synthetic-data-generator-t3).

`data_generator/` creates deterministic, linked, synthetic source fixtures for all four
source systems. Generation needs no database, network or credentials.

| Profile | departments | employees | documents | document_versions | records | document_activities |
|---|---:|---:|---:|---:|---:|---:|
| `demo` | 2 | 3 | 4 | - | - | - |
| `small` | 10 | 100 | 1,000 | 2,500 | 1,000 | 5,000 |
| `scale` | 50 | 5,000 | 100,000 | 250,000 | 100,000 | 500,000 |

Counts are exact for the clean fixture, before fault injection. The `demo` profile is the
section 9 acceptance fixture, row for row, with its expected owner flags stored separately.

```bash
python -m data_generator --profile demo
python -m data_generator --profile small
python -m data_generator --profile small --inject-faults
python -m data_generator --profile scale --chunk-size 1000
```

Options: `--seed` (default 42), `--reference-date` (default 2026-12-30, UTC; every
generated event is earlier), `--output-dir` (default `data/generated`), `--chunk-size`
(default 1000 documents) and `--inject-faults` (small and scale only).

**Output** goes to `data/generated/<profile>/`, which Git ignores:

```text
data/generated/small/
├── clean/                  # valid linked source fixtures
│   ├── ems/departments.csv, employees.csv
│   ├── dms/documents.jsonl, document_versions.jsonl
│   ├── rms/records.jsonl                 # served by the RMS mock API (T4)
│   └── wms/document_activities.jsonl     # nested details kept nested
├── faulty/                 # copy of clean/ with known faults (--inject-faults)
├── test_extracts/          # rows MySQL would reject; never loaded
├── expected/               # expected answers, kept apart from every source folder
└── generation_summary.json # parameters, row counts and SHA-256 of every file
```

An existing profile folder is never overwritten. Files are written to a temporary folder
and renamed only when generation and validation succeed.

**Determinism:** the same profile, seed and reference date produce byte-identical files,
whatever the chunk size. NumPy draws the profile-wide allocations (statuses, version and
activity counts), each document has its own seeded random stream, Faker is seeded, IDs
are sequential and zero-padded, and no value depends on the system clock.

**Faults** (`--inject-faults`) each hit a different ACTIVE document and are listed in
`expected/expected_errors.json` with dataset, affected ID, document ID, expected rule,
expected outcome, and clean and injected values:

| Fault | Expected rule | Expected outcome |
|---|---|---|
| Duplicated activity event | `DUPLICATE_EVENT` | Duplicate, collapsed in Silver |
| Resigned document owner | `INACTIVE_OWNER` | Kept and flagged |
| Missing document owner | `MISSING_OWNER` | Kept and flagged |
| Impossible retention end date (30 February) | `INVALID_DATE` | Rejected to quarantine |
| Registration removed for an ACTIVE document | `MISSING_RMS` | Reconciliation issue |
| RMS record without a DMS document | `MISSING_DMS` | Reconciliation issue |
| Version 2 removed (gap) | `VERSION_GAP` | Kept and flagged |
| DMS ACTIVE, RMS ARCHIVED | `ARCHIVE_CONFLICT` | Reconciliation issue |
| Version number 0 (test extract only) | `NONPOSITIVE_VERSION` | Rejected to quarantine |
| Negative file size (test extract only) | `NEGATIVE_SIZE` | Rejected to quarantine |

**Loading DMS tables into MySQL** is a separate, explicit command. It loads `documents`
and then `document_versions` in one transaction. It refuses to run unless the fixture's
checksums match and the database holds no conflicting or unrelated rows. It never updates
or deletes a row, and reloading an identical fixture inserts nothing:

```bash
python -m data_generator.mysql_loader --profile small --dry-run
python -m data_generator.mysql_loader --profile small
```

## RMS Mock API

**Status (T4): implementation and local verification complete (99 in-process API tests
and a live Uvicorn check on WSL); GitHub CI and merge pending.** Full steps and results
are in the [runbook](docs/runbook.md#3-rms-mock-api-t4).

The fictional Records Management System (RMS) is a small FastAPI service. It stands in
for an independent upstream system that the T5 extractor will read over local HTTP. It
serves one immutable snapshot of a generated records file and has no database access.

**Start and stop** (from the project root, with the virtual environment active; stop with
Ctrl+C):

```bash
python -m api                                   # small/clean, http://127.0.0.1:8000
RMS_VARIANT=faulty python -m api                # small/faulty
RMS_PROFILE=scale python -m api                 # scale/clean
python -m api --port 8001                       # if port 8000 is in use
```

The host is always `127.0.0.1`. The fixture is chosen from an allowlist with environment
variables, never from a request:

| Variable | Values | Default |
|---|---|---|
| `RMS_PROFILE` | `small`, `scale` | `small` |
| `RMS_VARIANT` | `clean`, `faulty` | `clean` |
| `RMS_DATA_DIR` | Parent folder of the generated profiles | `data/generated` |

The API serves `<RMS_DATA_DIR>/<profile>/<variant>/rms/records.jsonl`. Generate the
fixture first (see [Synthetic Data Generator](#synthetic-data-generator)).
`RMS_PROFILE=demo` is refused, because the demo fixture has no RMS data.

| Endpoint | Purpose |
|---|---|
| `GET /health` | `{"status": "ok"}` when the fixture is loaded; HTTP 503 otherwise |
| `GET /api/records` | One page of records, with optional timestamp filters |
| `GET /api/records/{document_id}` | The record for one DMS `document_id`; 404 if none |
| `GET /docs`, `GET /redoc`, `GET /openapi.json` | Swagger UI, ReDoc and the OpenAPI schema |

`GET /api/records` query parameters:

- `page`: from 1 (default 1).
- `limit`: 1 to 1000 (default 100).
- `updated_from`: inclusive, UTC.
- `updated_before`: exclusive, UTC.

Timestamps need `Z` or `+00:00`. Records are ordered by `last_updated`, then `record_id`.
Filters apply before pagination, and `total` counts the filtered records. Invalid or
unknown parameters return HTTP 422.

```bash
curl "http://127.0.0.1:8000/api/records?page=2&limit=3"
curl "http://127.0.0.1:8000/api/records?updated_from=2026-01-01T00:00:00Z&updated_before=2026-07-01T00:00:00Z"
curl "http://127.0.0.1:8000/api/records/DOC000001"
```

`GET /api/records?limit=1` on the small clean fixture (seed 42), formatted for reading:

```json
{"items": [{"record_id": "REC000805", "document_id": "DOC000805", "retention_years": 7,
            "classification": "INTERNAL", "archive_status": "ACTIVE", "legal_hold": false,
            "retention_start_date": "2023-12-31", "retention_end_date": "2030-12-31",
            "last_updated": "2024-01-01T06:31:05.467271Z"}],
 "page": 1, "limit": 1, "total": 1000, "next_page": 2}
```

A page beyond the last returns `"items": []` and `"next_page": null`.

**Source values are served unchanged.** The faulty fixture's impossible retention date
`2027-02-30` is returned as delivered, so that downstream data quality checks can detect
it. A missing or structurally unusable fixture (invalid JSON, missing fields, a bad
`last_updated` or a duplicate `record_id`) makes `/health` return 503.

**Left to the T5 extractor:** retries with bounded backoff for timeouts, HTTP 429 and
transient 5xx responses; `Retry-After`; detecting repeated pages, changed totals and
incomplete extractions; and batch manifests. The mock API does not simulate those
failures.

**Live verification (owner, WSL, Uvicorn on `127.0.0.1:8000`):**

- **Small clean:**
  - `/health` returned 200, and `/docs`, `/redoc` and `/openapi.json` were accessible.
  - All 1,000 unique records came back across 10 pages, in a stable order, and the last
    page had `next_page: null`.
  - A document lookup returned 200, an invalid page 422 and an unknown document 404.
  - Filtering on calendar year 2025 returned 298 records.
- **Small faulty:**
  - DOC000007 kept the invalid date `2027-02-30`.
  - DOC000010 returned 404 and the orphan registration DOC001001 returned 200.
  - DOC000014 returned `ARCHIVED`, and the total stayed at 1,000.

## Testing and Code Quality

- **pytest** runs the automated tests in `tests/`.
- **Ruff** lints Python code (errors, unused imports, import order, likely bugs and
  outdated syntax) and enforces consistent formatting.

Both are configured in `pyproject.toml`. Run them from the project root with the virtual
environment active:

```bash
python -m pytest              # run all tests
python -m pytest -v           # run all tests, listing each one
python -m ruff check .        # lint (read-only)
python -m ruff format --check .   # verify formatting (read-only)
python -m ruff format .       # reformat Python files (modifies files)
```

`ruff format --check` only reports files that need formatting. `ruff format .` rewrites
them, so run it on purpose and review the diff afterwards.

The unit tests use only synthetic values. They need no MySQL database, Databricks
workspace, network access, real `.env` file or real credentials, and they guard against
reading a local `.env` by accident.

The generator tests write only to pytest temporary folders, and the loader tests use an
in-memory fake database, so neither needs MySQL or credentials.

The MySQL integration tests in `tests/integration/` are skipped unless
`RUN_MYSQL_INTEGRATION=1` is set, so `python -m pytest` reports them as skipped, not
passed. See [MySQL integration tests](#mysql-integration-tests).

## Continuous Integration

GitHub Actions runs the same quality checks automatically in a clean environment, so a
change that breaks linting, formatting or tests is caught before it is merged. The
workflow is defined in [`.github/workflows/ci.yml`](.github/workflows/ci.yml).

- **When it runs:** on pull requests targeting `main`, on pushes to `main`, and manually
  from the Actions tab (`workflow_dispatch`).
- **Environment:** GitHub-hosted Ubuntu 24.04 runner with Python 3.12.
- **Checks, in order:** install the locked dependencies from `requirements-lock.txt`,
  `pip check`, `ruff check .`, `ruff format --check .` and `pytest -v`. Any failing check
  fails the run.
- **Credentials:** none. The workflow reads the repository only, uses no secrets, and
  needs no MySQL database, Databricks workspace or `.env` file.

To reproduce the checks locally, activate the virtual environment and run:

```bash
python -m pip install -r requirements-lock.txt
python -m pip check
python -m ruff check .
python -m ruff format --check .
python -m pytest -v
```

Results appear in the repository's
[Actions tab](https://github.com/darshanbm26/document-data-pipeline/actions/workflows/ci.yml)
and in the checks section of each pull request. The badge at the top of this README
shows the latest result on `main`.

## First Working Demonstration

**Planned acceptance criteria. The demo has not been run yet.** Its source fixture and
expected results are generated by `python -m data_generator --profile demo` (T3); the
pipeline that processes them has not been built.

The first demo uses three source datasets (`departments` and `employees` from EMS CSV,
`documents` from DMS MySQL). It runs a small deterministic fixture through manual upload
and all three Delta layers. Versions, RMS and WMS are not needed for it.

Fixture (reporting date 2026-12-30 UTC):

- Departments: DEP001 Underwriting and DEP002 HR.
- Employees: EMP001 (DEP001) resigned on 2026-12-20. EMP002 (DEP001) and EMP003 (DEP002)
  are active.

| Document | Department | Owner | Lifecycle | Expected owner flag |
|---|---|---|---|---|
| DOC001 | DEP001 | EMP001 | ACTIVE | INACTIVE_OWNER |
| DOC002 | DEP001 | EMP002 | ACTIVE | VALID |
| DOC003 | DEP002 | null | ACTIVE | MISSING_OWNER |
| DOC004 | DEP002 | EMP003 | ARCHIVED | VALID |

Expected results:

- **Silver validation:** four distinct current documents. DOC001 is kept and flagged
  `INACTIVE_OWNER`, not rejected.
- **Gold ownership report:** one inactive-owner document in DEP001 and one missing-owner
  document in DEP002. DOC004 contributes no active issues. Documents are counted, not people.
- **Replay:** reprocessing the identical batch still gives four current documents and two
  active exceptions.

## Project Roadmap

| Task | Description | Status |
|---|---|---|
| Phase 0 | Local WSL development environment setup | Completed |
| Phase 0 | Python dependency installation and locking | Completed |
| Phase 0 | Git and GitHub repository setup | Completed |
| Phase 0 | MySQL connectivity verification | Completed |
| Phase 0 | Smoke tests: synthetic data generation, CSV and JSON, Parquet, FastAPI | Completed |
| Phase 0 | Smoke test: Databricks PySpark and Delta Lake | Completed |
| T1.1 | Architecture documentation | Completed |
| T1.2 | Claude Code development instructions (`CLAUDE.md`) | Completed |
| T1.3 | README, changelog, MIT license and directory map | Completed |
| T1.4 | Secret-free `.env.example` and configuration validation | Completed |
| T1.5 | Local pytest and Ruff checks | Completed |
| T1.6 | GitHub Actions for pull request checks | Completed |
| T2 | MySQL DMS schema: DDL, verification queries and opt-in integration tests | Completed (merged, PR #7) |
| T3 | Deterministic synthetic data generator and linked fixtures | Completed (merged, PR #8) |
| T4 | Mock RMS FastAPI: pagination, timestamp filters, document lookup | Current: implementation and local verification complete; GitHub CI and merge pending |
| T5–T6 | Extraction with manifests and Bronze loads | Planned |
| T7–T10 | Silver, data quality, reconciliation and Gold reports | Planned |
| T11–T14 | Incremental runs, failure recovery, measured optimization and reproducible demo guide | Planned |

Phase 0 checked the environment and individual tools only. The end-to-end pipeline has not
been built.

## Documentation

- [Architecture](docs/ARCHITECTURE.md): full design and implementation specification
- [Runbook](docs/runbook.md): setup, verification, troubleshooting, recovery and observed results
- [Claude Code instructions](CLAUDE.md): development rules for AI-assisted sessions
- [Changelog](CHANGELOG.md): notable repository changes
- [License](LICENSE): MIT License

## Data Privacy

- Aarohan Insurance is a fictional organization.
- All project data is synthetic and generated with fixed seeds.
- No real customer data is used.
- No proprietary company data or internal company code is used.
- This is an independent educational and portfolio project.

## License

Released under the [MIT License](LICENSE).

## Author

**Darshan B M**

- GitHub: [github.com/darshanbm26](https://github.com/darshanbm26)
- LinkedIn: [linkedin.com/in/darshanbm26](https://www.linkedin.com/in/darshanbm26/)
