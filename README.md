# Enterprise Document and Records Management Data Pipeline

[![CI](https://github.com/darshanbm26/document-data-pipeline/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/darshanbm26/document-data-pipeline/actions/workflows/ci.yml)

An end-to-end data engineering project that integrates, validates, reconciles and
reports on document metadata from four simulated enterprise systems. The pipeline
runs local extraction on WSL and processes data through Bronze, Silver and Gold
Delta Lake layers on Databricks.

> **Status: under development.** Local extraction into verified batches is complete
> (T5). The Databricks Bronze layer (T6) was verified on Databricks by the repository
> owner for the three-dataset demo batch and the full six-dataset small batch, including
> idempotent replays, and was merged through PR #11. The Silver layer (T7) was verified
> on Databricks by the owner for the same two batches and merged through PR #12. Data
> quality checks and gates (T8) were verified on Databricks by the owner for the same two
> batches, with a replay of each, and merged through PR #13. Cross-system reconciliation
> (T9) was verified on Databricks by the owner for the same two batches, with a replay
> of each, and merged through PR #14. The Gold layer (T10) was verified on Databricks
> by the owner for the same two batches, with a replay of each; its GitHub Actions run
> and merge are pending. Controlled publication has not been built, so the end-to-end
> pipeline is not complete. See the [Project Roadmap](#project-roadmap) for progress.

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
| Pandas | CSV processing and tabular transformations | Local WSL | Used in generator tests (T3) and to check EMS CSV files during extraction (T5) |
| NumPy | Seeded numeric generation | Local WSL | Used for profile-wide allocations in the generator (T3) |
| Faker | Deterministic synthetic data generation | Local WSL | Seeded `en_IN` employee names in the generator (T3) |
| MySQL 8.0 | DMS source database | Local WSL | DMS schema created and verified (8.0.46) |
| MySQL Connector/Python | MySQL connectivity from Python | Local WSL | Used by the integration tests, the DMS fixture loader (demo load verified locally, T3; faulty small load into `document_management_small_db`, T5) and DMS extraction (live demo and small faulty runs verified locally, T5) |
| SQLAlchemy | Database access layer for MySQL extraction | Local WSL | Installed |
| FastAPI | Mock RMS REST API | Local WSL | RMS mock API implemented and verified locally (T4) |
| Uvicorn, Pydantic | API server and response models | Local WSL | Used by the RMS API; live Uvicorn run verified on WSL (T4) |
| Requests | Paginated API extraction | Local WSL | Used by the RMS extractor (T5); live run against Uvicorn verified locally (10 pages, 0 retries) |
| PyArrow | Parquet export of database extracts | Local WSL | Writes and verifies the DMS Parquet files (T5) |
| python-dotenv | Loading local configuration from an ignored `.env` file | Local WSL | Installed |
| PySpark | Distributed processing of Bronze, Silver and Gold | Databricks | Bronze loads run on Databricks serverless compute (T6, owner-verified). Silver processing run on the same compute (T7, owner-verified). Quality checks run on the same compute (T8, owner-verified). Reconciliation run on the same compute (T9, owner-verified). Gold built on the same compute (T10, owner-verified). Not installed locally |
| Databricks | Cloud compute, volumes and managed tables | Databricks | Free Edition: Unity Catalog volume, serverless notebooks and a Serverless Starter SQL Warehouse used for T6, T7, T8, T9 and T10 (owner-verified) |
| Delta Lake | Bronze, Silver, Gold and audit tables | Databricks | Six Bronze tables and `audit.bronze_deliveries` created and loaded (T6, owner-verified). Silver tables, `quarantine_records` and `audit.silver_runs` created and merged into for the demo (`workspace.silver`) and full (`workspace.silver_small`) batches (T7, owner-verified). `audit.data_quality_results` created as a Delta table, with 504 result rows from four attempts (T8, owner-verified). `reconciliation_results` (in `workspace.silver` and `workspace.silver_small`) and `audit.reconciliation_runs` created as Delta tables: 8 stored findings and 52 run-log rows from four attempts (T9, owner-verified). Gold tables in `workspace.gold` (10 tables, demo) and `workspace.gold_small` (13 tables, full) and `audit.gold_runs` created and written with replay-safe `MERGE` statements; replays changed no row (T10, owner-verified) |
| Pytest | Automated unit tests and opt-in MySQL integration tests | Local WSL | 944 unit tests (82 added in T6, 85 in T7, 64 in T8, 78 in T9 and 81 in T10, no Spark needed) and 39 opt-in MySQL integration tests. Latest local run: 944 passed and 39 skipped, because MySQL was not enabled. Owner run before T9: 824 passed with MySQL enabled |
| HTTPX | API tests through FastAPI's test client | Local WSL | Used by the RMS API tests (T4) and the in-process extraction tests (T5) |
| Ruff | Linting and format checks | Local WSL | Configured in `pyproject.toml` |
| Git and GitHub | Version control, feature branches and pull requests | Local WSL and GitHub | In use |
| GitHub Actions | Pull request lint, format and test automation | GitHub | In use for pull requests and pushes to `main` |

## Medallion Architecture

| Layer | Responsibility | Example output | Status |
|---|---|---|---|
| Bronze | Keeps original source values for all six datasets. Adds `_batch_id`, `_source_system`, `_source_file`, `_ingestion_timestamp` and a stable `_source_row_position`. Skips identical deliveries on replay and rejects changed content under an existing batch ID. | `bronze.documents` with raw DMS rows and batch metadata | Implemented (T6); verified on Databricks by the owner |
| Silver | Trims and standardizes values, parses dates, flattens event details, deduplicates, validates, flags business exceptions and reconciles systems. | `silver.documents` with `owner_flag`, `silver.quarantine_records`, `silver.reconciliation_results` | Cleaning, validation, deduplication, quarantine and `owner_flag` implemented (T7) and verified on Databricks by the owner. Quality checks and gates implemented (T8) and verified on Databricks by the owner. Reconciliation and `silver.reconciliation_results` implemented (T9) and verified on Databricks by the owner |
| Gold | Builds dimensions, facts and reporting summaries per reporting date. | Four dimensions, `fact_document_activity`, `fact_document_workflow`, `fact_document_snapshot` and six summaries | Implemented (T10) and verified on Databricks by the owner for the demo and full batches, with replays |

Schema names follow the default layout (`bronze`, `silver`, `gold`, `audit`) and are
configurable.

## Data Quality and Reconciliation

Partially implemented. T7 implements Silver validation, deduplication, quarantine with
reason codes, `owner_flag`, version checks and per-dataset record accounting (verified on
Databricks by the owner). T8 adds the quality checks, the section 19 gates and
`audit.data_quality_results` (verified on Databricks by the owner; see
[Data Quality Checks and Gates](#data-quality-checks-and-gates)). T9 adds cross-system
reconciliation and `silver.reconciliation_results` (verified on Databricks by the owner;
see [Cross-System Reconciliation](#cross-system-reconciliation)). T10 adds the
Gold reports built on them (verified on Databricks by the owner; see
[Gold Analytics](#gold-analytics)). Detailed rules are in sections
5, 18, 19 and 20 of the [architecture](docs/ARCHITECTURE.md).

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
- **Version mismatches:** `current_version` is compared with the maximum valid version
  (`VERSION_MISMATCH`, T9); gaps below it are flagged separately in Silver (T7).
- **Cross-system reconciliation:** documents and records are compared with a full outer join
  on `document_id`. Rules include `MISSING_RMS`, `MISSING_DMS`, `ARCHIVE_CONFLICT` and
  `INVALID_SEQUENCE` (approval without submission in the same workflow); a quarantined
  counterpart is reported as `QUARANTINED_RMS` or `QUARANTINED_DMS` instead of missing.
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
├── sql/
│   └── gold_reports.sql       # Read-only Gold reports and validation queries (T10)
├── docs/
│   ├── ARCHITECTURE.md        # Design v2 project specification
│   └── runbook.md             # Setup, verification, recovery and observed results
├── notebooks/                 # Databricks sources (T6–T10); run in Databricks only
│   ├── 00_preflight.py        # Notebook: namespace, volume and batch checks (no writes)
│   ├── 01_bronze.py           # Notebook: verified, replay-safe Bronze Delta load
│   ├── 02_silver.py           # Notebook: Silver cleaning, quarantine and current-state MERGE
│   ├── 03_quality.py          # Notebook: quality checks, gates, data_quality_results
│   ├── 04_reconcile.py        # Notebook: cross-system reconciliation, reconciliation_results
│   ├── 05_gold.py             # Notebook: Gold dimensions, facts and the six reports
│   ├── bronze_support.py      # Module: contract, preflight, positions, replay (no Spark)
│   ├── bronze_spark.py        # Module: Spark/Delta adapter used by both notebooks
│   ├── silver_support.py      # Module: Silver rules, reference engine, preflight (no Spark)
│   ├── silver_spark.py        # Module: Spark compiler of the same rules, Delta writes
│   ├── quality_support.py     # Module: quality rules, gate decisions, reference (no Spark)
│   ├── quality_spark.py       # Module: Spark measurements and the results MERGE
│   ├── reconcile_support.py   # Module: reconciliation rules, upstream gates, reference
│   ├── reconcile_spark.py     # Module: Spark reconciliation engine and the two MERGEs
│   ├── gold_support.py        # Module: Gold model, grains, upstream gates, reference
│   └── gold_spark.py          # Module: Spark Gold engine and replay-safe MERGE writes
├── ingestion/
│   ├── __main__.py, cli.py    # python -m ingestion extract|verify
│   ├── contracts.py           # Datasets, file names, fields and Parquet schemas
│   ├── files.py               # EMS CSV and WMS JSON Lines: byte copies and checks
│   ├── dms.py                 # Read-only MySQL snapshot to Parquet, in chunks
│   ├── rms.py                 # Paginated RMS API client with bounded retries
│   ├── batch.py               # Batch IDs, staging, checksums, manifest, publication
│   ├── pipeline.py            # Demo and full extraction, source-profile checks
│   └── verify.py              # Independent batch verification
├── tests/
│   ├── integration/
│   │   └── test_mysql_schema.py  # Opt-in MySQL schema and constraint tests
│   └── unit/
│       ├── conftest.py, fixture_reader.py  # Shared generated fixtures and file readers
│       ├── test_settings.py   # Unit tests for config/settings.py
│       ├── test_generator_demo.py, test_generator_small.py
│       ├── test_generator_determinism.py, test_fault_injection.py
│       ├── test_mysql_loader.py, test_data_generator_cli.py
│       ├── test_rms_api.py, test_rms_api_settings.py  # RMS API (TestClient)
│       ├── ingestion_support.py  # Fake MySQL, fake HTTP and in-process RMS API
│       ├── test_ingestion_*.py   # Extraction, sources, RMS client, verify, CLI
│       ├── test_bronze_support.py  # Bronze preflight and replay logic, no Spark
│       ├── test_silver_support.py  # Silver rules, accounting, replay, preflight, no Spark
│       ├── test_quality_support.py # Quality rules, thresholds, gate, evidence, no Spark
│       ├── test_quality_spark_write.py  # Audit write path with a pyspark stand-in
│       ├── test_reconcile_support.py    # Reconciliation rules, gates, fixtures, no Spark
│       ├── test_reconcile_spark_write.py  # Reconciliation writes, pyspark stand-in
│       ├── test_gold_support.py   # Gold model, reports, gates, fixtures, no Spark
│       └── test_gold_spark_write.py  # Gold MERGE writes, pyspark stand-in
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
| `notebooks/` | Later notebook: 06_publish |
| `sql/` | More reporting and reconciliation queries |
| `tests/` | More unit tests and small synthetic fixtures as components are built |

`data/generated/` (generator output) and `data/extracted/` (extraction batches) are
created locally when the tools run. Both are ignored by Git.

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
| `MYSQL_DATABASE` | DMS database name. The loader accepts only `document_management_db` (any profile) or `document_management_small_db` (small profile only) | `document_management_db` | No |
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

Database setup is described in [DMS MySQL Schema](#dms-mysql-schema). Data generation,
source extraction and the Databricks Bronze load are described in their sections below
and in the [runbook](docs/runbook.md). Later stages will be added as they are built.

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

**Isolated small-profile database.** The default database holds the four demo documents,
which must stay. The loader therefore also accepts one more allowlisted local database,
`document_management_small_db`, for the small profile only. It is selected with the
existing `MYSQL_DATABASE` variable. A value set on the command line overrides `.env`
without changing it:

```bash
MYSQL_DATABASE=document_management_small_db python -m data_generator.mysql_loader --profile small --dry-run
```

- Any other database name is refused, and so are the demo and scale profiles in that
  database.
- The loopback-host rule, the `SELECT DATABASE()` identity check and the mixed-profile
  protection apply to both databases.

Creating the database and its grants is a manual administrator step; see runbook section
2.6.1.

## RMS Mock API

**Status (T4): completed and merged through pull request #9** (99 in-process API tests
and a live Uvicorn check on WSL). Full steps and results are in the
[runbook](docs/runbook.md#3-rms-mock-api-t4).

The fictional Records Management System (RMS) is a small FastAPI service. It stands in
for an independent upstream system that the T5 extractor reads over local HTTP. It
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
| `GET /health` | `{"status": "ok", "profile": "small", "variant": "clean"}` when the fixture is loaded; HTTP 503 otherwise. `profile` and `variant` were added in T5 so the extractor can confirm the fixture |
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

**Handled by the T5 extractor, not the API:** retries with bounded backoff for timeouts,
HTTP 429 and transient 5xx responses; `Retry-After`; detecting repeated pages, changed
totals and incomplete extractions; and batch manifests (see
[Data Extraction](#data-extraction)). The mock API does not simulate those failures.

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

## Data Extraction

**Status (T5): completed and merged (PR #10).** Full steps and results are in the
[runbook](docs/runbook.md#4-data-extraction-t5).

**Live verification by the owner (WSL, local MySQL, Uvicorn):**

| Batch | Source database | Records | Result |
|---|---|---|---|
| `demo-live-001` | `document_management_db` | departments 2, employees 3, documents 4 | All 3 files verified |
| `small-faulty-live-001` | `document_management_small_db` | 10 / 100 / 1,000 / 2,499 versions / 1,000 records / 5,001 activities (9,610 in total) | All 6 files verified |

- **Demo batch:** a repeated batch ID and a corrupted temporary copy of a CSV were both
  rejected, and the original batch stayed intact.
- **Small batch:** the owner used `--chunk-size 500` and `--page-size 100`. RMS took 10
  pages of 100 records with no retries.
  - The SHA-256 checksums and record counts matched the manifest.
  - The RMS/DMS overlap was 99.9%, consistent with the injected faults.
- **Database:** the demo database was preserved.
- **Not run:** no clean small run or scale extraction. Both live batches were later
  loaded on Databricks (see [Databricks Bronze Layer](#databricks-bronze-layer)).

`python -m ingestion` reads the four source systems and writes one immutable batch to
`data/extracted/<batch_id>/`, with `manifest.json` written last (architecture section 15).
Nothing is uploaded to Databricks.

| Dataset | Source and access | Batch file | Demo | Full |
|---|---|---|---|---|
| departments | EMS CSV drop, copied byte for byte and checked with pandas | `departments.csv` | Yes | Yes |
| employees | EMS CSV drop, copied byte for byte and checked with pandas | `employees.csv` | Yes | Yes |
| documents | DMS MySQL, read-only `SELECT` in chunks | `documents.parquet` | Yes | Yes |
| document_versions | DMS MySQL, same snapshot as documents | `document_versions.parquet` | No | Yes |
| records | RMS API, every page of `GET /api/records` | `records.jsonl` | No | Yes |
| document_activities | WMS JSON Lines drop, copied byte for byte | `document_activities.jsonl` | No | Yes |

The EMS and WMS drops are read from `<source-dir>/<profile>/<variant>/` (default
`data/generated/`). DMS and RMS come only from the running database and API. Generated
DMS and RMS files are never used in their place.

**Commands** (project root, virtual environment active):

```bash
python -m ingestion extract --profile demo                    # 3 inputs
python -m ingestion extract --profile small                   # 6 inputs, clean
python -m ingestion extract --profile small --variant faulty  # 6 inputs, faulty
python -m ingestion verify --batch-id <batch_id>
python -m ingestion extract --help
```

| `extract` option | Default | Meaning |
|---|---|---|
| `--profile` | required | `demo`, `small` or `scale` |
| `--variant` | `clean` | `clean` or `faulty`; demo accepts only `clean` |
| `--batch-id` | `<profile>[-<variant>]-<UTC time>` | 1–64 letters, digits, `-` or `_`; never reused |
| `--output-dir` | `data/extracted` | Parent folder of batch folders |
| `--source-dir` | `data/generated` | Parent folder of the EMS and WMS drops |
| `--chunk-size` | 1000 | MySQL rows per fetch and Parquet row group; CSV rows per check |
| `--page-size` | 1000 | RMS records per page, 1 to 1000 |

`extract` reads the MySQL settings and, in full mode, `RECORDS_API_URL` through
`config.settings`, and stops before connecting if one is missing. A live small-profile
extraction reads the isolated database, for example
`MYSQL_DATABASE=document_management_small_db python -m ingestion extract --profile small`.
The extractor only runs `SELECT`, so it works with either database unchanged. `verify` needs no
configuration, database or API, and exits with code 1 when a batch fails.

**Manifest** (demo batch built from the synthetic demo fixture during development,
through a fake MySQL connection):

```json
{
  "schema_version": 1,
  "batch_id": "demo-20270101T101500Z",
  "run_id": "c78d09e9f45c4bf2999577f41b018c8a",
  "profile": "demo",
  "mode": "demo",
  "variant": "clean",
  "as_of_utc": "2027-01-01T10:15:00Z",
  "files": [
    {"dataset": "departments", "file": "departments.csv", "source_system": "EMS",
     "bytes": 301, "row_count": 2, "sha256": "0792e5b1fcccbde6...0cff1569"},
    {"dataset": "employees", "file": "employees.csv", "source_system": "EMS",
     "bytes": 418, "row_count": 3, "sha256": "9ed83b7b433bdb99...57f7e8b0"},
    {"dataset": "documents", "file": "documents.parquet", "source_system": "DMS",
     "bytes": 3998, "row_count": 4, "sha256": "84b7c651463e5d95...d8351c89"}
  ]
}
```

Checksums are shortened here; the manifest holds all 64 hexadecimal characters. It holds
no credentials, absolute paths, generator summaries or expected answers.

**Safety rules:**

- **Publication:** each attempt gets a new `run_id` and writes to a hidden staging
  folder. The batch becomes visible under its `batch_id` only after every file is
  written, the manifest is written last and the staged batch passes verification. A
  failed attempt deletes its staging folder, and an existing batch is never overwritten.
- **DMS:** both tables are read in one read-only, consistent-snapshot transaction, with
  fixed column lists and `ORDER BY` the primary key. Types follow the DDL, timestamps
  keep microseconds and are labelled UTC, and nulls stay null.
- **RMS:**
  - Timeouts, HTTP 429 and 500/502/503/504 are retried at most three times (after 1 s,
    2 s and 4 s), and `Retry-After` is honoured.
  - Repeated or overlapping pages, missing keys, changed totals, an invalid `next_page`
    and incomplete counts stop the extraction.
  - Records are written as received, so faults such as `2027-02-30` reach Silver
    unchanged.
- **Source-profile verification:** these checks are deterministic and run before any
  source is read:

  | Source | Check |
  |---|---|
  | EMS and WMS | Files are read from `<profile>/<variant>/` |
  | DMS | `MYSQL_DATABASE` must be the database bound to the profile, and MySQL must confirm it with `SELECT DATABASE()` |
  | RMS | `/health` must report exactly the requested profile and variant |

  The database bindings are:

  | Profile | `MYSQL_DATABASE` |
  |---|---|
  | demo | `document_management_db` |
  | small | `document_management_small_db` |
  | scale | `document_management_db` |

  So the four demo documents can never enter a small batch.
- **Cross-source overlap is informational:** for example, how many RMS `document_id`
  values exist in DMS. It is printed in the summary and never blocks a batch.
  Legitimate faults such as orphan records or missing registrations lower it by design,
  and Silver reports them.
- **Errors:** messages name the dataset, page or line but never a password, the API URL,
  source content or absolute paths.

## Databricks Bronze Layer

**Status (T6): implemented, tested locally, verified on Databricks by the repository
owner and merged through PR #11.** Setup steps, exact
parameters, verification SQL and the full results are in
[runbook section 5](docs/runbook.md#5-databricks-bronze-t6).

**Owner-verified results** (Databricks Free Edition, serverless notebook compute,
catalog `workspace`, managed volume `workspace.landing.batches_volume`):

| Batch | Datasets | First run: inserted | Identical replay: inserted | Final rows |
|---|---|---:|---:|---:|
| `demo-live-001` | 3 (departments, employees, documents) | 2 / 3 / 4 = 9 | 0 | 9 |
| `small-faulty-live-001` | 6 | 10 / 100 / 1,000 / 2,499 / 1,000 / 5,001 = 9,610 | 0 | 9,610 |

- Preflight passed for both batches: every file size, SHA-256 checksum and independently
  counted row total matched the manifest.
- Every loaded dataset returned `PASS` with `FIRST_LOAD` on the first run and
  `REPLAY_SKIPPED` on the replay, so replays are idempotent.
- SQL checks confirmed the six Bronze tables and `audit.bronze_deliveries`: 9,619 Bronze
  rows in total, with the demo rows intact after the full load. The audit table held
  18 delivery events (9 `STARTED`, 9 `COMPLETED`), and the completed counts matched the
  manifests. `DESCRIBE DETAIL` showed Delta format for `bronze.documents`.
- The intentional faults of the faulty batch are preserved unchanged for later layers:
  - the duplicate event `ACT0000001`
  - the invalid date `2027-02-30`
  - the missing registration for `DOC000010`
  - the RMS-only record `REC001001`
  - the `ACTIVE`/`ARCHIVED` conflict on `DOC000014`
  - the version gap on `DOC000002`
  - nested activity details in `_raw_payload`

**Not yet verified on Databricks:** interrupted-load recovery, changed-content rejection,
concurrent loads, the scale profile and any performance measurement. These paths are
covered only by local simulated tests or not at all
([runbook 5.14](docs/runbook.md#514-limitations-and-unverified-scenarios)).

Execution order, in Databricks, after a manual upload to
`<volume_root>/batches/<batch_id>/` with `manifest.json` last. The notebooks and the two
modules are imported by hand into one workspace folder:

1. `notebooks/00_preflight.py` checks:
   - the Spark session and parameters
   - catalog, schemas and volume
   - the manifest (schema version, identity, required datasets), duplicates, unexpected
     files and unsafe paths
   - for each file: name, size, SHA-256 of the original bytes and a parsed count
   - existing table compatibility and the replay decision

   It reports PASS, FAIL or SKIPPED for each check, writes nothing, and raises on any
   FAIL.
2. `notebooks/01_bronze.py` repeats every check, then loads one Delta table per dataset
   into the mapped bronze schema. Demo mode loads `departments`, `employees` and
   `documents`; full mode also loads `document_versions`, `records` and
   `document_activities`.

Parameters (widgets, no defaults):

- `catalog`, `schema_mapping` (`{"bronze": ..., "audit": ...}`) and `volume_root`
  (`/Volumes/<catalog>/<schema>/<volume>`)
- `profile`, `batch_id` and `reporting_date`
- optional `table_prefix` and `chunk_size`

Design:

- **Raw values:**
  - CSV fields are kept as text, with no type inference.
  - Parquet keeps its exported types, including microsecond UTC timestamps.
  - JSON Lines fields are kept as text, plus the original line in `_raw_payload`.
  - Nulls, invalid dates, unknown values, nested details and duplicated events are
    kept. Malformed rows fail preflight instead of being dropped.
- **Metadata:** `_batch_id`, `_source_system`, `_source_file`, `_source_row_position`
  and `_ingestion_timestamp`.
- **Positions** come from a sequential reader before Spark: the CSV record ordinal, the
  JSONL line number, or the Parquet row ordinal.
- **Replay:** delivery events (`STARTED`, `COMPLETED`) in `<audit>.bronze_deliveries`.
  - An identical completed delivery is skipped (0 inserted).
  - Changed content under an existing batch ID is rejected before any write.
  - An interrupted load is completed by inserting only missing
    `(_batch_id, _source_file, _source_row_position)` keys.
- **Writes:** missing tables are created with the writer's default mode, then only
  appended to. Nothing is overwritten, and existing tables must match the expected
  columns exactly.
- **Why faults stay in Bronze:** Silver can only detect, quarantine and count what it
  can see. Reconciliation needs both systems' values as delivered. Keeping the raw rows
  with their batch and row position makes every later issue traceable to one source
  line, and lets Silver and Gold be rebuilt from Bronze.

## Databricks Silver Layer

**Status (T7): implemented, tested locally, verified on Databricks by the repository
owner and merged through PR #12** (Free Edition, serverless notebook compute, catalog
`workspace`) for the demo batch and the full small faulty batch, first run and identical
replay each. Design, widget values, run order, verification SQL,
full results and limitations are in
[runbook section 6](docs/runbook.md#6-databricks-silver-t7).

**Bronze and Silver differ in purpose.** Bronze keeps every delivered row exactly as it
arrived, faults included, plus batch and row-position metadata; it is append-only and
never judged. Silver reads one Bronze batch and keeps one typed, cleaned **current row
per business key**. Invalid rows go to quarantine with reasons, exact duplicates are
collapsed, and business exceptions such as an inactive owner stay in Silver as flags.
Bronze answers "what did the source send?"; Silver answers "what is the current, valid
state, and what was wrong with the rest?"

- **Notebook:** `notebooks/02_silver.py` reads one Bronze batch, checks it, cleans and
  validates it, and merges the result into Silver Delta tables. It uses the notebook's
  `spark` session and native PySpark only (no UDFs, `collect` or `toPandas`).
- **One rule set, two engines:** the rules are written once as data in
  `silver_support.py`. A pure-Python reference engine runs them in the local tests, and
  `silver_spark.py` compiles them to Spark. Before writing, the notebook runs both engines
  on a small synthetic probe batch (first run and replay) and stops if they disagree.
- **Preflight:** Bronze tables exist with compatible columns, every delivery of the batch
  is `COMPLETED` with one fingerprint, Bronze counts match the delivery metadata, the
  session time zone is UTC, and the batch belongs to the scenario bound to the target
  Silver namespace. Demo mode processes `departments`, `employees` and `documents`; checks
  for the other datasets are `SKIPPED`.
- **Isolation:** one Silver namespace holds one scenario (`workspace.silver` for the
  demo, `workspace.silver_small` for the small faulty batch). Inside a namespace the
  current row is chosen by business key and source update time, never by batch ID.
- **Cleaning:** trims text, normalizes statuses and HR department aliases, parses ISO
  dates and UTC timestamps with `try_cast` behind strict patterns, converts numbers and
  yes/no, true/false and 1/0 Booleans, keeps legitimate nulls, and flattens activity
  `details` into `previous_status`, `new_status` and `comments`.
- **Deduplication:** exact duplicates are collapsed, older rows are `superseded`, the
  latest valid row wins by update timestamp, and conflicting rows at the same latest
  timestamp are quarantined as `CONFLICTING_TIE`.
- **Business flags:** `owner_flag` (`MISSING_OWNER`, `INVALID_OWNER`, `INACTIVE_OWNER`,
  `VALID`) is recomputed from the current employee state; versions get `VERSION_GAP`
  warnings and `is_latest_version`, and `current_version` is never changed. Orphan
  records and archive conflicts are kept for reconciliation (T9).
- **Quarantine and accounting:** invalid rows go to `silver.quarantine_records` with
  reason codes and their original payload. Every dataset must balance
  `received = accepted + duplicate + superseded + rejected`; runs are logged in
  `audit.silver_runs`.
- **Writes and replay:** SQL `MERGE` by business key with change detection; quarantine is
  insert-only. Bronze is never modified. Replaying the same batch inserts and updates
  nothing.

**Owner-verified results** (they match the results derived locally beforehand):

| Batch → Silver schema | Received | Accepted | Duplicate | Superseded | Rejected | Warning rows | First run: inserted | Replay: inserted / updated |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `demo-live-001` → `workspace.silver` | 9 | 9 | 0 | 0 | 0 | 2 | 9 | 0 / 0 |
| `small-faulty-live-001` → `workspace.silver_small` | 9,610 | 9,608 | 1 | 0 | 1 | 3 | 9,608 | 0 / 0 |

- **Demo:** DOC001 `INACTIVE_OWNER` (DEP001) and DOC003 `MISSING_OWNER` (DEP002), exactly
  two active ownership exceptions; DOC002 and DOC004 `VALID`; no quarantine rows.
- **Full:** ownership `VALID` 998, `INACTIVE_OWNER` 1 (DOC000005), `MISSING_OWNER` 1
  (DOC000006). One quarantine row: REC000007 (`INVALID_DATE`, `retention_end_date =
  2027-02-30`, original JSON line kept). ACT0000001 appears once among 5,000 distinct
  activities. DOC000002 has versions 1, 3 and 4, with `VERSION_GAP` on version 3 and
  version 4 latest. Activity details are flattened.
- **Replays:** both inserted and updated nothing and added no quarantine rows. The demo
  schema still held its 4 documents after the full run.
- **Not verified live:** recovery from an interrupted run, the scale profile, several
  batches of one scenario and concurrent runs. Reconciliation of the preserved orphan
  and archive-conflict rows is T9.

## Data Quality Checks and Gates

**Status (T8): implemented, tested locally, and verified on Databricks by the owner.**
The first demo attempt evaluated as expected but failed while creating the audit table
(`KeyError: 'double'`, nothing written); after the corrected modules were re-imported,
both batches ran, with a replay each, and every result matched the locally derived
expectation. Merged through PR #13. Not verified live: a failing gate, incremental
feeds, the scale profile, concurrent runs and downstream enforcement. Rules, audit table, widget values, expected results, verification SQL and
troubleshooting are in [runbook section 7](docs/runbook.md#7-databricks-data-quality-t8).

- **Notebook:** `notebooks/03_quality.py` evaluates the Silver state of one batch and
  records one row per attempt, dataset and rule in `audit.data_quality_results`. It reads
  Bronze, Silver, the quarantine and the run logs without changing them.
- **Which state:** the namespace's latest Silver run must be a completed run of the
  requested batch. Its counts are used once, so a Silver replay is never double counted.
  The demo (`workspace.silver`) and the small batch (`workspace.silver_small`) are
  evaluated separately.
- **Rules:** schema contract, required fields, primary and secondary key uniqueness,
  allowed statuses and owner flags, value ranges, references, owner-flag consistency,
  latest-version flags, version gaps, source-to-Silver counts, row accounting, quarantine
  accounting, rejected rows by reason, empty snapshots and collapsed duplicates.
  Reconciliation rules stay in T9.
- **Severities:** `BLOCKING` rules fail the quality gate when they fail or lack evidence
  (`NOT_EVALUATED`); the notebook then raises after recording the results, so no
  dependent step runs. `WARNING` rules record findings for review and never block.
  Datasets outside the demo mode are `SKIPPED`.
- **Section 19 thresholds:** rejected rows at most 5 % per required nonempty source
  (exactly 5 % passes); an empty full snapshot blocks while a zero-change incremental feed
  is valid; owner completeness below 98 % is flagged for review. No other threshold is
  used. A known but inactive owner counts as present for completeness and is flagged
  separately by `OWNER_INACTIVE`.
- **Two engines:** the rules are measured by a pure-Python reference (local tests) and by
  native PySpark; before writing, the notebook compares both on a synthetic probe state.

**Owner-verified results** (Databricks Free Edition, serverless, reporting date
2026-12-30; identical for each first attempt and its replay):

| Batch → namespace | Rows | PASS | WARN | SKIPPED | FAIL | NOT_EVALUATED | Blocking evaluated | Gate |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| `demo-live-001` → `workspace.silver` | 126 | 63 | 3 | 60 | 0 | 0 | 37 | PASS |
| `small-faulty-live-001` → `workspace.silver_small` | 126 | 120 | 5 | 1 | 0 | 0 | 72 | PASS |

- **Demo warnings:** DOC001 inactive owner, DOC003 missing owner, owner completeness
  0.75 against 0.98.
- **Full warnings:** DOC000005 inactive owner, DOC000006 missing owner, version gap
  VER0000005, REC000007 rejected for an invalid date, one collapsed duplicate activity.
  Owner completeness 0.999 and records rejection 0.001 both pass; the other datasets had
  no rejected rows.
- **Final SQL checks:** four attempts, four passed gates, 504 rows, no duplicate
  `(run_id, dataset, rule_code)`, no `FAIL` or `NOT_EVALUATED`; original attempts kept.

Why the audit table grows on replay while Silver does not: Silver stores business state
by key, so an identical replay merges nothing. The quality table stores evidence of each
evaluation, keyed by the attempt's `run_id`, so each replay adds 126 new rows next to
the earlier attempt. Run IDs, the failed first attempt and the SQL queries are in
[runbook sections 7.14–7.15](docs/runbook.md#715-observed-results).

## Cross-System Reconciliation

**Status (T9): implemented, tested locally, and verified on Databricks by the owner**
for both batches, a first attempt and a replay of each; every result matched the
locally derived expectation. The GitHub Actions run and merge are pending. Not verified
live: a blocked attempt, incremental reconciliation, concurrent runs, the scale profile,
Gold and end-to-end publication.
Rules, tables, widget values, expected results, verification SQL and troubleshooting are
in [runbook section 8](docs/runbook.md#8-databricks-cross-system-reconciliation-t9).

- **Purpose:** `notebooks/04_reconcile.py` compares the systems for one batch and reports
  disagreements for human review. DMS owns lifecycle status, RMS owns archival, WMS owns
  approval events; both values are kept when they disagree. No source system, Silver
  business table, quarantine row or T8 result is changed.
- **Quality gate first:** the namespace's latest Silver run must be a completed run of the
  batch, and the latest quality attempt must have passed its gate for exactly that Silver
  run, batch, profile, variant and reporting date. A failed latest attempt is never
  replaced by an older passing one, and stale evidence cannot authorize a newer Silver
  state. Quality warnings do not block.
- **Aligned snapshots only:** every compared dataset must be a complete, nonempty delivery
  of one extraction and as-of time, fully processed by that Silver run, with every current
  row from this batch; `document_id` must be unique on both sides. Otherwise the attempt
  is recorded as `BLOCKED` and no conflict is judged.
- **Rules (warnings for review):** `ARCHIVE_CONFLICT` (DMS `ACTIVE` with RMS `ARCHIVED`,
  or the reverse; `EXPIRED` with `ARCHIVED` is compatible), `MISSING_RMS` (required for
  `ACTIVE`, `ARCHIVED` and `EXPIRED`; optional for `DRAFT` and `PENDING`),
  `QUARANTINED_RMS`, `MISSING_DMS`, `QUARANTINED_DMS`, `VERSION_MISMATCH` (a version gap
  alone is not one) and `INVALID_SEQUENCE` (a decision without an earlier submission in
  the same document and workflow, ordered by timestamp and activity ID).
- **Outputs:** `silver.reconciliation_results`, one row per attempt, document and rule
  (several issues per document are allowed), and `audit.reconciliation_runs`, whose
  `STARTED`, per-rule and `COMPLETED` or `BLOCKED` rows tell a completed attempt with zero
  findings from one that never finished. Both use insert-only `MERGE`; a replay adds the
  same findings under a new `run_id` and keeps earlier attempts as history.
- **Demo:** no RMS, versions or WMS, so every comparison is `SKIPPED` and no finding is
  produced from the absent datasets.
- **Missing versus quarantined:** `MISSING_RMS` and `MISSING_DMS` mean the counterpart
  was genuinely not delivered in the complete snapshot. `QUARANTINED_RMS` and
  `QUARANTINED_DMS` mean it was delivered but rejected by Silver; the finding points to the
  quarantine row (key and reason codes), which stays unchanged. The fix differs: a missing
  registration is an RMS process gap, a quarantined one is a source data error.
- **Implementation decisions** (the architecture names no code or outcome for them):
  the `QUARANTINED_RMS` and `QUARANTINED_DMS` codes; a rejection without a submission also
  counts as `INVALID_SEQUENCE` (section 5: "flag missing submissions"); lifecycle pairs
  that section 20 does not list, such as `DRAFT` with RMS `ARCHIVED`, are not judged.

**Owner-verified results** (Databricks Free Edition, serverless, reporting date
2026-12-30; identical for each first attempt and its replay):

| Batch → namespace | Attempts | Status | Findings | Skipped rules |
|---|---|---|---:|---:|
| `demo-live-001` → `workspace.silver` | 2 | COMPLETED | 0 | 9 (demo mode) |
| `small-faulty-live-001` → `workspace.silver_small` | 2 | COMPLETED | 4 (4 documents) | 0 |

- **Full findings:** `ARCHIVE_CONFLICT` DOC000014 (REC000014, DMS `ACTIVE`, RMS
  `ARCHIVED`), `MISSING_DMS` DOC001001 (REC001001), `MISSING_RMS` DOC000010 and
  `QUARANTINED_RMS` DOC000007 (REC000007 quarantined for `INVALID_DATE`).
- **No issue found:** 998 archive comparisons (105 compatible EXPIRED/ARCHIVED), no
  quarantined DMS counterpart, no version mismatch in 1000 documents (DOC000002's gap is
  not one), no invalid sequence in 983 decisions.
- **Final SQL checks:** four completed attempts, none blocked or failed, 52 run-log rows,
  0 demo findings, 8 stored full findings (each expected finding twice, under two
  `run_id`s), no duplicate within an attempt, quality and Silver run linkage confirmed,
  both tables Delta.

Why the history grows while the findings stay the same: a finding is evidence of one
attempt, keyed by its `run_id`. A replay compares the same unchanged Silver state, so it
finds the same four issues and records them as a new attempt (4 more rows, 13 more
run-log rows) next to the first. Silver, the quarantine and the T8 results are only
read, so they do not change. Readers take the latest `COMPLETED` attempt, never the sum.
Run IDs and SQL are in [runbook sections 8.14–8.15](docs/runbook.md#815-observed-results).

## Gold Analytics

**Status (T10): implemented, tested locally, and verified on Databricks by the owner.**
The owner ran `05_gold` for the demo and full batches, with a replay of each, on
serverless compute, and checked the results with
[`sql/gold_reports.sql`](sql/gold_reports.sql):

- all four attempts `COMPLETED`;
- every recorded figure matched the locally derived expected results;
- both replays reported 0 inserted, 0 updated and 0 deleted rows for every table.

The GitHub Actions run and the merge are pending. Local tests (81, no Spark) and the live
evidence are recorded separately in
[runbook sections 9.13 and 9.15](docs/runbook.md#915-observed-results).

`notebooks/05_gold.py` builds the Gold layer for one batch and one `reporting_date`.
It writes to its own schema: `workspace.gold` for the demo and `workspace.gold_small`
for the small scenario.

| Table | Grain |
|---|---|
| `dim_department`, `dim_employee`, `dim_document` | One row per business key (latest values, no SCD2) |
| `dim_date` | One row per calendar date, whole years around every model date |
| `fact_document_activity` | One row per `activity_id` |
| `fact_document_workflow` | One row per `document_id, workflow_id` (one approval attempt) |
| `fact_document_snapshot` | One row per `reporting_date, document_id` |
| `document_summary`, `ownership_summary`, `expiry_summary`, `reconciliation_summary`, `workflow_summary`, `data_quality_summary` | One row per `reporting_date` and group |

- **Upstream gates:** Gold runs only when both of these hold:
  - the namespace's latest Silver run, quality attempt and reconciliation attempt agree
    and succeeded;
  - every current Silver row belongs to the batch.

  No older attempt is used instead of a newer failed one, and warnings do not block.
- **Reports:**
  - ownership exceptions count ACTIVE documents only;
  - expiry buckets use calendar days from the reporting date, never `current_date()`;
  - reconciliation counts come from the one selected T9 attempt, never history;
  - the mean approval time covers completed approvals only;
  - row accounting comes from the selected Silver run.
- **Grains:** every child table is aggregated per document before joining. Grains and
  totals are validated before writing and again after.
- **Replay:** each table is written with a `MERGE`. An identical replay changes no row.
  Snapshot and summary rows are replaced only for their own reporting date, so earlier
  dates are kept and no stale group remains.
- **SQL:** [`sql/gold_reports.sql`](sql/gold_reports.sql) holds read-only reports and
  validation queries.

**Definitions.**

- **Ownership exceptions** are ACTIVE documents whose owner is inactive or missing. Other
  lifecycle states are counted but never exceptions.
- **Expiry buckets** use calendar days from `reporting_date` to `expiry_date`: EXPIRED
  below 0, then 0-7, 8-30, 31-60, 61-90, LATER, and NO_DATE when there is no date.
- **Approval duration** is the time from the one submission to the one decision of an
  attempt, exact to the microsecond. Pending, invalid and ambiguous attempts have none,
  and the mean covers approvals only.
- **Snapshot and summary rows** are per reporting date. A replay of the same date
  changes only rows whose values changed, and removes vanished groups of that date only.

**Demo (`demo-live-001` → `workspace.gold`, runs `0b2360ed…` and replay `95f50b04…`),
owner-verified:**

- 10 tables; `dim_date` covers 2017-01-01 to 2027-12-31.
- Four documents: three ACTIVE and one ARCHIVED.
- DEP001 has one active `INACTIVE_OWNER` document and DEP002 one active
  `MISSING_OWNER` document. DOC004 (ARCHIVED) is not an exception.
- Two documents are LATER and two NO_DATE.
- Every reconciliation rule is `SKIPPED` with NULL measures.
- The three source datasets balance.

**Full (`small-faulty-live-001` → `workspace.gold_small`, runs `5da8b26c…` and replay
`32822f9d…`), owner-verified:**

| Result | Value |
|---|---|
| Tables, total rows | 13 tables, 17,424 rows (a sum across different grains) |
| Documents | 1000, 641 ACTIVE |
| Activity facts | 5000, matching Silver |
| Workflow attempts | 1091: 848 approved, 135 rejected, 108 pending, 0 invalid, 0 ambiguous |
| Ownership exceptions | DOC000005 (DEP009, `INACTIVE_OWNER`), DOC000006 (DEP007, `MISSING_OWNER`) |
| Expiry | EXPIRED 161, 0-7 0, 8-30 1, 31-60 12, 61-90 10, LATER 481, NO_DATE 335 |
| Reconciliation | 4 findings from the one applicable attempt: `ARCHIVE_CONFLICT`, `MISSING_DMS`, `MISSING_RMS` and `QUARANTINED_RMS`, 1 each |
| Row accounting | 9610 received = 9608 accepted + 1 duplicate + 0 superseded + 1 rejected; six datasets balanced |
| SQL checks | No grain, total, duration, date, reconciliation or accounting discrepancy |

Mean approval durations were not recorded live, so only their local expectations exist
(runbook 9.13). Not claimed:

- incremental processing;
- controlled publication;
- live failure recovery;
- the scale profile and performance;
- production readiness.

Setup, widgets, expected results, verification SQL and limitations are in
[runbook section 9](docs/runbook.md#9-databricks-gold-analytics-t10).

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
in-memory fake database, so neither needs MySQL or credentials. The extraction tests use
a fake MySQL connection, scripted HTTP responses and the real RMS API called in-process,
so they need no database, running server or network either. The Bronze tests
(`test_bronze_support.py`) run the notebook logic against batches built in temporary
folders and an in-memory store. They need no Spark, Delta or Databricks, and they do not
stand in for a Databricks run. The Silver tests (`test_silver_support.py`) run the
Silver rules through the pure-Python reference engine, including the real extraction and
Bronze reader chain for the demo and small batches, replay and preflight. They need no
Spark either, and they are not a Databricks run. The quality tests
(`test_quality_support.py`) evaluate Silver states from the same chain and from small
synthetic batches: every rule, the 5 % and 98 % boundaries, empty and zero-change feeds,
missing evidence, replay, isolation and preflight. The write-path tests
(`test_quality_spark_write.py`) run the real `quality_spark` results write against a
minimal pyspark stand-in that checks value types; they are not a Spark or Delta run
either. The reconciliation tests (`test_reconcile_support.py`) run the T9 reference
engine on the demo, clean full and faulty full fixtures from the same chain (checking the
findings against the injected fault keys) and on small synthetic cases for every rule,
upstream gate, alignment check, replay and preflight; `test_reconcile_spark_write.py`
runs the real `reconcile_spark` writes against the same stand-in. The Gold tests
(`test_gold_support.py`) build the Gold model from the demo and faulty full fixtures
through the same chain, comparing it with independent counts. They also cover every
expiry boundary, workflow case, upstream gate, replay, reporting date and preflight.
`test_gold_spark_write.py` runs the real `gold_spark` writes against the stand-in,
extended with a fake Gold `MERGE`.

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

**Planned acceptance criteria. The demo is not complete yet.** Progress so far:

- **Fixture:** its source fixture and expected results are generated by
  `python -m data_generator --profile demo` (T3).
- **Extraction:** its three-input batch is produced by
  `python -m ingestion extract --profile demo` (T5; live batch `demo-live-001` verified
  locally with 2 / 3 / 4 records).
- **Bronze:** that batch was uploaded to Databricks by hand and loaded into Bronze, and
  an identical replay inserted zero rows (T6, owner-verified).
- **Silver:** `02_silver` ran on Databricks for that batch (T7, owner-verified): four
  current documents, DOC001 `INACTIVE_OWNER` and DOC003 `MISSING_OWNER`, and an identical
  replay inserted and updated nothing.
- **Quality:** `03_quality` ran on Databricks for that batch (T8, owner-verified): the
  gate passed, with DOC001 (inactive owner), DOC003 (missing owner) and owner
  completeness 0.75 as review warnings, and a replay gave identical results.
- **Reconciliation:** `04_reconcile` ran on Databricks for that batch (T9,
  owner-verified): every comparison `SKIPPED` (no RMS, versions or WMS in the demo), a
  completed attempt with zero findings, and a replay with the same result.
- **Gold:** `05_gold` ran on Databricks for that batch (T10, owner-verified). The
  ownership report shows one active `INACTIVE_OWNER` document in DEP001 and one active
  `MISSING_OWNER` document in DEP002, with DOC004 excluded. A replay changed no row.
- **Publication:** not built (T12), so the demonstration is not complete.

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
| T4 | Mock RMS FastAPI: pagination, timestamp filters, document lookup | Completed (merged, PR #9) |
| T5 | Source extraction, batch manifests and independent verification | Completed (merged, PR #10) |
| T6 | Databricks batch preflight and Bronze loads | Completed (verified on Databricks by the owner; merged, PR #11) |
| T7 | Databricks Silver: cleaning, validation, deduplication, quarantine, owner flags | Completed (verified on Databricks by the owner; merged, PR #12) |
| T8 | Data quality checks, quality gates and `audit.data_quality_results` | Completed (verified on Databricks by the owner; merged, PR #13) |
| T9 | Cross-system reconciliation and `silver.reconciliation_results` | Completed (verified on Databricks by the owner; merged, PR #14) |
| T10 | Gold dimensional model and business reports | Current: implemented, tested locally and verified on Databricks by the owner; GitHub Actions run and merge pending |
| T11–T14 | Incremental runs, failure recovery, measured optimization and reproducible demo guide | Planned |

Phase 0 checked the environment and individual tools only. Bronze, Silver and the
quality checks, reconciliation and Gold run on Databricks, but controlled publication
has not been built, so the end-to-end pipeline is not complete.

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
