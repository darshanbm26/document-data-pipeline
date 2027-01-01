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
| SQL | MySQL DDL and queries, Databricks reporting and reconciliation | Local WSL and Databricks | Planned |
| Pandas | CSV processing and tabular transformations | Local WSL | Installed, smoke-tested |
| NumPy | Seeded numeric generation | Local WSL | Installed, smoke-tested |
| Faker | Deterministic synthetic data generation | Local WSL | Installed, smoke-tested |
| MySQL 8.0 | DMS source database | Local WSL | Connectivity verified |
| MySQL Connector/Python | MySQL connectivity from Python | Local WSL | Connectivity verified |
| SQLAlchemy | Database access layer for MySQL extraction | Local WSL | Installed |
| FastAPI | Mock RMS REST API | Local WSL | Installed, smoke-tested |
| Uvicorn, Pydantic | API server and response models | Local WSL | Installed |
| Requests | Paginated API extraction | Local WSL | Installed |
| PyArrow | Parquet export of database extracts | Local WSL | Installed, smoke-tested |
| python-dotenv | Loading local configuration from an ignored `.env` file | Local WSL | Installed |
| PySpark | Distributed processing of Bronze, Silver and Gold | Databricks | Smoke-tested |
| Databricks | Cloud compute, volumes and managed tables | Databricks | Smoke-tested |
| Delta Lake | Bronze, Silver, Gold and audit tables | Databricks | Smoke-tested |
| Pytest | Automated unit tests | Local WSL | Configured, configuration tests in place |
| HTTPX | API tests through FastAPI's test client | Local WSL | Installed |
| Ruff | Linting and format checks | Local WSL | Configured in `pyproject.toml` |
| Git and GitHub | Version control, feature branches and pull requests | Local WSL and GitHub | In use |
| GitHub Actions | Pull request lint, format and test automation | GitHub | Workflow added, first GitHub run pending |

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
├── .github/
│   └── workflows/
│       └── ci.yml             # GitHub Actions CI: lint, format check and unit tests
├── config/
│   ├── __init__.py
│   └── settings.py            # Non-secret defaults, environment parsing and validation
├── docs/
│   └── ARCHITECTURE.md        # Design v2 project specification
├── tests/
│   └── unit/
│       └── test_settings.py   # Unit tests for config/settings.py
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
| `docs/` | Runbook, data dictionary and demo evidence (in addition to the architecture) |
| `database/` | Ordered MySQL DDL and read-only verification queries |
| `data_generator/` | Profiles, linked generators, injected faults and expected answers |
| `api/` | FastAPI service and response models |
| `ingestion/` | MySQL, API, CSV and JSON readers and the manifest writer |
| `notebooks/` | Numbered Databricks Python notebook sources |
| `sql/` | Reporting and reconciliation queries |
| `tests/` | More unit tests and small synthetic fixtures as components are built |
| `data/generated/`, `data/extracted/` | Generated fixtures and batch exports (ignored by Git) |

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

Instructions for database setup, data generation, source extraction and Databricks
will be added as each part is built.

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
shows the latest result on `main`. It may show no status until the workflow has been
merged and has run on `main`.

## First Working Demonstration

**Planned acceptance criteria. The demo has not been run yet.**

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
| T1.6 | GitHub Actions for pull request checks | Current: workflow implemented locally, GitHub run pending |
| T2–T3 | MySQL DDL and deterministic synthetic data generator | Planned |
| T4–T6 | Mock RMS API, extraction with manifests and Bronze loads | Planned |
| T7–T10 | Silver, data quality, reconciliation and Gold reports | Planned |
| T11–T14 | Incremental runs, failure recovery, measured optimization and reproducible demo guide | Planned |

Phase 0 checked the environment and individual tools only. The end-to-end pipeline has not
been built.

## Documentation

- [Architecture](docs/ARCHITECTURE.md): full design and implementation specification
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
