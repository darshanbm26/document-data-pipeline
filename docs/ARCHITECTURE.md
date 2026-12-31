# Document data pipeline

Design v1 • Aarohan Insurance (fictional) • Owner Darshan B M

## 1. Goal and first demo

An operations analyst needs to know which documents have no active owner, which are missing from the records system and which approvals are delayed. The pipeline combines metadata from four simulated systems. It never reads real policy files or changes operational records to resolve disagreements.

Phase 0 verified individual tools. The transfer from WSL to Databricks and the full pipeline are still to be built. Start with a small working example before scaling.

For the first demo, load departments, employees and documents. Show one active document whose owner resigned. Keep the document in Silver, flag INACTIVE_OWNER and count it once in the department's Gold report. Replay the same batch and show unchanged counts. Then extend the pipeline to all six datasets.

## 2. Where the code runs

- WSL Ubuntu, Python 3.12 and .venv run the generator, MySQL client, FastAPI, extraction and local tests. Use requirements-lock.txt to reproduce this environment.
- MySQL runs on 127.0.0.1 port 3306 in document_management_db. Use pipeline_user for development. Supply credentials via an ignored .env file. Never log passwords or connection strings.
- The mock API reads a separate synthetic records file. Only the generator and API access that file. The extractor calls the API over local HTTP.
- Export batches to data/extracted/<batch_id>/ with a manifest. Initially upload the folder contents manually to a Databricks volume. Confirm permission to create or use a volume and schemas first. Record the actual volume path in configuration. Cloud notebooks cannot use the laptop's localhost.
- Databricks runs PySpark and SQL against managed Delta tables. Use the verified workspace catalog. Proposed schemas are bronze, silver, gold and audit. If schema creation is unavailable, use project-prefixed tables in an authorized schema. Keep names configurable. Never overwrite unrelated tables.
- Power BI and a separate Foundry implementation are optional after the core demo.

## 3. Source contracts

One row represents one entity or event named below. Fields ending in _id and all actor references are strings. Other fields are strings unless marked. A question mark means nullable. Use UTC timestamps, ISO dates and positive integer versions. PK means primary identifier. Enforce cross-system references in the pipeline.

| System and delivery | Dataset and grain | Small / scale target |
|---|---|---:|
| EMS daily CSV | departments, one department | 10 / 50 |
| EMS daily CSV | employees, one employee | 100 / 5,000 |
| DMS MySQL | documents, one current document | 1,000 / 100,000 |
| DMS MySQL | document_versions, one version | 2,500 / 250,000 |
| RMS paginated REST | records, one registration | 1,000 / 100,000 |
| WMS JSON lines | document_activities, one event | 5,000 / 500,000 |

### Fields

- departments — department_id PK, department_name, business_unit, department_head_id?, location, department_status, created_date DATE, last_updated TIMESTAMP.
- employees — employee_id PK, employee_name, department_id, designation, location, joining_date DATE, employment_status, exit_date DATE?, last_updated TIMESTAMP.
- documents — document_id PK, document_name, document_type, department_id, owner_id?, created_date TIMESTAMP, updated_date TIMESTAMP, expiry_date DATE?, document_status, current_version INT, file_format, file_size_kb BIGINT.
- document_versions — version_id PK, document_id, version_number INT, modified_by, modified_date TIMESTAMP, file_size_kb BIGINT, change_description?. Enforce a MySQL foreign key to documents and uniqueness on (document_id, version_number).
- records — record_id PK, document_id unique, retention_years INT, classification, archive_status, legal_hold BOOLEAN, retention_start_date DATE, retention_end_date DATE, last_updated TIMESTAMP.
- document_activities — activity_id PK, document_id, workflow_id?, version_number INT, activity_type, performed_by, activity_timestamp TIMESTAMP, nested details with previous_status?, new_status? and comments?.

Departments contain employees. Assign heads after generating employees. Owners, modifiers, heads and actors reference employee_id. Each activity references a document and version. Multiple approval attempts use separate workflow IDs.

## 4. Generation and ingestion

Use seed 42 and a configurable reference date. Generate valid linked rows first. Inject known errors into copies and keep a separate expected-errors manifest for tests only. Include a duplicated event, a resigned owner, an invalid date, a missing registration and an archive conflict. Respect MySQL constraints by injecting impossible database rows into test extracts only.

Start with full loads. Use SQLAlchemy or MySQL Connector for MySQL, Requests for GET /api/records with page and limit, pandas for CSV, and JSON lines for events. Use stable API ordering, timeouts and bounded retries. Test with both TestClient and a running Uvicorn server. Preserve source values and nested content. Use Parquet for database exports and preserve raw CSV and JSON payloads.

Record source, file, row count, checksum and batch ID in the manifest. Use an immutable batch ID for a delivery and a new run ID per attempt. Validate file presence, counts and checksums after transfer. Stop dependent processing if a required delivery is incomplete.

## 5. Delta processing

1. Bronze keeps the six source names and original values. Add _batch_id, _source_system, _source_file, _ingestion_timestamp and a stable source row position. Skip identical deliveries on replay. Reject changed content under an existing batch ID.
2. Silver uses the same six names. Trim text, map known status spellings, parse dates by source and flatten event details. Keep latest current rows by source update time. Collapse exact duplicates and quarantine conflicting ties. Preserve genuine versions and distinct events.
3. Reject missing primary IDs, invalid mandatory dates, negative sizes and nonpositive versions or retention periods. Store the original row, run ID and reasons in silver.quarantine_records. Retain documents with missing, unknown or inactive owners and flag each separately. Preserve legitimate null expiry and exit dates.
4. Compare documents with records using a full outer join on document_id. Flag missing required registrations for ACTIVE, ARCHIVED and EXPIRED documents. Flag orphan records and incompatible archive states. An expired policy may be archived. DMS owns lifecycle status, RMS owns archival and retention, EMS owns employment status and WMS owns approval events. Keep both values when they disagree. Store issues by run, document and rule in silver.reconciliation_results.
5. Check current_version against maximum valid version and detect gaps. Pair submission with subsequent approval within the same document and workflow. Flag missing submissions and conflicting sequences.

## 6. Reports and reliability

Gold dimensions cover employee, department, document and date. Facts cover one activity, one workflow attempt and one document per reporting date. Aggregate versions and events separately before joining to avoid multiplying document counts.

| Gold output | One row per reporting date and |
|---|---|
| document_summary | department and lifecycle status |
| ownership_summary | department and owner flag |
| expiry_summary | expiry bucket using expired, 0–7, 8–30, 31–60, 61–90, later or no date |
| reconciliation_summary | issue type with distinct document count |
| workflow_summary | department with pending attempts and mean completed approval time |
| data_quality_summary | source with received, accepted, duplicate, superseded and rejected counts |

Log start, end, status, counts and sanitized errors in audit.ingestion_audit. Store rule outcomes in audit.data_quality_results. Count each input row in exactly one category. Warnings belong within accepted rows. Block publication on unexplained count differences, missing feeds, duplicate Silver keys or rejection above 5% per source. Keep the previous successful report available. Thresholds are project assumptions.

Later use source timestamps for documents and records, append-only versions by modified_date, daily EMS snapshots and file checksums for activities. Re-read an overlap window for delayed changes, deduplicate and MERGE by business key. Run periodic full comparisons for older changes and deletions. Advance audit.watermarks only after successful publication. Test repeated batches, late events and failure recovery.

## 7. Delivery order and Claude Code rules

- T1.1 Commit this design. T1.2 Add CLAUDE.md. T1.3–T1.6 Set up README, CHANGELOG, MIT license, .env.example, configuration and pytest/Ruff checks.
- T2–T3 Build database scripts and deterministic fixtures. Verify keys and row counts. Use small data first.
- T4–T6 Implement the mock API, extraction and Bronze loads. Prioritize the three-source-table ownership demo before adding the remaining feeds.
- T7–T10 Build Silver, quality checks, reconciliation and Gold. Demonstrate expected issues and verify totals against fixtures.
- T11–T14 Add incremental runs, audit and scheduling, measured optimization and a reproducible demo guide. Identify manual upload steps explicitly.

Use one feature branch and GitHub pull request per task. Before editing, check branch and working tree. Implement only the requested task. Keep synthetic exports, credentials, local settings and .venv out of Git. Update CHANGELOG once present. Run applicable checks and report changed files, results and untested steps. Darshan reviews, commits, pushes and merges. Do not claim cloud execution from local tests.
