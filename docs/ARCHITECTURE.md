# Document data pipeline

Design v2 • Aarohan Insurance (fictional) • Owner Darshan B M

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

## 8. Delivery boundaries

Sections 1–7 summarize the design. Sections 8–25 specify implementation decisions. Keep this file at docs/ARCHITECTURE.md. Future stages describe planned work.

| Milestone | Deliverable | Evidence |
|---|---|---|
| First demo | Departments and employees from CSV, documents from MySQL, manual upload and three Delta layers | The fixture in section 9 passes twice |
| Full batch | Add versions, paginated API records and JSON activities | All six inputs balance and reports match fixtures |
| Reliable reruns | Incremental loads, late events, quality gates and recovery | A failed run leaves the previous report visible |
| Extensions | Scheduling, Power BI, Azure or Foundry | Separate proposals after core checks pass |

The first demo has its own three-input manifest. Never label it a completed six-input run. The project reports issues for human review. It never edits the source applications to fix them.

## 9. First demo acceptance fixture

Use reporting date 2026-12-30 UTC. Generate DEP001 Underwriting and DEP002 HR. EMP001 resigned on December 20. EMP002 and EMP003 are active. EMP001 and EMP002 belong to DEP001, EMP003 to DEP002. All documents were created before December 20. Give each version 1 and valid defaults.

| Document | Department | Owner | Lifecycle | Expected owner flag |
|---|---|---|---|---|
| DOC001 | DEP001 | EMP001 | ACTIVE | INACTIVE_OWNER |
| DOC002 | DEP001 | EMP002 | ACTIVE | VALID |
| DOC003 | DEP002 | null | ACTIVE | MISSING_OWNER |
| DOC004 | DEP002 | EMP003 | ARCHIVED | VALID |

Check four distinct Silver documents. The active ownership report must show one inactive owner in DEP001 and one missing owner in DEP002. DOC004 contributes zero active issues. Count documents, not people. Replaying identical input must leave four current documents and two active exceptions. Do not require versions, RMS or WMS for this fixture.

Example validation query for the demo, using the default schema layout

```sql
SELECT department_id, owner_flag, COUNT(*) AS affected_documents
FROM workspace.silver.documents
WHERE document_status = 'ACTIVE' AND owner_flag <> 'VALID'
GROUP BY department_id, owner_flag
ORDER BY department_id, owner_flag;
```

## 10. File ownership

| Repository path | Contents |
|---|---|
| docs/ | Architecture, runbook, data dictionary and demo evidence |
| database/ | Ordered MySQL DDL and read-only verification queries |
| data_generator/ | Profiles, linked generators, injected faults and expected answers |
| api/ | FastAPI service and response models |
| ingestion/ | MySQL, API, CSV and JSON readers, manifest writer |
| config/ | Non-secret defaults and environment parsing |
| notebooks/ | Numbered Databricks Python notebook sources |
| sql/ | Reporting and reconciliation queries |
| tests/ | Local unit tests and small synthetic fixtures |
| .github/workflows/ | Local test and lint automation |

Create directories with their first useful file. Use data/generated/ for source fixtures and data/extracted/ for exports. Keep expected answers outside upload batches. Do not commit real exports, SQLTools sessions, workspace credentials or notebook output.

## 11. Local configuration

Use Python 3.12 from .venv. Keep current dependencies. Separate test data generation from ingestion. Read MYSQL_HOST, MYSQL_PORT, MYSQL_DATABASE, MYSQL_USER, MYSQL_PASSWORD and RECORDS_API_URL from the environment. Supply non-secret defaults for 127.0.0.1, 3306, document_management_db, pipeline_user and http://127.0.0.1:8000. Leave the password blank in .env.example. Fail before connecting if required settings are missing. Use parameterized queries and allowlisted table names. Never put credentials in arguments or logs.

## 12. Source constraints

Section 3 lists the full input fields. In MySQL use VARCHAR(20) for IDs, VARCHAR(255) for document_name, VARCHAR(50) for categories and file_format, TEXT for change_description, INT for versions, BIGINT for size, DATE for expiry and DATETIME(6) for UTC timestamps. Require all fields except those marked optional. Use InnoDB and utf8mb4. Create documents before document_versions. Enforce positive versions, nonnegative sizes, referenced document existence and unique version pairs. Index (updated_date, document_id) and (modified_date, version_id). Check existing definitions on rerun and surface drift. Never reset a populated database automatically.

Use strings for IDs in all systems. Preserve leading zeroes. Use UTC ISO timestamps and YYYY-MM-DD dates at file boundaries. Preserve unknown source values in Bronze. Reject ambiguous dates unless a source-specific format exists.

## 13. Generator profiles

Implement demo, small and scale. Demo uses section 9. Small and scale use section 3 volumes before fault injection. Set the Faker and numeric random seeds, stable sort order and explicit reference date. Generate one initial version per document before distributing extra versions. Allocate events in chronological order. Use separate workflow IDs on resubmission. Appoint department heads only after employees exist.

For the full small test include a duplicate ACT row, invalid retention date, missing required RMS entry, RMS-only orphan, version gap and incompatible archive state. Record exact affected keys and expected rules. Validate clean fixtures before injecting faults. Use test exports for cases MySQL constraints prevent. Scale in chunks starting at 1,000 rows on WSL.

## 14. RMS API contract

Bind Uvicorn to loopback. GET /health returns HTTP 200 with status ok when the fixture is available. GET /api/records accepts page starting at 1, limit from 1 through 1000, and optional updated_from inclusive and updated_before exclusive UTC timestamps. Return an object with items, page, limit, total and next_page. Each item follows section 3. Return null next_page at the end. Reject invalid parameters with 422. Serve the same immutable snapshot throughout pagination. Order by last_updated then record_id. GET /api/records/{document_id} returns one item or 404.

Retry timeouts, 429 and transient 5xx responses at most three times with increasing delays. Honor Retry-After. Stop on repeated page numbers, missing keys, changed totals or incomplete counts. Never mark partial results ready.

## 15. Batch handoff

Write into data/extracted/<batch_id>/ under unique names. Include documents.parquet, employees.csv and departments.csv for demo. Full mode adds document_versions.parquet, records.jsonl and document_activities.jsonl. Use UTF-8, header rows for CSV and one JSON object per line. Write manifest.json last with profile, schema_version, batch_id, as_of_utc and files. Each file entry contains dataset, relative name, bytes, row_count and sha256. Verify hashes on original bytes before parsing. Count CSV records with a parser.

Transfer manually to the configured volume under batches/<batch_id>/. Upload manifest last. Confirm access with a tiny file first. If unavailable, document the exact permission error before choosing another transfer method. Never expose laptop services publicly.

## 16. Databricks execution order

Use the existing spark session. Pass catalog, schema mapping, volume root, profile, batch_id and reporting date explicitly. Use the tested Delta writer with default creation behavior. Avoid the unsupported explicit errorifexists string. No overwrite of shared tables.

| Notebook | Result |
|---|---|
| 00_preflight | Verify namespace, storage and manifest |
| 01_bronze | Load only verified files and count source rows |
| 02_silver | Clean departments, employees, documents, versions, records and activities in dependency order |
| 03_quality | Validate uniqueness, types, references and counts |
| 04_reconcile | Produce full-mode issues |
| 05_gold | Build and verify reports |
| 06_publish | Mark successful run and advance progress |

Demo runs only relevant checks. Record skipped checks as SKIPPED.

## 17. Bronze and replay

Use one Delta table per dataset. Store original payload or source fields plus section 5 metadata. Assign source positions before distributed processing using a deterministic reader or extraction index. Preserve identical repeated events in raw data. Compare the incoming manifest with saved delivery metadata. A replay of a completed file skips its load. For recovery use the batch, file and stable position as a unique write key. Never deduplicate across different raw deliveries by document ID.

## 18. Silver rules

Use the fields in section 3 with typed dates and timestamps. Carry batch_id and source_system for traceability. Add owner_flag to documents and is_latest_version to versions. Flatten activity details to previous_status, new_status and comments. Re-evaluate ownership when employee status changes even if the document does not change.

| Dataset | Key | Specific checks |
|---|---|---|
| departments | department_id | Map HR aliases, check ACTIVE or INACTIVE, validate heads after employees |
| employees | employee_id | ACTIVE, RESIGNED or TERMINATED. Reject exit before joining. Flag unknown department |
| documents | document_id | DRAFT, PENDING, ACTIVE, EXPIRED or ARCHIVED. Reject expiry before creation |
| document_versions | version_id and unique document/version pair | Preserve history, flag gaps and missing parents |
| records | record_id and unique document_id | Parse yes/no, true/false and 1/0. Reject unknown Boolean and inverted dates |
| document_activities | activity_id | Validate version, actor, sequence and event time |

For owner_flag use MISSING_OWNER for null, INVALID_OWNER for an unknown ID, INACTIVE_OWNER for a known inactive employee and VALID otherwise. Keep warning rows. Reconcile each completed batch against the full current state.

## 19. Quality gates and audit

Store audit.ingestion_audit by run_id and dataset with batch_id, start/end UTC, state, counts, checksum and sanitized error. Store audit.data_quality_results by run, dataset and rule with evaluated, failed, severity and threshold. Preserve rejected payloads and reason codes in silver.quarantine_records. Use row position as a fallback when business IDs are missing.

Compute received = accepted + duplicate + superseded + rejected. Include unchanged valid replay rows in accepted if reprocessed. Do not compare incremental input directly with total current table size. Apply the 5% rejection threshold separately per required nonempty source. Exactly 5% passes. A zero-change incremental feed is valid. An unexpectedly empty full snapshot blocks publication. Flag owner completeness below 98% for review.

## 20. Reconciliation decisions

Use document_id to compare DMS and RMS after confirming one current record per side. Store run_id, document_id, rule_code, source values, detection time and severity in silver.reconciliation_results. Multiple distinct issues per document are allowed.

| Observation | Outcome |
|---|---|
| DMS ACTIVE and RMS ARCHIVED, or DMS ARCHIVED and RMS ACTIVE | ARCHIVE_CONFLICT |
| DMS EXPIRED and RMS ARCHIVED | Compatible |
| DMS DRAFT or PENDING without RMS | Registration optional |
| Required RMS missing after complete feed | MISSING_RMS |
| RMS without DMS document | MISSING_DMS |
| Current version differs from maximum history | VERSION_MISMATCH |
| Approval without submission in the same workflow | INVALID_SEQUENCE |

If a counterpart was quarantined, report that separately from an absent source row. Compare only aligned snapshots. Report delayed feeds before judging conflicts.

## 21. Analytical model

Build dim_employee, dim_department and dim_document keyed by business ID with latest descriptive fields. Use dim_date keyed by calendar date. Preserve historical ownership and department on dated snapshots. No claim of full historical employee tracking.

| Fact | Unique grain | Measures and references |
|---|---|---|
| fact_document_activity | activity_id | document, actor, event date, event type |
| fact_document_workflow | document_id and workflow_id | submission and decision times, outcome, elapsed seconds |
| fact_document_snapshot | reporting_date and document_id | department, owner, lifecycle, expiry, owner flag |

Use section 6 report names. Approval averages include only completed approvals. Pending means submitted without terminal decision. Count distinct affected documents per reconciliation rule. Report unknown expiry separately and use calendar days from the fixed reporting date.

## 22. Failure recovery and incremental runs

Capture a fixed upper time boundary per source. Read from the prior successful watermark minus a configurable overlap, initially 24 hours, to the exclusive upper boundary. Use UTC. Capture source times and key for deterministic ordering. Keep newer state when late records arrive. Detect hard deletes only through explicit tombstones or a validated full comparison.

Allow one publisher at a time. Stage reports by run_id and expose only runs marked successful through a shared publication record. Keep prior successful runs readable. Record source boundaries with the successful run so a crash before watermark refresh can be recovered. Mark failures with stage and retry instructions. Test a simulated failure immediately before publication and replay it.

## 23. Tests and performance

Use pytest for fixtures, API pagination, manifest mismatch, duplicate handling and failure recovery. Run Ruff check and format check on Python sources. CI uses synthetic fixtures and no personal credentials. Exercise MySQL and Delta independently and record actual results in docs/runbook.md. Never infer cloud success from local tests.

Measure the same fixed input before and after one change. Capture runtime, rows read, output counts and relevant explain-plan differences. Try early column selection and small dimension joins. Keep optimizations only with evidence and equal results.

## 24. Task acceptance checklist

| Task | Done when |
|---|---|
| T1.1 | Architecture reviewed and merged |
| T1.2 | Root CLAUDE.md references this file and records repository rules |
| T1.3 | README, changelog, MIT license and directory map agree with actual progress |
| T1.4 | .env.example is secret-free and missing settings produce clear errors |
| T1.5 | Local pytest and Ruff commands pass on initial configuration tests |
| T1.6 | GitHub Actions runs those checks on a pull request |
| T2 | MySQL DDL works twice and invalid version pairs fail |
| T3 | Deterministic generator reproduces linked fixtures |
| T4 | API pagination, invalid input and last page tests pass |
| T5 | Verified batch manifest matches exported files |
| T6 | Bronze counts match the manifest on first run and replay |
| T7 | Silver keeps correct current rows and versions |
| T8 | Known quality faults are detected and counts balance |
| T9 | Missing and conflicting records match expected keys |
| T10 | Gold totals and approval durations match the fixtures |
| T11 | Incremental update and rerun produce identical final state |
| T12 | Failed run preserves prior output and logs recovery evidence |
| T13 | Performance comparison includes output equality |
| T14 | Fresh setup and demo steps work from the runbook |

For the early demo take only the relevant parts of T2, T3, T5, T6, T7, T8 and T10. Leave full task completion open until all required inputs pass. Do not wait for CI automation to begin the demo.

## 25. Claude Code handoff

Use feature/t1-2-claude-instructions next. For later tasks use feature/tN-M-short-description. Follow section 7. Read this file and inspect existing work before making changes. Stay within the named task and list exactly which files changed. Explain the main implementation decision and provide one small example Darshan can reproduce. Do not add libraries, publish, merge or modify cloud resources outside the assigned task. Separate verified results from checks still required in WSL or Databricks.
