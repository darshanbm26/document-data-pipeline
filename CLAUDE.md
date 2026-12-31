# CLAUDE.md

Permanent instructions for Claude Code sessions in this repository.
Detailed specifications live in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
(Design v2). This file records how to work; the architecture records what to build.

## 1. Project Overview

- **Project:** Enterprise Document and Records Management Data Pipeline (`document-data-pipeline`).
- **Organization:** Aarohan Insurance, a fictional insurance company. All data is synthetic.
- **Purpose:** an end-to-end data engineering pipeline that combines document metadata
  from four simulated systems and reports issues for human review.
- **Sources (4 systems, 6 datasets):**
  - EMS (daily CSV): `departments`, `employees`
  - DMS (MySQL): `documents`, `document_versions`
  - RMS (paginated REST API): `records`
  - WMS (JSON lines): `document_activities`
- **Layers:** Bronze (raw + metadata), Silver (cleaned, validated, reconciled),
  Gold (analytical dimensions, facts and summaries) on Databricks Delta tables.
- **Business problems:** documents with no active owner, documents missing from the
  records system, archive/lifecycle conflicts, version mismatches and delayed approvals.
- The pipeline never edits source applications to resolve disagreements.

## 2. Architecture and Scope

- Always read `docs/ARCHITECTURE.md` before implementing a task; it is the central specification.
- Inspect existing work before making changes.
- Implement only the explicitly assigned task. Do not start future tasks automatically.
- Do not add features, libraries, frameworks or architectural changes without explicit authorization.
- Do not modify `docs/ARCHITECTURE.md` unless explicitly requested.
- Report genuine specification conflicts or unresolved requirements instead of guessing.
- Prioritize the first working demonstration (architecture sections 1, 8 and 9).
- Follow the delivery order (section 7), boundaries (section 8) and task acceptance
  criteria (section 24).
- Never claim completion of functionality that has not been built and verified.

## 3. Development Environment

- Windows with WSL 2 Ubuntu 24.04; VS Code connected to WSL.
- Python 3.12 in the project-local `.venv`.
- MySQL 8.0 (local, see architecture section 2 and 11).
- Databricks Free Edition for PySpark and Delta Lake.
- Git, GitHub and GitHub CLI (`gh`).
- Dependencies: `requirements.txt` (direct) and `requirements-lock.txt` (pinned, reproducible).

Rules:

- Use the existing `.venv` for local Python commands (e.g. `.venv/bin/python`, `.venv/bin/pytest`).
- Never install Python packages globally.
- Do not install additional dependencies or change dependency versions unless assigned.
- Follow the existing requirements / lock-file approach.
- Use Linux-compatible commands and paths.
- Do not hardcode machine-specific absolute paths in implementation code.

## 4. Local and Cloud Execution

| Local WSL | Databricks |
|---|---|
| Synthetic data generation | PySpark processing |
| MySQL database operations | Delta Lake operations |
| FastAPI mock RMS service | Bronze processing |
| Source extraction and batch manifests | Silver processing |
| Local file processing | Gold processing |
| Local automated tests | Cloud-specific verification |

- Respect the manual upload boundary: batches go from `data/extracted/<batch_id>/`
  to a Databricks volume by hand (sections 2 and 15).
- Databricks cannot reach WSL `localhost`. Never expose laptop services publicly.
- Do not introduce automatic cloud connectivity unless assigned.
- Clearly separate locally verified results from checks that still need Databricks.
- Never claim cloud execution success without actual evidence.
- Always distinguish planned functionality from implemented functionality.

## 5. Git Workflow

The repository owner uses a manual feature branch and GitHub pull request workflow.
Branch naming: `feature/tN-M-short-description` (section 25).

- Run `git status` and `git branch --show-current` before starting each task.
- The owner normally creates and switches to the feature branch before the session.
  Verify it matches the assigned task.
- Do not create or switch branches unless explicitly instructed.
- Never work directly on `main` for implementation tasks.
- Stop and report unexpected existing changes before proceeding. Never discard user changes.
- Never perform destructive Git operations.
- Never automatically stage, commit, push, merge, delete branches, create pull requests
  or modify Git configuration.
- Perform Git write operations only when explicitly authorized.

Standard workflow:

1. Owner creates the feature branch.
2. Claude Code verifies the branch and repository state.
3. Claude Code implements the assigned task.
4. Claude Code runs relevant verification.
5. Claude Code provides a completion report (section 11 below).
6. Owner reviews changes.
7. Owner stages and commits.
8. Owner pushes the feature branch.
9. Owner creates a GitHub pull request.
10. Owner reviews and merges the pull request.
11. Owner synchronizes local `main`.
12. Owner starts the next task.

## 6. Coding Standards

- Write clean, readable, maintainable Python and SQL; follow PEP 8.
- Use meaningful names and type hints where appropriate.
- Use clear, specific error handling.
- Avoid unnecessary abstractions, duplicated business logic and overengineering.
- Keep configuration separate from implementation (`config/`, environment variables).
- Prefer small reusable functions.
- Use parameterized SQL for dynamic values and allowlisted table names (section 11).
- Follow the folder responsibilities in architecture section 10; create directories
  only with their first useful file.
- Design processing for safe reruns and idempotency.
- Avoid unnecessary hardcoded values.
- Log useful progress without exposing sensitive information.
- Comment important business decisions and complex processing logic.
- Keep code understandable for a developer learning data engineering.

## 7. Data Engineering Rules

- Use only synthetic data (seed 42, configurable reference date; section 4 and 13).
- Preserve the six source dataset contracts, primary identifiers and relationships (section 3, 12).
- Bronze preserves raw source values plus batch and source metadata (sections 5, 17).
- Silver cleans, validates, deduplicates and reconciles (sections 5, 18, 20).
- Gold produces analytical datasets at the defined grain (sections 6, 21).
- Respect table grain; aggregate before joining to prevent row multiplication.
- Preserve genuine historical document versions and distinct events.
- Maintain traceability with batch IDs, run IDs and source metadata.
- Never silently discard invalid records: quarantine them with reasons (section 19).
- Follow reconciliation, quality-gate and audit rules (sections 19, 20).
- Follow incremental processing, watermark and recovery rules (section 22).
- Repeated processing must not create unintended duplicates.
- Distinguish business exceptions (e.g. `INACTIVE_OWNER`, kept in Silver) from invalid
  source records (rejected to quarantine).
- Never modify source system records to resolve reconciliation differences.
- Validate record counts and relationships between stages
  (`received = accepted + duplicate + superseded + rejected`).
- Use the first demo acceptance fixture in section 9 as the first target. Never label
  the three-input demo a completed six-input run.

Refer to `docs/ARCHITECTURE.md` for schemas, business rules, thresholds and processing details.

## 8. Security and Credential Management

- Never hardcode passwords, tokens or credentials; read them from the environment (section 11).
- Never expose secrets or connection strings in logs, terminal output or completion reports.
- Do not read or print credential files, `.env`, SSH keys or private configuration unnecessarily.
- Never commit `.env` files, `.venv`, `.vscode/` settings, SQLTools `*.session.sql` files,
  generated datasets or notebook output. Respect `.gitignore`.
- Document configuration in `.env.example` (once that task is implemented) using placeholders
  and a blank password.
- Never use real company data, internal company code or actual customer information.
- Never run destructive database commands (DROP, TRUNCATE, reset) without explicit authorization.
  Never reset a populated database automatically.
- Do not modify unrelated databases, tables, schemas or cloud resources.

## 9. Testing and Verification

- Use pytest for tests and Ruff for linting (`ruff check`) and formatting (`ruff format --check`).
- Run relevant tests after implementation when available.
- Never report tests as passed unless actually executed; never invent results.
- Report skipped tests with reasons and report failures honestly.
- Do not weaken tests just to make them pass.
- Validate record counts, data quality rules and expected outputs against fixtures.
- Test failure handling and repeated execution (replay) where relevant.
- Match acceptance criteria in architecture section 24.
- Use small deterministic synthetic datasets where appropriate.
- Distinguish local tests from Databricks verification; never infer cloud success from local tests.
- Verify that unrelated files remain unchanged and avoid modifying unrelated resources.

## 10. Documentation and Changelog

- Keep documentation consistent with actual progress.
- Update `CHANGELOG.md` for implementation tasks once it exists, within task scope.
- Update `README.md` when relevant to the assigned task.
- Never document planned functionality as completed.
- Never invent performance improvements or benchmark results (section 23).
- Document important configuration and execution steps, including manual upload steps.
- Respect task-specific file modification restrictions.
- Do not change architecture decisions without authorization.

## 11. Task Completion Report

End every implementation task with a structured report:

1. Task ID and title.
2. Current Git branch.
3. Summary of implementation.
4. Files created.
5. Files modified.
6. Important implementation decisions and why.
7. Commands executed.
8. Tests executed and actual results.
9. Acceptance criteria checklist.
10. Pending verification (WSL or Databricks) and limitations.
11. One small, reproducible example useful for interview preparation.
12. Suggested Git commit message.
13. Confirmation that no automatic stage, commit or push was performed, unless authorized.

Keep explanations clear for someone learning data engineering.
