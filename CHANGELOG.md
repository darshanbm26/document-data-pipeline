# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
No versions have been released yet.

## [Unreleased]

### Added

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
