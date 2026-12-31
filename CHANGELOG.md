# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
No versions have been released yet.

## [Unreleased]

### Added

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
