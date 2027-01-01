# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
No versions have been released yet.

## [Unreleased]

### Added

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

### Fixed

- `RECORDS_API_URL` validation now requires a hostname and rejects explicit ports that
  are non-numeric, empty, zero, negative or above 65535, as well as malformed URLs.
  Previously only the network-location part was checked, so `http://:8000` and
  `http://127.0.0.1:99999` were accepted. Error messages no longer include the URL,
  because it could embed credentials (T1.5).
