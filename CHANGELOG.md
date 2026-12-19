# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.4.0] - 2026-12-19

### Added

- **Proteomics from PDC.** `update()` loads PDC's studies, cases, diagnoses and study reports into four new tables: `pdc_studies`, `pdc_cases`, `pdc_diagnoses` and `pdc_files`. `pdc_cases.gdc_case_id` is the GDC case that PDC links each case to, and it joins `clinical.cases_case_id`. A cohort's manifest lists each patient's PDC study reports (the study-level protein and peptide tables), and `download()` fetches them into `raw/<PatientID>/Protein Assembly/<PDC file id>/`. Each report downloads once and is hard-linked into every patient in its study. `download(use_pdc=False)` skips them. If PDC is unreachable, `update()` keeps the previous PDC tables and still loads GDC's.
- **An AWS data lake** (`deploy/aws/minds-lake.yaml`). It's an optional second stack that does what `update()` and the aggregator do, but on AWS:
  - A Lambda function copies each GDC, PDC and IDC release into S3.
  - A Glue ETL job builds Parquet tables, and Glue crawlers catalog them.
  - Lake Formation governs access.
  - Athena, Redshift Serverless (through Spectrum) and Quick Sight query the tables.

  Step Functions runs the refresh every 12 hours and keeps every release. Beyond the PostgreSQL tables, the lake has `gdc_files`, `idc_series`, and cross-source `cases` and `files` tables.
- **An Athena backend for the SDK.** With `MINDS_BACKEND=athena` and `pip install "med-minds[aws]"`, `query()`, `get_tables()`, `get_columns()` and `build_cohort()` use the data lake instead of PostgreSQL. The manifest then comes from the lake's file tables, with one query per 1,000 patients instead of a GDC API call per patient. The self-hosted PostgreSQL path is unchanged and stays the default.

## [0.3.2] - 2026-12-19

### Fixed

- A GDC download that keeps failing no longer stops the others. Before, the first failed request ended that patient's downloads, and the only record was an error with a traceback for each attempt. Now the other data types and patients still download, and one message at the end lists what's missing. `GDCFileDownloader.process_cases()` returns the same list. Running the download again fetches only the missing files.
- Only errors that a retry can fix are retried: dropped connections, timeouts, HTTP 429 and 5xx, up to 5 times. A 403, which GDC returns for controlled-access files, fails at once instead of after about 2 minutes of retries.
- GDC file requests time out instead of hanging on a stalled connection.
- The GDC clinical and biospecimen exports are extracted with `tarfile`'s `data` filter, which refuses links, device files and paths outside the folder. Python no longer warns about the missing filter during `update()`.

### Added

- Releases publish to PyPI. `.github/workflows/publish.yml` runs when a GitHub release is published, and uploads through PyPI trusted publishing, with no token stored in GitHub.

## [0.3.1] - 2026-12-19

### Fixed

- A GDC file that belongs to several patients (one of TARGET's clinical spreadsheets, for example) is now in every patient's folder, as a hard link where the filesystem supports them. Before, only the first patient got it and the others got an empty folder ([#5](https://github.com/lab-rasool/MINDS/issues/5)). It's also downloaded once instead of once per patient.
- `update()` no longer triggers pandas' `FutureWarning` about downcasting in `replace` ([#10](https://github.com/lab-rasool/MINDS/issues/10)). `'--` is read as missing while the file loads.
- The note boxes on the documentation site render as boxes instead of showing a literal `[!NOTE]`.

### Added

- A `docs` extra with what `mkdocs build` needs: `pip install -e ".[docs]"`.

## [0.3.0] - 2026-12-19

### Changed

- **IDC imaging now comes through [idc-index](https://github.com/ImagingDataCommons/idc-index).** IDC retired its v1 and v2 REST APIs (they return HTTP 410), so 0.2.x finds and downloads no imaging.
  - `Aggregator` looks up the whole cohort in idc-index's bundled series index, with no API calls.
  - `IDCFileDownloader` downloads from IDC's public AWS buckets into `raw/<PatientID>/<Modality>/<SeriesInstanceUID>/`.
  - IDC manifest entries now have `series_aws_url`, `series_size_MB`, `instanceCount`, `SeriesDescription` and `file_size`. `gcs_url` and `SOPInstanceUID` are removed.
- **`update()` replaces each table instead of appending to it.** Before, every update added a second copy of every row, because the tables have no keys. Each file loads into a staging table that's swapped in at the commit, so queries keep working during an update. Rows are inserted in bulk.
- The GDC export size is GDC's count of matching cases, not a fixed 100,000.
- `DatabaseManager` connects on first use instead of at import, and raises `ConnectionError` if it can't. `MINDS_DB_HOST`, `MINDS_DB_PORT`, `MINDS_DB_USER`, `MINDS_DB_PASSWORD` and `MINDS_DB_NAME` take precedence over `.env`.
- Requires Python 3.10 or later.

### Fixed

- GDC downloads retry on errors. Before, `@retry` never ran, so a dropped connection silently left a case's files missing.
- Rerunning a download no longer crashes on files that are already organized.
- The GDC clinical and biospecimen exports retry for about 2.5 minutes instead of 10 seconds, which rides out the transient HTTP 500s GDC returns.

### Added

- `deploy/aws/`: a CloudFormation stack that runs MINDS in a private VPC, with RDS for PostgreSQL and a Session Manager-only EC2 instance that rebuilds the database every 12 hours.

### Removed

- Unused dependencies: the Google Cloud packages and their dependencies, sqlalchemy, cryptography, tqdm, hurry.filesize and others. MINDS now depends on eight packages.

### Tests

- The suite no longer calls the live GDC API or waits for retry back-off, and runs in under a second.

## [0.2.0] - 2025-01-19

### Added

#### Comprehensive Test Suite
- Added complete test coverage using pytest framework
- **test_database.py**: DatabaseManager tests (connection, queries, schema operations)
- **test_update.py**: MINDSUpdater tests (GDC downloads, extraction)
- **test_aggregator.py**: Aggregator tests (manifest generation, API calls)
- **test_downloader.py**: Downloader tests (GDC, IDC, TCIA file downloads)
- **test_cohort.py**: Cohort class tests (initialization, downloads, stats)
- **test_api.py**: Main API tests (query, get_tables, build_cohort, etc.)
- **test_integration.py**: End-to-end workflow tests
- **conftest.py**: Shared fixtures and test configuration
- **tests/README.md**: Comprehensive test documentation
- Test dependencies added to pyproject.toml: pytest, pytest-cov, pytest-mock, responses

#### IDC (Imaging Data Commons) v2 API Support
- Added **IDCFileDownloader** class with full v2 API support
- Implemented pagination support using `next_page` token for large result sets
- Added `idc_files()` method to Aggregator for querying IDC v2 API
- Added modality filtering support (include/exclude) for IDC downloads
- Support for IDC-specific metadata fields:
  - `collection_id` (lowercase, replaces Collection_ID)
  - `PatientID` (replaces Patient_ID)
  - `gcs_url` (lowercase, replaces GCS_URL)
  - `crdc_series_uuid` (replaces CRDC_Series_GUID)
  - `source: "IDC"` field to identify IDC data
- Updated manifest format to handle both old and new field names for backward compatibility
- Changed default download behavior to use IDC (`use_idc=True` by default)

### Changed

#### TCIA Deprecation
- **DEPRECATED**: TCIA (The Cancer Imaging Archive) support is now deprecated
- Added deprecation warnings to `TCIAFileDownloader` class
- Added deprecation warnings to `tcia_files()` method in Aggregator
- TCIA is no longer hosting controlled-access data due to [NIH policy changes](https://www.cancerimagingarchive.net/new-nih-policies-for-controlled-access-data/)
- Users are encouraged to migrate to IDC for all imaging data access

#### Improved Error Handling
- Enhanced `Cohort.stats()` to handle missing `file_size` gracefully using `.get()` with default value of 0
- Removed try-except block in stats calculation, replaced with safer `.get()` method
- Better handling of numpy data types in JSON serialization

#### Enhanced numpy Type Conversion
- Extended `numpy_to_python()` helper function in aggregator.py
- Added support for:
  - `np.ndarray` → list conversion
  - `np.integer`, `np.floating` → Python int/float conversion
  - `np.str_`, `np.bytes_` → Python string conversion
  - `np.bool_` → Python bool conversion
- Ensures all numpy types are properly converted before JSON serialization

#### Download System Improvements
- Updated `Cohort.download()` to accept `use_idc` parameter (default: True)
- Added deprecation warning when `use_idc=False` is used
- Modified `IDCFileDownloader.process_cases()` to read directly from manifest
- Removed redundant API calls during download phase
- Better field name handling for IDC v2 API compatibility

### Fixed

- Fixed JSON serialization errors caused by numpy data types in manifest generation
- Fixed patient_id handling in `tcia_files()` to support both list and string inputs
- Fixed manifest aggregation to properly merge GDC and IDC data sources
- Fixed API pagination logic to handle v2 API response format

### Documentation

#### README Updates
- Added prominent TCIA migration notice
- Updated installation instructions
- Updated usage examples to reflect IDC as primary imaging data source
- Added note about NIH policy changes affecting TCIA

#### Code Documentation
- Added docstrings to `Cohort.download()` method explaining parameters
- Added deprecation notices to TCIA-related classes and methods
- Updated inline comments to reflect IDC v2 API changes
- Enhanced class-level documentation for IDCFileDownloader

## [0.1.0] - 2024-10-15

### Changed
- Migrated from MySQL to PostgreSQL as database backend
- Updated database connection to use psycopg2-binary
- Updated schema queries to use PostgreSQL information_schema
- Sanitized column names (dots, spaces, hyphens → underscores)
- Updated dependencies in pyproject.toml

### Documentation
- Added PostgreSQL migration notes to README
- Updated environment setup instructions

## [0.0.8] - Previous Release

### Changed
- Updated package name to med-minds (from minds)
- Removed old distribution files

## [0.0.7] - Previous Release

### Added
- MINDSUpdater for automated data downloading from GDC
- Support for Python 3.11 and 3.12

### Changed
- Updated classifiers for broader Python version compatibility

[0.4.0]: https://github.com/lab-rasool/MINDS/compare/v0.3.2...v0.4.0
[0.3.2]: https://github.com/lab-rasool/MINDS/compare/v0.3.1...v0.3.2
[0.3.1]: https://github.com/lab-rasool/MINDS/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/lab-rasool/MINDS/compare/v0.2.1...v0.3.0
[0.2.0]: https://github.com/lab-rasool/MINDS/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/lab-rasool/MINDS/compare/v0.0.8...v0.1.0
[0.0.8]: https://github.com/lab-rasool/MINDS/compare/v0.0.7...v0.0.8
[0.0.7]: https://github.com/lab-rasool/MINDS/releases/tag/v0.0.7
