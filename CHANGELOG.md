
# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]
### Added
- `SushiException` has a new optional keyword argument `http_status_code` (exposed as the `http_status_code` attribute) holding the HTTP status code of the response which caused it (`None` when the data did not come from an HTTP response)
- `Sushi5Client.validate_data` and `CounterError.raise_me` accept an optional `http_status_code` argument which is passed to the raised `SushiException`
### Changed
- `SushiException` raised for data in an incorrect format carries only the first 64 KiB of the data as its `content`
- a JSON list of errors and a JSON object without a report header are parsed with `ijson` instead of being loaded into memory at once (invalid JSON in these cases now raises `ijson.IncompleteJSONError` instead of `json.JSONDecodeError`)
### Fixed
- leading whitespace of downloaded data is skipped in chunks instead of byte by byte
- strict mode of COUNTER 5 reports checks all dates during download (it stopped at the first valid record, so out-of-range dates placed after it were detected only when the records were read); non-strict mode no longer reads the whole report to find out whether any data are present

## [5.6.1] - 2026-11-18
### Fixed
- lower the version of chardet in order to avoid problems with Shift-JIS encoding

## [5.6.0] - 2026-11-05
### Added
- detect Cloudflare challenges from the `cf-mitigated: challenge` response header, which Cloudflare documents as the reliable signal for all Challenge Page types; the HTML markers are still used for block pages and as a fallback

## [5.5.0] - 2026-11-02
### Added
- detect pages of anti-bot systems (block pages and browser challenges) and report them as `AntibotBlockError` (a subclass of `TransportError`) with the detected `provider` (currently only Cloudflare is supported)

## [5.4.3] - 2026-10-27
### Added
- github CI workflow
### Changed
- dependencies updated

## [5.4.2] - 2026-08-04
### Fixed
- parsing of IR and IRM1 for C51 when Item_ID field is missing

## [5.4.1] - 2026-06-12
### Fixed
- raise an exception when sushi server returns unexpected status code (e.g. 300)

## [5.4.0] - 2026-06-01
### Changed
- only one date format should be used (no fallback)

## [5.3.1] - 2026-04-21
### Added
- handle date checks (strict=True/False) during download phase

## [5.3.0] - 2026-04-20
### Added
- check that when NIGIRI_LONG_DATE_FORMAT_FIRST is not used that entire month is used (based on Report_Filters)

## [5.2.0] - 2026-04-14
### Added
- skip records with date which is out of range (or raise Exception in strict mode)

## [5.1.1] - 2026-04-10

### Fixed
- Report.record_found should be False when report contains all data with wrong date

## [5.1.0] - 2026-03-03

### Added
- nigiri can query /reports endpoints

## [5.0.1] - 2026-01-26

### Fixed
- allow URI title identifier for DR reports

## [5.0.0] - 2026-01-14

### Changed
- updated celus-pycounter to 5.0.0
- drop support for older version of python (oldest supported is 3.12)

## [4.2.2] - 2025-12-15

### Fixed
- make sure that output of regular attempt and fallback won't get mixed

## [4.2.1] - 2025-12-10

### Fixed
- date format fallback hardening (1000 will also trigger fallback)

## [4.2.0] - 2025-12-03

### Added
- add C51 IR_M1 report support

### Fixed
- remove extra_params.attributes_to_show from Counter5IRM1Report class - it should be empty

## [4.1.2] - 2025-08-25

### Fixed
- do not process parent data for IR_M1

## [4.1.1] - 2025-08-11

### Fixed
- Customer_ID is not required field for C5 responses

## [4.1.0] - 2025-06-26

### Added
- configurable User-Agent


## [4.0.6] - 2025-04-11

### Changed
- dependencies updated

## [4.0.5] - 2025-02-19

### Fixed
- quickfix missing output if both long and short date versions return 3020

## [4.0.4] - 2025-02-17

### Fixed
- accept both numeric and string Code in exception when performing date format fallback


## [4.0.3] - 2025-02-11

### Fixed
- added NIGIRI_LONG_DATE_FORMAT_FIRST env var to determine which data format should be tried first (default=short)


## [4.0.2] - 2025-02-05

### Fixed
- retry request when invalid date occurs (3020) and remove NIGIRI_SHORT_DATE_FORMAT related stuff


## [4.0.1] - 2025-01-22

### Fixed
- use long date format by default when quering sushi servers
- bump poetry version to be compatible with python 3.8
- requestor_id is optional and customer_id mandatory
- remove doubled `r51/r51` -> `r51` from download url of C5.1


## [4.0.0] - 2024-12-12

### Changed
- use proper params for C5.1 downloads and alter params workflow


## [3.1.1] - 2024-12-03

### Fixed
- fix: get_date_range function should include end_month


## [3.1.0] - 2024-11-18

### Added
- Support for COUNTER 5.1
- allow nigiri-csv to accept file paths

### Changed
- Unsing dateutil instead of dateparser


## [3.0.2] - 2024-07-01

### Added
- Author.name normalization


## [3.0.1] - 2024-06-17

### Fixed
- Identifier is not mandatory in C5 jsons


## [3.0.0] - 2024-06-11

### Added
- CounterRecord.item_authors and CounterRecord.item_publication_date

### Changed
- using dataclasses for CounterRecord.title_ids and CounterRecord.item_ids


## [2.2.1] - 2024-05-10

### Fixed
- header extraction of stringified input


## [2.2.0] - 2024-05-10

### Added
- autofill Counter5ReportBase.header in Counter5ReportBase.fd_to_dicts function


## [2.1.0] - 2024-04-16

### Added
- Parent_Data_Type dimension for IR reports
- make_download_url and make_download_params functions for Sushi5Client


## [2.0.0] - 2024-03-18

### Added
- cli application to download reports
- get_months function for C5 json, C5 tabular and celus formats
- support to process and download IR report

### Changed
- structure of CounterRecord (added item and item_ids)


## [1.3.3] - 2023-11-13

### Fixed
- fix crash when some item in C5 report does not have Performance key

### Changed
- use celus-pycounter instead of pycounter

## [1.3.1] - 2023-06-05

### Changed
- pycounter was bumped to newer version in order to process time when the harvest was run more properly

### Fixed
- formatting of an error message was fixed


## [1.3.0] - 2023-02-16

### Fixed
- nigiri-csv binary used older API

### Added
- handle sushi errors inside responses whit 500 status code


## [1.2.1] - 2022-11-08

### Fixed
- use csv detection while parsing Counter5TabularReport


## [1.2.0] - 2022-11-04

### Fixed
- CounterRecord.start and CounterRecord.end are converted to datetime.date during the parsing

### Added
- added functions for detecting csv encoding and dialect


## [1.1.1] - 2022-07-28

### Fixed
- creation of CounterRecord during C4 parsing (test added)


## [1.1.0] - 2022-07-22

### Added
- code which is used to parse celus format from CSV file


## [1.0.0] - 2022-07-22

### Changed
- CounterRecord can be imported from package root
- CounterRecord is a dataclass now
- added organization field to CounterRecord

### Added
- added as_csv function to serialize CounterRecord


## [0.1.0] - 2022-07-20

### Added
- code moved from celus project
