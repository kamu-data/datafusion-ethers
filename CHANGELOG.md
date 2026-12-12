# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [56.0.0] - 2026-12-11
### Changed
- Upgraded to `datafusion v56`

## [55.1.0] - 2026-10-09
### Changed
- Upgraded to `alloy v2`

## [55.0.0] - 2026-09-28
### Changed
- Upgraded to `datafusion v55`

## [54.0.0] - 2026-06-09
### Changed
- Upgraded to `datafusion v54`

## [53.0.2] - 2026-05-22
### Changed
- Use `alloy` sub-crates directly instead of the meta-crate to reduce bloat

## [53.0.1] - 2026-05-19
### Added
- Added `eip712` feature

## [53.0.0] - 2026-03-24
### Changed
- Upgraded to `datafusion v53`

## [52.0.0] - 2026-01-16
### Changed
- Upgraded to `datafusion v52`

## [51.0.0] - 2025-12-19
### Changed
- Upgraded to `datafusion v51`

## [50.0.0] - 2025-09-17
### Changed
- Upgraded to `datafusion v50`

## [49.1.0] - 2025-09-16
### Added
- `use_block_timestamp_fallback` config option allows to interpolate `block_timestamp` for providers that don't return timestamp info as part of `eth_getBlocks` results
- `schema_nam` config option
- Examples for querying Ethereum and PEAQ networks
### Changed
- The RPC client is now using `alloy::AnyNetwork` for compatibility with more EVM networks
- Improved error handling of solidity signature parsing

## [49.0.0] - 2025-08-01
### Changed
- Upgraded to `datafusion v49`
- Upgraded to rust 2024 edition

## [48.0.0] - 2025-06-15
### Changed
- Upgraded to `datafusion v48`

## [47.1.0] - 2025-05-25
### Changed
- Upgraded to `alloy v1`

## [47.0.0] - 2025-04-21
### Changed
- Upgraded to `datafusion v47`

## [46.0.0] - 2025-03-16
### Changed
- Upgraded to `datafusion v46`

## [45.0.0] - 2025-02-07
### Changed
- Upgraded to `datafusion v45`

## [44.0.0] - 2025-01-09
### Changed
- Upgraded to latest versions of `datafusion` and `alloy`

## [43.0.0] - 2024-11-08
### Changed
- Upgraded to latest versions of `datafusion` and `alloy`

## [42.0.0] - 2024-09-17
### Changed
- Upgraded to latest versions of `datafusion` and `alloy`

## [38.2.0] - 2024-06-07
### Changed
- Fully migrated from deprecated `ethers` to `alloy` crate

## [38.1.1] - 2024-06-05
### Changed
- Minor linter fixes

## [38.1.0] - 2024-06-05
### Added
- `RawLogsStream` resumable filtered log stream
- New transcoder types:
  - `EthRawLogsToArrow` - converts raw log data into Arrow record batches
  - `EthDecodedLogsToArrow` - converts decoded log data into Arrow record batches
  - `EthRawAndDecodedLogsToArrow` - given raw log data and an event type and produces Arrow record batches with raw data columns and with decoded event columns 
- Fallible `eth_try_decode_event` UDF

## [38.0.0] - 2024-05-28
### Added
- Initial release
