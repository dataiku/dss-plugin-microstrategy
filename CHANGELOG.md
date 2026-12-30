# Changelog

## Version 1.4.0 - Enhancement release - 2026-12-28

- Added supported Python versions: 3.12, 3.13, 3.14
- Makefile cleanup: release_info.json lines removed
- Added setuptools<82.0.0 to requirements
- Updated tags

## [Version 1.3.0](https://github.com/dataiku/dss-plugin-microstrategy/releases/tag/v1.3.0) - Feature release - 2023-04-19

- Add URL selector in the credential preset

## [Version 1.2.1](https://github.com/dataiku/dss-plugin-microstrategy/releases/tag/v1.2.1) - Bugfix release - 2023-04-19

- Updated code-env descriptor for DSS 12

## [Version 1.2.0](https://github.com/dataiku/dss-plugin-microstrategy/releases/tag/v1.2.0) - Bugfix and feature release - 2023-03-06

- Fix upload of columns containing empty cells for multiple data types
- Fix upload of documents larger than 5000 rows
- Preserve existing dossier built on uploaded cubes
- Selection of target folder in the `Shared Reports` section

## [Version 1.1.1](https://github.com/dataiku/dss-plugin-microstrategy/releases/tag/v1.1.1) - Bugfix release - 2022-12-02

- Fix issue with exporting datasets containing null values
- Raise exception on boolean columns containing empty cells
- Handle date columns
- Fix cube refreshing impacting linked dossiers
