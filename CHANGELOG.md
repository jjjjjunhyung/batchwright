# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.0.1] - 2026-12-29

### Added

- The engine: runs, steps, chunks, parts and sending, by the rules in `docs/rules.md`.
- The feature `postgres` keeps runs in PostgreSQL, the feature `mongodb` in MongoDB.
- If the server of the database vanishes in the middle of a transaction, the function that works in it is cut
  off and called again as soon as a server answers.

[Unreleased]: https://github.com/jjjjjunhyung/batchwright/compare/v0.0.1...HEAD
[0.0.1]: https://github.com/jjjjjunhyung/batchwright/releases/tag/v0.0.1
