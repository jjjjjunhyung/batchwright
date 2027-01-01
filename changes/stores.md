### Added

- PostgreSQL 19 and MongoDB 9.0 are supported, and tested like the others.

### Fixed

- PostgreSQL: to take a part is as fast for a role that does not own the tables. A step with 20,000 parts took ten times as long for
  it, and one with 300,000 hardly got on. The engine does not run `analyze` any more, so the two warnings in the log of the server
  after each large split are gone as well.
- MongoDB 9.0 has new numbers for what is wrong with a document, for example with a place under a `2dsphere` index. Such an item is a bad
  one again, and does not end the step. The same goes for a text that `$substrBytes` cuts in the middle of a letter, in every version.
