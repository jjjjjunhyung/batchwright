### Fixed

- PostgreSQL: to take a part is as fast for a role that does not own the tables. A step with 20,000 parts took ten times as long for
  it, and one with 300,000 hardly got on. The engine does not run `analyze` any more, so the two warnings in the log of the server
  after each large split are gone as well.
