### Added

- The feature `mysql` keeps the runs in MySQL or MariaDB, through sqlx 0.9: `Mysql::connect("mysql://localhost/shop")`.
  It is checked with MySQL 8.4 and 9.7, and with MariaDB 11.8 and 12.3. What holds for PostgreSQL holds here as well, with
  these differences:
  - After an error these servers undo only the statement that has failed. So a writer that passes over an error, as with
    `let _ = ..`, saves the others, and a warning says so.
  - `create table`, `truncate` and the like commit what was done before them. The engine notices that and refuses the
    chunk.
  - A table of MyISAM keeps what was undone.
