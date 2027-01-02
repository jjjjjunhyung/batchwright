### Added

- MySQL and MariaDB: with the feature `mysql`, `Mysql::connect("mysql://localhost/shop")` keeps the runs in one of them, through sqlx
  0.9. It is one store for both, checked with MySQL 8.4 and MariaDB 11.8, and a function works in a `MysqlTx`. What holds for PostgreSQL
  holds here as well. But these servers go on after an error and undo only the statement that has failed. So a writer that passes over an
  error (`let _ = ..`) saves the others, and only a warning says so. `create table` and `truncate` commit what was done before them, which
  the engine notices and refuses. And a table of MyISAM keeps what was undone. `docs/rules.md` has the whole list under "What the engine
  cannot see".
- `mysql::rows::<Order>(&store, "select id, amount from orders").key("id")`: reads the rows of a query page after page, as `postgres::rows`
  does. The engine writes the order and where each page begins. Keys for which these servers do not keep their own order are refused, such
  as a text of more than 250 characters, or a `timestamp` if the connections are in a time zone with summer time.
- `mysql::each(tx, orders, async |tx, order| ..)`: for `write_each`, if an item needs several statements. What the first ones have written
  for a bad item is undone.
- `docs/tables.md` has the queries for an operator, the rights that each call needs and the statements for a user for MySQL and MariaDB, too.
