### Added

- `postgres::each(tx, orders, async |tx, order| ..)`: writes the items of `.write_each(..)` one by one, and says of each whether it was
  written. PostgreSQL takes nothing more in a transaction after an error, so until now each item needed a savepoint of its own, and that
  took many times longer. Now up to 100 items share one. An error that says nothing about its item, such as a deadlock or a wrong
  statement, is not blamed on it.

### Changed

- Bad rows take half of the time in PostgreSQL. While the engine looks for one, what is refused is taken back with a savepoint and
  costs no transaction any more. Nothing changes for the functions of a job: each call finds its transaction as new, and what it has
  written is saved before the next one.
- In all databases, what was cut off while a bad row was looked for is put together again behind it. So a few bad rows in a large chunk
  cost fewer calls of the function.
