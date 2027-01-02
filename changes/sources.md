### Added

- `postgres::rows::<Order>(&store, "select id, amount from orders").key("id")`, the same in `mysql`, and
  `mongodb::documents(collection, filter)`: read the rows of a query or the documents of a collection, page after page.
  The engine writes the order and where each page begins. A run is not carried on with another query, or with other
  values that are bound to it.
- `pages(..).of("orders of 2026-12-27")` says in words what your query asks for. A start that says something else is
  refused, because the rows would be a mix of both.
- `.ahead(1000)` reads on while a chunk is worked on or saved. If reading takes as long as writing, the step takes half
  of the time.
- `.compute(8, |order| price(&order))` turns items into others with a function that only computes, on 8 threads. The
  items keep their order.
- `list("countries", vec![..])` reads a list that the program has already.

### Changed

- A query of `pages` for what is not done yet (`where not done`) works with every size of chunks and pages, and also
  reads the rows that others write meanwhile. Before, the step failed if a chunk was larger than a page.
- The last item of a page of `pages` waits until the next page was fetched, which begins with it. So a table costs one
  query more at its end. Keys that are texts cost fewer queries than before.

### Fixed

- `pages` lost rows if its query has no `order by` or has the same key twice, and the run was completed. Only the first
  start ended with an error, and the next one, or another process, went on behind the mistake. Now every start ends with
  this error, before it uses an item of such a page. Not every mistake can be seen (R27).
