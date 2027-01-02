### Added

- `pages(..).of("orders of 2026-12-27")`: says in words what the query asks for. A start that says something else than the first
  one is refused, because the rows would be a mix of both.
- `postgres::rows::<Order>(&store, "select id, amount from orders").key("id")` and
  `mongodb::documents(collection, filter)`: read the rows of a query and the documents of a collection, page after page. The engine
  writes the order and where each page begins, so neither can be forgotten or wrong. A run is not carried on with another
  query, or with other values that are bound to it.
- `.read(..).ahead(1000)`: reads on while a chunk is worked on or saved. If reading takes as long as writing, the step takes half
  of the time.
- `.read(..).compute(8, |order| price(&order))`: turns items into others with a function that only computes, on several threads. The
  items keep their order, and its errors are about the item, as those of `map`.
- `list("countries", vec![..])`: reads a list that the program has already. A start that comes with another list is refused.

### Changed

- The last item of a page of `pages` waits until the next page was fetched, which begins with it. So a page has one new item
  less than before, and a table costs one query more at its end. Keys that are texts cost fewer queries than before.
- A query for what is not done yet (`where not done`) works with every size of chunks and pages. What was given out comes again
  with it until it is saved, so a chunk ends with the page. Before, the step failed if a chunk was larger than a page.
  Rows that others write meanwhile are read as well, whatever their key is. Before, one with a smaller number ended the step.

### Fixed

- `pages` with a query that has no `order by`, or has the same key twice, lost rows, and the run was completed. Only the
  first start ended with an error, and the next one, or another process, went on behind the mistake. Two rows with the same
  key on both sides of a border between two pages were not even noticed the first time. Now every start ends with the same
  error, before it uses an item of such a page. Look at the queries of your jobs: if the rows come without an order, not every
  mistake can be seen (R27).
