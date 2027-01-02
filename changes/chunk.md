### Added

- `.send_one(..)` and `.send_one_then(..)`: one call for each item, `.at_once(20)` of them at the same time. Unless
  `.chunks(..)` is set, a crash leaves no more items in doubt than were under way.
- `.map_chunk(..)`: a function that works on all items of a chunk with one call, such as a query for a hundred prices,
  and has a result for each of them.
- `.or_after(..)`: a chunk also ends after this time, with what is ready then. Together with `.chunks(1000)` something
  is saved now and then although the source or a function is slow.
- Limits for what a step lets pass. `.at_least(1)` makes an error of an empty file, and the next start reads the right
  one. `.max_reject_share(0.01, 1000)` lets one in a hundred records be bad. `.max_in_doubt(10)` lets so many items stay
  without an answer that are sent with `Doubt::Record`.
- `.keep_rejected(as_json)`: the table `batchwright_reject` also has the item that was set aside, and not only its
  position. For a record that cannot be read this is its raw text, which a source of your own gives with `raw(text,
  error)`.
- `Job::pauses` and `Step::pauses`: how long to wait between two tries of a function.
- `postgres::each(tx, items, ..)` and the same in `mysql`, for `.write_each(..)`: writes the items one by one, and says
  of each whether it was written. In PostgreSQL up to 100 items share a savepoint. Each needed one of its own, which
  took many times longer.
- For a source of your own: `Reader::saved` tells it up to where everything is saved, and with `Source::settings` it
  says how it reads its input. A start with other settings is refused.

### Changed

- If the functions of some items fail with a passing error, the others of the chunk are called first. Then those that
  have failed are called again, all together and after one pause. Before, each of them held up all behind it, and the
  source was read again for each.
- Functions of items can end in any order, so one that takes long does not hold up the others. What they return is still
  written in the order of reading.
- `.parts(..).max_rejects(100)` is enough. Before, each part needed a limit of its own as well.
- While the engine looks for a bad row in PostgreSQL, what is refused is taken back with a savepoint and costs no
  transaction. In all databases, what was cut off is put together again behind the bad row. So a few bad rows in a large
  chunk cost fewer calls. Each call of a function still finds its transaction as new.
- If a part saves nothing for too long, the error says how many items of its chunk were ready, which settings help, and
  what has failed last.

### Fixed

- An item was set aside if the computer had no free port for its call, as after some ten thousand connections in half a
  minute. Now this passes, like a host that cannot be reached.
- A source that gives two records in a row the same position lost one of them if a start went on between the two, and
  nobody heard of it. Now every such start ends with an error. For that the engine reads one record more from a source
  of your own before it saves a chunk.
