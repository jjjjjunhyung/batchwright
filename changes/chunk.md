### Added

- `.send_one(..)` and `.send_one_then(..)`: one call for each item, `.at_once(20)` of them at the same time. Unless
  `.chunks(..)` is set, a crash leaves no more items in doubt than were under way.
- `.max_in_doubt(10)`: so many items of a part may stay without an answer before the step ends, if they are sent with
  `Doubt::Record`.
- `.map_chunk(..)`: a function that works on all items of a chunk with one call, such as a query for a hundred prices, and has a
  result for each of them.
- `.or_after(Duration::from_secs(10))`: a chunk also ends after this time, with what is ready then. Together with `.chunks(1000)`
  something is saved now and then although the source or a function is slow.
- `.at_least(1)`: an input with fewer records is an error, and nothing is saved. Before, an empty file completed the run, and the
  right file was never read.
- `.max_reject_share(0.01, 1000)`: no more than one in a hundred records may be set aside, which is asked from the record
  number 1000 on.
- `.keep_rejected(as_json)`: the table `batchwright_reject` has the item as a text as well, and not only its position. For a
  record that cannot be read this is its raw text, if the source gives it with `raw(text, error)`.
- `Job::pauses` and `Step::pauses`: how long to wait between two tries of a function.
- `Reader::saved`: a source hears up to where everything is saved, so that it can acknowledge messages.
- If a part saves nothing for too long, the error says how many items of its chunk were ready, which settings help, and what has
  failed last.

### Changed

- If the functions of some items fail with a passing error, the others of the chunk are called first, and then those that
  have failed, all together and after one pause. Before, each of them held up all behind it, and the source was read again
  for each. 10,000 items at `.at_once(20)`, of which one in ten finds its service busy, took 47 seconds and 557 queries, and
  take 30 seconds and 21 now.
- Functions of items can end in any order, so one that takes long does not hold up the others. 2,000 items at
  `.at_once(20)`, of which one in twenty takes 200 ms and the others 5, took 20 seconds and take less than 2 now. They are
  still written in the order they were read.
- The pauses between two tries of a function of the job are 0.2, 0.8, 3.2 and 12.8 seconds and then 30, and a random part is
  added to each. Before they began with 10 milliseconds, so `.tries(5)` was over after 150 of them, and good items were set
  aside while a service was away for a second. Now it can be away for ten. What the database says passes, such as a
  deadlock, is tried again as fast as before.
- `.tries(5)` counts for itself: the `patience` of the job does not end it earlier. An error of the database is none of
  these tries, because it says nothing about the item. More tries than fit into the `stall_limit` are refused, which begins
  with `.tries(101)`.
- Once an error ends the step no other item is begun, and the functions that are under way come to their end. Before they
  were cut off in the middle, although somebody may have to pay for them.
- With `Doubt::Record` an item or a chunk without an answer is recorded as in doubt at once, with the error as the reason,
  and what the others got as an answer counts. Then the step ends, as before, unless `.max_in_doubt(..)` allows more, and
  the next start goes on behind it. Before, the next start had to record it, and did not know the reason any more. The
  second function of `.send_then(..)` and `.send_each_then(..)` gets such an item in that transaction, with `None`.
- `.parts(..).max_rejects(100)` is enough. Before, each part needed a limit of its own as well.
- `tries again` is only a warning in the log once the same thing has failed for a second.
- If a function of a step for items panics, that is an error of this function: what was read before is saved, no item is set
  aside for it, and nobody tries again in this start. For a writer the database is asked what became of its transaction.

### Fixed

- A source that gives two records in a row the same position lost one of them if a start went on between the two, and nobody
  heard of it. Now every start of such a step ends with an error of the kind `Misuse`. For a source of your own the engine
  reads one record more before it saves a chunk, so `next` can be called once more before the last records are saved.
