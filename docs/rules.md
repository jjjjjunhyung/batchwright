# Rules

What batchwright does and does not do, as rules that can be checked. The code and the tests are both
written from this document. When they disagree, this document is right, or it is changed first.

Every rule has a number that stays. A test names the rule it checks (`r12_...`), and the files in
`tools/sabotage` list changes to the code that break each rule, with the test that has to notice.

## The two promises

1. **Kill it at any moment, start it again, and it carries on by itself.** For work that writes to the
   database that also keeps the history (`.write`, `.tx`), or a file (`.write_to`), every item takes effect exactly once. For
   work that goes elsewhere (`.send`), each crash leaves at most one chunk per part in doubt. The job says
   beforehand whether such a chunk is sent again or left out and recorded.
2. **A job is about as long as the loop you would have written by hand.** A job is an ordinary
   `async fn`. There is no registry, no configuration format and no language for flows.

Speed and the number of features are not promised.

## Words

| Word | Meaning |
|---|---|
| job | an `async fn` that gets a `Cx`, and a name |
| run | one job name together with one key, such as `import-orders` and `2026-12-27` |
| start | one process that works on a run, from `Job::run` to its end |
| step | a named piece of a run. It is done once, and its result is kept |
| part | what one process owns at a time. A step has one part, unless it is split into more |
| chunk | some items of a part that are written in one transaction |
| position | where reading goes on after an item. The source says what it is |
| owner number | a random number a process gets when it takes a part |
| lease | how long an owner counts as alive after it was last heard of |
| passing error | one that says nothing against the job or its data: the same can work the next time |
| JSON | what parameters, results, the inputs of parts and positions are kept as. It cannot bring back an infinite number, or more than 100 levels of lists and objects |

## Runs

**R1. A run is a job name and a key, and both are given.** The engine never guesses a key and never
picks up "the unfinished one". Names and keys are 1 to 200 bytes without control characters.

**R2. A start begins the run, carries it on, or joins the processes that work on it.** The caller does
not say which. A start of a completed run does nothing and returns the value the run ended with. If
several processes come to the end, the value of the first one is kept, and each returns its own.

A start that wants to be alone (`Job::alone`) is refused if another one is at work on the run, with an error of the
kind `Running`. Whether that one is alive is only certain once it is heard of again, which can take a third of its
lease. So the start waits for that, but no longer than until the lease is over, and then it goes on. Of several
such starts at the same moment one works. In MongoDB all of them can be refused if some stand still for longer than
their lease while they begin. The wish holds for this start only: one that comes later without it joins. A process that
was frozen for longer than its lease counts as dead, and when it wakes up it goes on beside the others.

**R3. A run remembers its parameters.** They are stored by the first start. A later start with other
parameters ends with an error that shows both, before any step runs, also if the run is completed.
Parameters that JSON cannot bring back are refused, also if it is only one of their fields. A value that
changes the result and is not among the parameters cannot be noticed.

**R4. Completed means that everything the run ever began is done.** If the job function returns `Ok`
while a step of the run is not done, the start fails and names the step. It does not matter why:
an error the job swallowed, a step that was renamed, another branch taken. The same holds for a part and the
steps inside of it. No step begins in a run that is completed.

A step counts for the whole run once it is split (R10). Before that nothing was done for it, and only the
start that came to it knows of it. In this start it counts as well, also inside of a part that is tried once
more and does not come to it again.

The split of a step inside of a part can be stored so late that the part has another owner by then. Once that
one has saved something without the step, nobody works on the step any more. Whoever has the part next goes on
after what was saved, and when the part is done the step does not count.

A job can go on without a step that has failed because of its work: a function returned an error, too many items were
set aside, nothing was saved for too long, or it was given up. `cx.go_on_without(error)` notes this together with the
reason. From then on the step counts as done, with the steps inside of its parts. What was saved for it stays, items
that may have been sent are recorded as in doubt (R22), its owners cannot save anything any more, and whoever comes to
it gets an error with the same reason at once. So every later start takes the same way. If another process has done the
step meanwhile, this start ends with an error instead, and the next one goes on after the step. Any other error comes
back, such as one of the database or the wish to stop, because it says nothing against the step. If several parts have
failed, this goes for each of their errors, also if a function has put them into one of its own. One that came after all
the work of the step was done comes back as well.

A step that the program does not have any more can be taken out of an open run by hand (`drop_step`). It ends like
one that has failed, with all that is inside of it, and the reason is that it was taken out. So what was saved for it
stays, and the run can be completed without it. A program that comes to it all the same gets an error with this
reason, and does not begin it anew. A step that is done stays as it is, and so does one on which somebody works.

**R5. A start ends as completed, stopped, failed or refused, or it vanished.** A run is open until it is
completed or abandoned. A failed or stopped run is carried on by the next start. A start is refused if the run was begun with other
parameters (R3) or was given up, or if the starts before it came to nothing (R37). It has done nothing then, so whoever looks for work
that went wrong does not find it.
- *Abandon* gives an open run up. Its owners cannot save anything from then on, and every later start is
  refused. If one of them is just saving, abandon waits for that, at most for as long as its lease (R15). If the
  call itself fails half way, it can be made again. No start works in a later round before all of it is done.
- *Again* begins a completed or abandoned run anew under the same key, as its next round. What the
  earlier round wrote stays where it is. A run that is open is not begun anew. Never more than one round of a run
  is open, whoever begins, starts or deletes it at the same moment.

A panic of a function of the job is an error of that function. So its part fails, the others are finished (R14), and the start ends
as failed, with the text of the panic. Once that is noted the first panic goes on, out of `Job::run` or to whoever waits for a
`Spawned`, and the program ends as it would have done without the engine. It does not go on if the job has got over it: the job has
come to the step once more, and now that is done, or the job goes on without the step. Then a warning says that there was one. Nor
does it go on after the wish to stop (R29), because the error of the start says what went wrong. In a program that is built with
`panic = "abort"` the process vanishes at the panic.

**R37. A run whose starts come to nothing is given up, if the job wants that.** `Job::max_starts(n)` is a limit for starts that have
failed or vanished one after the other, while nothing was saved for any part since the first of them began. Once there are so many, a
start with this setting is refused (R5) before it calls a function of the job, with an error of the kind `GivenUp` that says why the last
one has failed. The same happens to every later one, until somebody calls `unblock`. From then on the count begins anew.

The last start is looked at first. Those that were stopped or refused say nothing about the job, so they are passed over. So are those
that still count as alive: one that died a moment ago counts once its lease is over, and until then others can begin. Each process is a
start, and one that joins others is asked like any other. Those others go on if it is refused. Whatever is saved counts, by any start and
also inside of a part, and only that: what a start has written into the history (R38) is no save. A run that is completed is not asked, and
a new round has no starts yet. Version 0.1.0 does not note when it has unblocked a run, so this does not count, and it notes a start that it
refuses as one that has failed, which does.

**R6. The tables carry a version.** Older tables are brought up to date by `prepare`, never by a start.
A start refuses tables that are missing, older or newer than it knows.

The version only gets a new number if older programs would do harm in the tables. Everything else is added to them, and how
much was added is a number of its own (`additions`), which older programs do not look at. So within 1.x tables, columns and
fields only come to those that are there. A program that misses one of them says to call `prepare` before it does anything,
also if an operator has called it. More than it knows is no reason to refuse the tables, and `prepare` leaves it as it is.

`prepare` can be called while jobs are at work, with this version or with 0.1.0, and by many processes at the same moment.
Until all of it is there the tables have the number from before. If `prepare` meets somebody else, it gives way and tries
again, and not the job that is at work.

MySQL and MariaDB commit each statement that makes a table by itself. There the version comes last, and nobody works with the
tables before it is there. So if `prepare` was cut off in the middle, the next one makes the rest, wherever that was.

What is stored keeps its form. So a run that an older version has begun, from 0.1.0 on, goes on with every later one, and
processes with both can work on it at the same time. Whoever finds something that only a newer version can have written
leaves it alone, with an error of the kind `Tables`: a state of a run, or a note about items on their way out (R22) or about a file (R34).

## Steps

**R7. A step is done once and its result is kept.** When a run is carried on, a step that is done
returns what it returned before, without calling anything. All processes and all starts get the same
result. It is kept as JSON, and one that JSON cannot bring back is an error. Within one start two steps
cannot have the same name, except that a step which failed may be tried again, and goes on after what was
saved. The names of steps inside of a part have to differ only there. Code outside of steps runs again
at every start and in every process, so it must not change anything.

**R8. A new step does not begin over an unfinished one.** If an earlier start left a step unfinished
that this program has not come to, a step the run has never seen waits up to 10 seconds for the
program to come to it, and then fails and names both. The 10 seconds only count while nobody owns the
unfinished step, because another process may be about to finish it. So a renamed step or another branch
stops before it writes. A step that was put in on purpose says so: `.before("load")`.

A step with another name can say what it was called: `.formerly("load")`. If the run has begun the step under the
old name, or done it, it goes on under that one. Otherwise it has the new name, and the old one is only another name for
it. A process with the older program that comes to `load` then gets an error of the kind `Changed`. It can neither go on
without the step nor complete the run. So two versions of the program never both do the work of the step, also if they
come to it at the same moment.

**R9. `.tx` happens exactly once, `.run` at least once.** `.tx` works in the transaction that marks the
step as done. `.run` can do anything, and a process can die after the work and before the mark. It is
told when an earlier owner, or an earlier try, may have done the work already (`again`).

**R36. What each start does is no step.** `cx.each_start(name, ..)` calls a function in every start that comes to it and in every
process, also while others are at work, so that one must not change anything that they use. It is not called if the run is completed,
because then the function of the job is not either. Nothing of it is kept. So no step waits for it (R8), the run can be completed after
its error, and it is not in the report. But its function has the tries (R19) and the time (R15) of the job, a panic is an error of it
(R5), and it has a row in the history (R38). Its name follows the rules for names of steps, and no step at the top can have the same.
After the wish to stop it does not begin, and one that is under way comes to its end (R29).

## Parts and owners

**R10. A step is split once.** The first split is stored whole or not at all, and every later start and
every other process uses it. The function that makes the split is not called again, except after a passing
error (R19). Two processes that come to a new step at the same moment can both call it, and the split that
is stored first counts. A step that was split cannot become one that is not, and the other way round. Once
it is done, only its result is looked at (R7).

**R11. A part has one owner at a time.** A process takes a part that is free or whose lease ran out, and gets
a new random owner number. To find one it looks at a few rows, however many parts the step has, and whatever the database
knows about its tables. It renews its leases while it lives, over a connection that the job cannot use up. In PostgreSQL,
MySQL and MariaDB the engine takes none of its connections from the pool of the job. Only the clock of the
database counts. A lease is 30 seconds unless set. A start gives its parts back when it ends, and gets none
after that. It also gives them back if the job drops a step half way.

A step can run in a task of its own (`spawn_local`, `tokio::spawn`), and such a task goes on when nobody waits
for it any more. So what is left of the work on a part is cut off when the part is given back, with the steps
inside of it. The same happens to all work that is left when the function of the job returns. Only what is on
its way comes to its end: a save, the question what became of a transaction (R20), and a function that has done
the work of its part already. A function that does not let go of its thread cannot be cut off either, and then
the next owner in the same start waits for it.

**R12. Only the owner saves, and only the next chunk.** The transaction of a chunk also checks the owner
number and that the chunk follows the last one saved. If either is wrong, nothing of the chunk stays. A
process that was frozen and wakes up finds out here, and so does one whose database lost its last
commits in a failover. This is no error: the start waits until the new owner is done, and goes on with the
result, or takes the part back.

A chunk can still be on its way when its part is given back or its start ends. It counts if it is there
before the next owner is, who then goes on after it.

If the database has lost a step that this start has seen done, nobody may work on what is missing. So before the
start splits a step or takes a part of one, it asks for the steps it has seen done beside this one, and beside
the parts that this one is inside of. If one of them is not done any more the start fails, and it does so at
the latest at the end of the run. The next start does the step again.

**R13. A part that keeps losing its owners is given up.** An owner vanishes when its lease runs out
without being given back. The part whose owners vanished least often is taken first, and each time the
next lease is twice as long. After 5 in a row without anything saved, the part is left alone. The other
parts are finished, the start fails and names it, and later starts do the same until somebody calls
`unblock`. The run keeps when that was last. An ordinary error is not counted, and neither is a panic (R5). Anything that is saved sets
the count back, also for a step inside of the part.

**R14. One failed part does not stop the others.** A part that ends with an error, or with a panic, is given back at
once. This start does not take it again, unless the job comes to the step once more (R7), and goes on with
the others. When none is left it fails with the errors of the first ten and the number of the others. If
other processes have finished the whole step meanwhile, there is nothing to report.

An error can also come after the work of a part. The part is done then, and no later start comes to it
again. So the step returns such an error also if others have finished the rest, and names all of them before
the other errors. If the job drops the step, a function can be cut off there, perhaps before it has heard
that the work of its part is saved. Then the start fails at its end and names the part, as one that is done or
one that may be, unless it has done this part once more after that. If the process dies there, nobody hears of
it. So what must not get lost is a step of its own.

**R15. Nothing waits for ever.** Every call the engine makes to the database has a time limit, at most the length of
the lease. One that takes longer is given up and made again. A part for which nothing was saved for an hour, unless
set for the job or the step (`stall_limit`), is given back, and its step fails with an error that says so. It also says how
many items of the chunk were ready, and which settings save sooner (`chunks`, `or_after`). If something was tried again
since the last save, the last error of that is its cause. The hour
begins when the engine asks for the save, also if the process stands still after that. A function that does not let go
of its thread cannot be cut off, but its lease is not renewed any more, so that another process can have the part.
What is saved for a step inside of the part counts for the part, and such a step has the hour of the step around it,
unless it sets a shorter one. Each piece of a half written file that the next owner copies or compares counts as well
(R34), because all of a large one can take longer than that. The function that splits a step has the same hour. A part
that is taken from this start five times in a row, without anybody saving anything, ends the step with an error. What a
dead process has left open holds nobody up for longer than its lease. MongoDB only lets the same user end it, so all processes need the same one
there, and a client that is not bound to the stable API (`strict`). Otherwise, and in rare cases on a sharded cluster,
it holds others up for a minute, which is MongoDB's own limit. A request that ends a transaction there can also come
late, and end the next one for the same part. That one is done again, as after any passing error (R19).

MySQL and MariaDB do not notice that a client is gone as long as they work on a statement for it, or let it wait for a row. So
whoever takes the part ends the session of its last owner, and what a call of the engine has left behind is ended by the next
one. These servers, too, only let the same user do that, so all processes need the same one there.

Waiting for a connection is no call. Only so many functions of the job work in a transaction at the same time as there
are connections for them: in PostgreSQL, MySQL and MariaDB as many as the pool may have, or as `max_transactions` says, and in MongoDB
two less than the client of `Mongo::connect` may have, which needs three. They can take hours, so the next one waits
for as long as it takes. This counts for none of the limits, neither for its own part nor for those around it, and it
says nothing about the database. The engine keeps some connections for itself, so parts are taken, saved and given back
meanwhile. One more is for the second function of `send_then` and `send_each_then`: its items are sent already, so it
does not wait until one of those that take hours has ended, only until others of its kind have. But a function that
works in a transaction and waits for another step keeps its connection, and its hour goes on. If all of them do that
and the other steps need a connection, too, none of them gets on. When the hour of a function is over, its turn goes
to the next one with the next heartbeat, also if it does not let go of its thread, or if the job has put it aside. It
does not go on if the job comes back to it. Its connection is only free once it ends or the job drops it.

If the server of the database vanishes, a statement of the job can wait for an answer that never comes. So a
function that works in a transaction is cut off once another server, or the same one after it has started
again, says that this transaction is not there any more, and its work is done again. In PostgreSQL, MySQL and MariaDB the
engine asks every third of a lease. The driver of MongoDB finds out by itself. As long as no server answers in the first
three, the function waits, at most until the hour is over. These three also end a transaction of which they have heard nothing
for longer than the lease, where MySQL and MariaDB count whole seconds, and MongoDB ends one that takes longer than a minute.
So a function that waits for something slow does that before its step.

The calls that are made outside of a start, such as `prepare` and `abandon`, fail within two minutes if the
database does not answer. They can be made again. But look at the run before you repeat `again`: the new
round can be there all the same, and once somebody has completed it this would begin one more.

## Chunks

**R16. Data, position, counts and rejects are saved in one transaction.** The position is the one of the
last item in the chunk, never of an item that was only read ahead. If reading ends with an error, what was
read before it is saved first.

**R17. Items are written in the order they were read**, also when they were worked on at the same time. Their functions can
come to an end in any order. What they have returned is judged in the order of reading, and written like that. No function is
under way while a chunk is written or sent, and none begins with the next one until it is saved. The writer is never called
without items.

With `or_after` a chunk also ends this long after its first record was read, and not only when it has all its items. From
then on no other record is read for it, and no function begins. Those that are under way come to their end, and so does
the source with the record it is at, unless that can be asked for it again. The chunk is what is ready then, from its first
item on without a gap. That one is waited for, with all its tries. What is ready behind the gap waits for the next chunk, and is
not worked on again. If all that is missing waits for its next try, and that comes after this time, the chunk goes out at once:
nothing could get ready meanwhile. All of this is about the time before a chunk goes out. The answer to something that was
sent is waited for.

`map_chunk` works on all items of a chunk with one call. It gets what the functions for single items have made of them, in the
order of reading, and returns one result for each, in the same order. Nothing that was set aside or left out before is among
them, and nothing behind a record at which the step ends.

**R18. A commit without an answer is looked up.** The engine locks the row of the part, which waits for
the lost transaction to end, and reads whether the chunk is there. Then it goes on or writes the chunk
again. It never assumes either.

**R19. A passing error is tried again**, with growing pauses, for two minutes unless set for the job or the step. The
last try is at the end of this time. Passing are deadlocks, serialization failures and the like in the database, what
MongoDB marks as an error after which the same can work, such as one of a server that is overloaded, a call that got
no answer, whatever it goes to, and what the job marks with `passing`. It does not matter which function returns it.
- The writer and `.tx` are called again in a new transaction, so they must not change anything else.
- `.run` and the function that splits a step are called again. For sending see R23.
- If it comes from the function of an item, the others of the chunk are called all the same, each once. Then the engine waits,
  and only those that have failed are called again, until none is left. Once as many calls in a row have failed as may work at
  the same time, the service is away, and no other item is begun in this round. What the others have returned is kept, as long as
  the source gives the same items again.
- The function has taken its item, so another reader begins behind the last item that is ready, and reads up to the last one
  that has failed. The first reader stays where it is and goes on after that, with all that it has read ahead. If it had come to
  the end of the source, the other one takes its place and looks whether it still is the end.
- If it comes from `map_chunk` itself, all items it got are read once more, and the functions in front of it are called again
  for them. No item is to blame then, however often this happens. An error in its list is one of that item, and only the items
  that have failed are given to it again.
- If it comes from reading, reading begins again behind what was read. If a single record cannot be read because of it, the
  same is done as for an item whose function has failed.
- The two minutes begin anew with every item that got further, so a source that fails now and then is still read to its end.
- The second function of `send_then` and `send_each_then` is tried for as long as the step says. If it is the
  database that stays away then, the time of the job counts, because without the note the items would be in doubt.

That a call got no answer has to be in the error in a way that the engine knows. It knows an `io::Error` that says that
a connection was refused or lost, that there is no way to a host or no free port for the connection, that its name was not
found or that it took too long, the time limit of tokio (`timeout`), what the drivers of the databases say, and two messages
of HTTP clients: the one of hyper if a server closes the connection before it has answered, and the one of reqwest after its
time limit. Every other client has errors of its own. So let a function mark all errors of such a call: `.map_err(passing)`.
The other way round, the call can have failed because of the item, such as a host that only this one names. Then the function
returns the error as a text, `.map_err(|e| e.to_string())`, in which the engine finds nothing.

What the database says passes is tried again after 10 milliseconds, then after twice as long each time, and after 5 seconds at
most, whoever has asked the database. Everything else waits for 0.2 seconds, then for four times as long each time, and for 30
seconds at most, unless `pauses` of the job or the step says something else. A random part comes on top of such a pause, a
quarter of it at most, so that not all who wait for the same service come back at the same moment.

With `tries` (R21) an item has so many of them, however long they take together. The two minutes only count for reading then, and
for what the database says passes. That says nothing about the item, so it is none of its tries.

If the database stays away, the calls that only ask or begin something share the two minutes. So the start
ends after about this time, however many steps are around the one that noticed it. What was sent or done and
has to be saved has two minutes of its own.

Any other error ends the step, and so does a panic, also if the function around it says that it passes. No item behind it is begun
then. The functions that are under way come to their end, because somebody may have to pay for them, and what those behind it return
is dropped. An item before it still has its tries.

The engine looks for the reason in the `source()` of an error. An error type
of the job has to give it there, as `#[from]` and `#[source]` of `thiserror` do. `#[error(transparent)]` can
hide it. An answer that ends too early counts as a lost connection. If a stored file was cut off, trying
again does not help, and its function has to return another error: `.map_err(|e| e.to_string())`.

**R20. The writer leaves the transaction open.** If it commits or rolls back the transaction it was
given, the chunk is refused with an error that says so. The engine asks the database about this after the
function, also if that has panicked, and what the function has committed stays. So this start does not call the function again for the
same part, whatever its error says. If the job comes to the step once more, the part is refused before anything
is read or sent for it. If a task that the job has left behind waits for the answer at that moment, or its
function keeps a thread busy (R11), the start waits for that before it does anything for the part. Any other
start does call the function again, because the chunk is not saved.

A function that panics has failed like one that returns an error, and the database is asked about its transaction in the same
way. It is asked as well when the engine goes back to a savepoint (R21), which has ended with its transaction. Without an
answer nobody can tell, and the function is called again. This is so if it is cut off, because the job drops the step, the
part gets lost or the `stall_limit` is over. And it is so if the process dies, or if the connection is lost or silent for
longer than the `lease`. If the answer comes after that, the function is not called any more from then on.

A function that has begun another transaction can be called again as well, if something in that one fails with a
passing error. The driver of MongoDB does not tell the two apart. PostgreSQL does, unless the function has rolled
the first one back. Then what it has committed in between is there twice. The same can happen on MongoDB if a function
sends the command for the commit to the server itself and gives up before the answer.

In MySQL and MariaDB many statements commit the transaction by themselves: those that make, change, empty or lock tables, such as
`create table`, `alter table`, `truncate` and `lock tables`. The engine notices these like any other commit. After a deadlock such a
server has undone the whole transaction. If a function passes over that error, what it does next is in a transaction that nobody has
begun for it. Nothing of that is saved, and the chunk is written again as after any passing error (R19).

**R21. An item is set aside only if it is to blame, and only up to the limit.** The limit (`max_rejects`) is 0 unless
set. It counts per part over all starts, in the order in which the items were read, whatever is known first. A second
one can hold for all parts of a step together, and then each part needs none of its own. A part asks for their number before it
sets something aside, so parts that do this at the same moment can each pass it by the items of one chunk. It counts what
the parts read themselves, so a step inside of a part cannot set anything aside then (R30).

`max_reject_share(0.01, 1000)` is a limit that grows with the input: no more than one in a hundred of the records may be set
aside. This is asked for the record number 1000, for every bad one behind it, and for the last one of the part, whatever its
number is. All records of the part up to there count, over all starts. If there are too many, the step ends in front of this
record, and what is before it is saved. So every start ends at the same one, however large the chunks are, and whoever finds
the bad ones. The last record can be saved already when the source says that there is no other one. Then every start ends
behind it, and the part is not done. Without `max_rejects` there is no other limit then. If there are several, all of them
hold.

To blame are: a record that cannot be read, an item whose own function returned an error, and an item the database refuses
because of its data. For the last kind the engine looks for the item, also if the limit is 0, so that the error can name it:
it writes the first half of the chunk, then the rest, and does the same with a half that is refused. So whatever can be
written is saved on the way. Behind a bad item it puts such pieces together again, up to as many items as it has written since
the last bad one, so that a few of them in a large chunk cost few calls. And once there was one in a chunk, a rest that has to
be refused is not tried as a whole. An item is only blamed if the database refuses it on its own, in a transaction without any
other item, after everything before it was saved, and twice in a row, because other processes write as well. Two items that
only do not go together in one statement, such as two changes of the same row in an `insert .. on conflict do update`, are
both written. One that needs a later item is to blame, because the chunk could have ended between the two.

If the database has savepoints, a piece that is refused during this search costs no transaction. What the function has done is
taken back, and its next call, with fewer items, finds the transaction as new. But what was written is saved at once, so a
transaction never has what two calls have done. Otherwise a function could go wrong that is right: one that puts its rows into
a temporary table first would find those of the call before, and write them twice, and one that looks for them over another
connection would not find them. What is only checked at the end of a transaction cannot be taken back.

Behind a savepoint the database can say something else than without one, for example if a function wants to choose the
isolation level of its transaction. So nothing that it only says there counts. The whole chunk is tried without a savepoint
first, and a bad item is refused without one before it is blamed. As long as the function has written nothing behind a
savepoint, it has to be refused twice without one. An error of the database that would end the step has to come without one as
well. If it does not, or if such an item is written then, the part goes on without savepoints.

A function can say who is to blame. `bad(error)` blames the item, also if the error looks like a passing one.
`fatal(error)` blames none, and the step ends at once, also if others wait for another try. If it has parts, this start
begins no other one. If there are several such marks around an error, the outermost counts. What another step or job
has said about its own items, which the function has run, is not about this one. With `tries(5)` an item is also to
blame if its function has returned a passing error five times (R19). That it cannot be read, or cannot be sent, is counted by
itself. A step in which items have no function of their own, and are not sent one by one, refuses this setting (R30).

A function that writes can find the bad items itself, and return a result for each one (`write_each`). It has to undo what it
has written for these. They are set aside in the transaction that saves the others. If one is too many or its error is
`fatal`, the items before it are written on their own, and the step ends. The same goes for one that says that the database
has failed for another reason than the data. If one of the errors is a passing one, the whole chunk is written again, because
the database may have undone all of it. If the database has refused an item before that one, or has undone everything because
of it, the engine looks for the item as it does without such a function.

In PostgreSQL `postgres::each` makes such a function of one that writes a single item. Many items share a savepoint there. If
one of them fails, all of them are taken back, those in front of it are written again, and then it is tried once more on its
own. An error that says nothing about its item, such as a lost connection or a wrong statement, ends this, and is one of the
whole function.

After an error of the data the database is also asked whether the part still belongs to this process. Another
owner could have written the item already, and a failover could take back both. Without an answer nobody is to
blame, and it is tried again. The error of an item's own function is not checked like that.

MongoDB often uses the same number for a value that does not fit and for a mistake of the program. If it
refuses to write a document with such a number, this counts as an error of the data.

MySQL and MariaDB undo only the statement that has failed, and the transaction goes on. So the function for `write_each` needs no
more than a list of results there, if each item is one statement. For items with several of them `mysql::each` undoes what the first
ones have written. In the transactions of functions these servers are in strict mode, whatever they or the pool are set to: a value
that does not fit is an error of the data, and is not cut off. Only a statement with `ignore`, such as `insert ignore`, stores another
value without a word. Use `on duplicate key update id = id` instead to pass over the rows that are there already.

An error that says nothing about the data is never blamed on an item, and neither is one of the engine: if a
step inside of the function of an item fails or does not begin any more, this ends the step around it. So does a panic in any
function of the step. It is an error of that function, and nobody calls it again in this start, whatever `tries` says. Each
item set aside is recorded with its position, the kind and the reason, in the transaction that saves a position
behind it.

With `keep_rejected` the text of the item is recorded as well, as the function of the job makes it from what the source has
given. It is called before any other function of the step gets the item. Of a record that cannot be read it is the text that
the error has (`raw`), and there is none if the source does not say it. An item in doubt (R22) has its text if the start
that records it has read it. A text has 4,000 characters at most. The character 0, which no database stores, becomes U+FFFD.

## Sending

**R22. A chunk is noted before it goes out.** The note has the positions of all its items. If the process
dies, exactly these are in doubt. The job chose what then happens: `Doubt::Resend` sends them again and
tells the function so (`again`), `Doubt::Record` leaves them out and records them. An item in doubt never
just disappears: if its own function leaves it out now, it is recorded as well. If its function fails now,
it is recorded with `Doubt::Record`, and with `Doubt::Resend` it is a bad item like any other (R21), whose
record says that it may have been sent. Items that are recorded as in doubt do not count towards the limit
for rejects. A chunk that goes out has only items that are in doubt, or none.

With `send_one` there is a call for each item, and still one note for the whole chunk. So a chunk has as many items as go
out at the same time, unless `chunks` says something else. Then a crash leaves no more than these in doubt.

If the job goes on without the step, or somebody takes it out of the run (R4), no later start comes to these items.
So each of them is recorded as in doubt at that moment, whatever the job chose.

A process that has heard that it lost its part sends nothing any more. One that was not heard of for half a
lease asks the database before it sends. The items in doubt are found by their positions, so these keep their
form while a run is open. Only the order of the fields in an object does not matter. If a new version of the
program gives them another form, the step fails before it sends.

**R23. An error from sending leaves the chunk in doubt**, unless the function says that nothing went out:
`not_sent(error)`. A passing error (R19) is tried again in the same start if nothing went out, or if
everything may be sent again (`Doubt::Resend`).

With `Doubt::Record` nothing goes out twice. So the items are recorded as in doubt at once, with the error as the reason, and the
next start goes on behind them. The step ends with the error, unless `max_in_doubt` allows so many items of the part to
stay without an answer. All that were recorded as in doubt count, over all starts. But this is only asked when an answer
is missing: what a crash has left in doubt never ends a step. An error that is `fatal` always does, however many items may
be in doubt.

The error of a step says of what it has sent whether that may have arrived, and what becomes of it: it goes out again, or it is recorded and
the next start goes on behind it. Only of something that has not gone out it says that this cannot be sent.

If only one item of a chunk goes out, `bad(error)` says that this one is to blame, and it is set aside (R21).

A function that has a result for each item (`send_each`), or gets one at a time (`send_one`), says of each what became of
it, and then all of this holds for the item and not for the chunk. What the others have got as an answer counts. An item
with an error that does not pass is a bad one (R21). Those that may go out again do so without the others, after a pause
(R19). If some of them may have been sent before and some were not, the two kinds take turns. The note then also has the
items behind the position with which everything was done, so that no later start sends them again. If the function does
not return one result for each item, all of them are in doubt, and the step ends.

With `send_one` the calls of a chunk begin in the order of reading, and can end in any order. None begins for an item behind
one that ends the step. Once as many in a row have failed with a passing error as go out at the same time, the service is
away, and the others wait for the next round.

**R24. `send_then` keeps the job's own record of what was sent.** Its second function works in the
transaction that marks the chunk as sent, and gets what the first one returned. It is also called for a
chunk that is recorded as in doubt, in the transaction that does so, and then it gets `None`. If the database refuses what it
writes, the chunk stays in doubt. `send_each_then` and `send_one_then` do the same for each item, and leave out those that
were set aside.

**R25. The source may change between two starts.** An item in doubt that the source no longer has is
recorded at the end of the part, and it changes nothing for the other items.

## Files that a step writes

**R34. A file that a step writes has every item once, and gets its name when it is whole.** `write_to` writes the items of a part into
a file, chunk by chunk, in the order in which they were read. First the disk has the bytes of a chunk. Then the position, the counts and the
items that were set aside are saved (R16), together with the length of the file. What is behind this length does not count, because the
process can have died in between.

Every owner of the part writes into a file of its own, in the folder of the one that the job wants. Its name begins with a dot and the name of
that one, and has the number of the run, the part and the owner number in it. The next owner copies what was saved into its own file, and
compares it with a fingerprint that was saved as well. So nobody writes into the file of somebody else, and a process that was only frozen
does no harm when it wakes up.

When everything is written, three things come one after the other: it is saved that nothing is missing, the file gets its name, and the
part is done. A wish to stop (R29) does not come in between. If the process dies there, the next owner does the rest. So a file can get its
name twice, and each time it is the same one. A file that had the name before is replaced then and not before, and nobody ever sees a part of
the new one there. A file is also there if the source had no items, with its header and its footer. The footer gets the counts of all starts.

Before anything is saved, the disk has the bytes and the name of the file they are in, and before the part is done it has the new name. So
all of this also holds if the power of the computer fails, as far as the disk has what it says. On Windows nobody can wait for a name.

If the half written file is gone, or has other bytes than those that were saved, the step ends with an error of the kind `Changed`, and so
does every later start. The position is saved, and nobody else has the items before it. What is missing is noticed before a function is
called for an item. So the file belongs on a disk that stays, and that all processes share. If the file is there again, the run goes on. If
the database has lost its last commits, what was saved then can be in the file of a later owner or in the finished one, and is taken from
there.

What the disk refuses is an error of the step (R31), such as a folder that is not there or a disk without room, and the next start goes on
from what was saved. Whatever can be known before is said before anything is read, such as a name that no file can have. After each
write the engine looks whether the file is as long as it should be.

Each part has a file of its own. If another part or step of the start writes the same one, this part is refused, because the last one of
them would replace the others. So it is in every later start, until the program gives it another name. A part that has begun a file goes on
with that one: if it is called otherwise now, the step ends with an error of the kind `Changed`.

What nobody needs any more is deleted: the files of earlier owners once a later one has saved something, and that of an owner who has not.
Nothing else in the folder is touched. So what a run has left that was given up stays there (R5), as does a file whose step was left out
(R4). One can also be left if a process dies at the wrong moment or the database has forgotten who has written it.

With `pack` each save is a packed file, and all of them one behind the other have to be one as well, as with gzip and zstd. A part that has
begun to write without it does not go on with it, or the other way round (R28).

## Sources

**R26. A reader gives every record with the position after it**, also a record it cannot read. An error without a
position ends the step, and so does a position that comes back from JSON as another one or not at all. What was read
before it is saved first (R16). A quote that is never closed in a file of `csv` is such an error, because everything
after it is inside of it. A file that was written without quotes is read with `quotes(false)`.

Each record needs a position of its own, such as the number of a page together with that of the row on it. A start that goes on
after the first of two records with the same position would pass over the second. So two in a row end the step with an error
of the kind `Misuse`, and nothing of the chunk is saved, so that every start ends like this. The second one can be the first
record of the next chunk. So the engine reads one record more before it saves a chunk, and looks at that one as well. It also
compares the first record behind a position with that position, because a source could begin at it and not behind it. The
sources of this crate see to this themselves, and are not asked for more than the chunk: a query of `pages` for what is not
done yet gives other rows once these are saved. If a source fails in the place of the second record, or has not given it when
the time of the chunk is over (`or_after`), nobody can look, and what was read before is saved (R16).

A reader hears what is saved (`saved`): the position behind which the next start would begin, after each save that moves it, and
between two calls for a record. So a source can acknowledge messages, or forget what it keeps. If that fails, it is as if the
next record could not be read. After the last save the part is done, so it is only a warning then, and nobody waits for it for
longer than a lease. A reader whose place another one has taken hears nothing more, and after a crash the call can be
missing. So whoever acknowledges messages like this still has to know those that come twice.

Files are protected in the same way in every format: `csv`, `fixed_width`, `lines`, `json_lines`, `json_array`, and several
of them one after the other (`files`). A record that cannot be read is one bad record, and its error has the text that the
file has for it. Reading goes on behind it. Where nobody can tell where the next record begins, the step ends. In a JSON
array that is a quote or a bracket that is never closed, a bracket that is closed by one of another kind, and a missing `]`
at the end, because the file was most likely cut off. So does anything behind that `]`. A record has up to 64 MiB, so that
one without an end does not fill the memory. A line ends with `\n`, `\r\n` or `\r`, and the last one needs no end. A byte
order mark at the beginning of the file belongs to no record. Whoever goes on in the middle of a large file does not read
what comes before that. A reader that cannot read on says so each time it is asked, and never that it has come to the end.

No value of a file changes silently. A type that asks for any value, as `Decimal` does and what is behind `flatten`,
gets a number only if that is worth exactly what the file says, and else the text. `007` in a field is a text, too. What the
type makes of that is its own matter: `BigDecimal` takes the binary value of an `f64`, and is better read as a text. What
`csv_line` and `json_line` write for a record is read back as the same values. Only an empty text in an `Option` is no
value any more in a file of `csv`.

A column of `csv` that the type has no field for is left out. Each start says so once for each file, and names the fields for which there is
no column as well, because a column with a new name is in both. If only fields are left over this is no warning: they can have
another name (`alias`) or a default. With `exact_columns` a column without a field ends the step before a row is read. An error
about a field names its column.

The settings of a file, such as `skip_lines`, `comment` or `decode`, change what its rows are, and not how the lines are
counted. A file whose lines end with `\r` alone is refused if lines of it are to be left out, because all of it is one
line then. The same goes for a single line that is left out and has a `\r` in the middle, because nobody can tell
whether a row begins there. If it is a comment behind some rows, the step ends there. A row that cannot be read with the
settings is a bad one. The function for `decode` can say that somebody else is to blame, as any other (R19, R21).
Whoever goes on needs the same settings (R28).

A packed file is read through a function of the job (`unpack`), which makes the text of it. If that function stops in front of
the end of the file, as one does that only knows the first member of several, the step ends with an error. Nobody can jump to a
place in there, so a start that goes on unpacks everything before it once more, without looking at it. Within a start the text
since the last save is kept, up to 64 MiB, so that another try (R19) does not begin at the top.

The parts of a step can each read a piece of one file (`pieces`). All pieces together have the records of the file, each of them
once and with the same position. Where a record begins is never guessed: the file is read once to find the places at which it
is cut. There is one piece at least, and no other one without a record. The order of the file (R17) only holds inside of a
piece, so that a later record can be written before an earlier one.

Reading can go on in a task of its own while a chunk is worked on or saved (`ahead`), and a function that only computes can
work on the records on several threads (`compute`). Both belong to reading, so they do not wait until a chunk is saved
(R17). The records come in the same order and with the same positions, and no more of them are read ahead than set. An error
or a panic comes at its place, after everything that was read before it. Only the source itself can say that it is at its end:
if the task is gone without having said how it ended, that is an error. What the function of `compute` returns as an error is
about the item (R21). The source hears of what is saved between two records, as it does without this. Who waits for the next
record can give up, and it comes with the next call, so nobody has to wait for a source that is busy. Nothing of all this is
stored, so the next start can read in another way.

**R27. Keys of pages are unique and ascending.** `pages` looks at a whole page before it gives out an item of it. A number
that does not grow, or a key that is there twice, ends the step with an error of the kind `Misuse`. A key of several fields
is a tuple, and is compared field by field. What was read before the page is saved, and nothing of the page is. So every
later start and every other process that gets the part come to the same page and end with the same error, whatever was
saved before.

The last item of a page is only given out once the next page is there. That one is fetched after the item before the last, so
it begins with the last one again, and two items with the same key are found on both sides of a border as well. If an item
is not there again, because somebody has deleted it meanwhile, it is given out all the same.

Texts are not put in order here, because a database may sort them differently, and neither is any other key that is no
number and no id of MongoDB. For these the next page is fetched before an item of the page is given out at all. What the
database gives after a key cannot have that key, nor one that came before it in the page. If it does, the step ends.

A query that does not look at the key, such as one for what is not done yet, gives items again that were given out before. This
is no mistake as long as they are not saved. So nothing more is read until they are, and the chunk ends there, with fewer
items than set. An item that comes again after that ends the step, such as one that was set aside and is not marked as done
either. A row that others write meanwhile is no such item, and is read as well, also if its key is smaller than the last one.
If such rows come before the engine knows what kind of query it is, they can look like the mistake with the texts. So it asks
for what comes after the first item of the page, and only a query that does not look at the key gives that item again.

**R28. A part remembers what it reads from.** The source describes itself: the name of the key, or the
size and a fingerprint of the file, or its size and its time if that was asked for with `by_time`. The
description is saved with the first chunk. If it is another one when the part is carried on, the step fails
and shows both, before it reads or writes. It is compared once more at the end of the source and whenever
reading begins again. For a file its size and time are enough, unless they have changed or are only seconds
old. They are also looked at while the file is read, so that a file that is written anew in the middle of the step is noticed
before more of it is used. For several files the description is the list of what each of them says, in their order and
without their names. For a packed file it is the one of the packed bytes. A `list` says its name, how many items it has and a
fingerprint of them, in which the order of the fields of an item does not count.

A source can also say how it reads that (`settings`): the delimiter of a file, or what a query asks for. This is saved beside the
description, and a start with other settings fails in the same way. Only what both sides say is compared. So a newer version of a
source can say more about itself, and go on with what an older one has begun.

A piece of a file (R26) has both in it, because the split is stored long before the last piece is read. If the file is another one
by then, or is read with other settings, the part ends before it reads anything, in every start.

With `at_least` a part has to have so many records. If there are fewer, the step ends with an error, no function is called,
and nothing is saved, also not what the source is. So the next start can read another one, such as the whole file. The
records are counted before anything else is done: in the first chunk if that is large enough, and else by reading so many of
them once more than the others. If the source fails meanwhile, nothing is saved either. A part for which something was saved
is not asked again, and a step that is split into no parts is not asked at all.

What can be read only once, such as standard input or a pipe, is refused before a row of it is read, because
whoever goes on has to read once more from the middle. If a file ends somewhere else than it did for its
description, the row at that end is not read, and the step fails.

A step also fails if it does something else now, and so does a part. One that has written or sent items
cannot become a `.tx` or `.run`. One that has items on their way out cannot write them. One that writes a file cannot do anything else with
its items, and one that has done something else cannot write a file. And one that has begun
with steps inside of it cannot do the work itself: what those have done would be done once more, and nobody
would do the rest.

**R35. `rows` and `documents` write the order themselves.** `postgres::rows` and `mysql::rows` get a query and `mongodb::documents` a
filter, and the engine adds the order, where each page begins, and how many rows it has. So the order cannot be missing, and
the rows are compared by the same rules as they are sorted: by those of the collation of a text, and across all types that
the values of a key have in MongoDB.

Each row needs a key that no other one has, of one or several columns. The database says which keys are the same. Two rows
with the same key, in a page or on both sides of a border between two, and a row without a value in its key end the step with
an error of the kind `Misuse`, before a row of the page is given out. Every later start ends like this. For rows without a
value the engine looks before it gives out the first row, and once more at the end, because no page would show them. In MongoDB
a list as a key counts as none, because the documents are not sorted by all of it.

In MySQL and MariaDB there are keys for which the order is not sure. Before these servers sort, they cut off what is longer than 1024 bytes
(`max_sort_length`). They sort an `enum` by another rule than they compare it, and MariaDB texts with a collation that looks at accents
and case. A `float` is not the same any more once it was a text, and neither is a `timestamp` in the hour that comes twice in summer
time. All of these end the step with an error of the kind `Misuse`.

A position is the value of each key as a text, so that no digit gets lost, and a time looks the same whatever the settings of
a session are. In MongoDB it also has the type. The source describes itself with the query or the filter, the names of the keys,
and a fingerprint of the values that are bound or in the filter, but not with these values, because they can be personal data.
Spaces and comments in a query do not count, and neither does the size of a page. A row that does not fit the type of the
program is a record that cannot be read (R26). A query without a `key`, one with several statements, and pages without a row
(`page(0)`) are refused.

## Stopping

**R29. A start that is asked to stop finishes its chunk, gives its parts back and ends as stopped.** Its own process
can ask it (`stop_on`) or a signal of the system (`stop_on_signals`), or somebody else asks all starts that are at work
on the run (`stop` of the store). They hear of that with their next heartbeat, after a third of a lease at most, and one
that begins later was not asked. After the wish to stop no new step begins, and no part. A function that is under way is
not interrupted, and can ask `cx.stopping()`. Once it was told to stop, no item is blamed for an error any more. The
chunks of all steps that run beside each other are finished: the first step that stops waits for the others, also for
what a function does after the work of its part, because its error may make the job drop them. All steps together wait
for half a lease at most.

A passing error (R19) is not tried again after the wish to stop. There are three exceptions. What was sent or
done is saved, however long it takes within the two minutes. The parts are given back, and the end of the
start is noted. Each of these takes half a lease at most, also if the database does not answer.

The start returns an error of the kind `Stopped`, even if the job swallows the one of the step, so that the
process does not look as if it were done. If something else failed as well, the error and the row of the
start show it. The next start goes on at once, without waiting for a lease. If the job was done anyway, it is
completed, and if its last chunk fails, it has failed. The database has the rest of the half lease to say that
nothing is left of a split step, but at least a tenth of a lease, because the last function can have taken
longer than the half. If the answer takes longer, the start ends as stopped, and the next one completes the
run.

With `Job::stop_within` the start has ended so long after the wish to stop, also if the database does not answer. Nine tenths of this
time are for the work, in place of the half lease. What still works after that is cut off, also the function of the job. Its transaction
is undone, and items on their way out are in doubt, as after a crash (R22). But its part is given back, so that the next start goes on at
once, and the error and the row of the start say what was cut off. The rest of the time is for that, in place of the other half lease. The
time begins when this process hears of the wish. Only a function that does not let go of its thread can make it longer. PostgreSQL may still
be working on a statement then. It ends that within two seconds, and with version 13 only once the statement is done. MySQL and MariaDB
work on it until the next owner of the part ends the session (R15).

With `Job::stop_on_signals` the wish is SIGTERM or SIGINT, and on Windows Ctrl-C. The first of them stops all starts of this program with
this setting, also those that begin later. The next one ends the program at once, with the code 143 after SIGTERM and 130 after the others,
also if a function does not let go of its thread. So does one that comes while no such start is at work, as if nobody had listened.
Another one within a second counts as the same, because some programs send each of them twice, such as `timeout`.

## No silent settings

**R30. A setting is followed or refused.** The same goes for what somebody asks for who looks at the runs: all of it holds for each
run in the answer. Refused are `max_starts(0)`, `chunks(0)`, `at_once(0)`, `tries(0)`, `or_after(0)` and `stop_within(0)`, `at_once`
where no function gets a single item, as those of `map`, `filter_map` and `send_one` do, `tries` where no function has a
result for each item, `tries` that with all pauses between them do not fit into the `stall_limit`, `max_in_doubt` with
`Doubt::Resend` or where nothing is sent, a `max_reject_share` that is not between 0 and 1, `keep_rejected` in front of
something that makes other items, such as `with_position`, `pauses` that begin with zero, end before they begin or last longer
than an hour, a lease of less than a second or more than a hundred years, and a `stall_limit` of zero, also of a step. A step
inside of a part cannot have a longer one than the step around it, which would end first, and no limit or share for bad
items if that one has a limit for all its parts, which would not know of them. Of a file are refused
`pieces(0)`, `pieces` together with `unpack` or of a piece, `exact_columns` if the type does not name its fields or the file not its
columns, a byte of `csv` that would mean two things, and `fixed_width` without columns or with one that is 0 bytes wide. Of a file that is
written are refused a path without a name at its end, and one that another part or step of the start has (R34). In MongoDB an address with
`loadBalanced=true` is refused as well: once a call was cut off there, the driver mixes up the answers to all later
ones. And `prepare` refuses a server of MongoDB that is neither in a replica set nor a router, because it has no
transactions. In MySQL and MariaDB are refused connections with another character set than `utf8mb4`, because a text would be stored as
another one, and a step whose name has more than 750 characters together with the names around it, which is more than an index takes.

A part that comes back without having done anything is an error, and so is one that is used twice, or after its function has
returned. So is a function that returns another number of results than it got items, with `write_each`, `map_chunk` and
`send_each`. The job cannot hide this: if it goes on, the start fails all the same. Every setting of a step works the same
before `.write` and before `.send`. To read nothing ahead (`ahead(0)`) and to compute on no thread
(`compute(0, ..)`) are refused as well.

## Errors

**R31. An error names its step and says who failed.** Its kind is `Function` if a function of the job returned it, and
`Database` if the database refused a call of the engine or has lost something. It is `Unavailable` if the database could
not be reached, did not answer in time, or said all the time that the same can work later (R19), no matter whether the
engine has asked it or a function of the job. An address of a database that cannot be read is a mistake of the program
(`Misuse`). A part is named with its step, and if a step runs another job, both steps are named. The whole chain of
reasons is kept, down to the words of the database. The error of the start has all of it, and the row of the start its
first 4,000 characters.

Such a text can have data of an item in it, for example the value that the database refuses. `Job::mask` changes every text before it is
stored or logged. The error that the start returns stays as it is, and has the changed text beside it (`Error::masked`) for a program that
prints it. `Job::mask_data` changes the data itself before somebody sees it: the key of the run and the position of an item, in the log, in
the table of the items that were set aside and in every error of the engine, also in the one that the start returns. What it makes of a
position is kept as JSON if it is JSON, and otherwise as a text. What the next start needs stays as it is, which is the key in
`batchwright_run` and the positions in `batchwright_part`.

If one of these two functions panics, or the code that puts an error of the job into words, the text is `it cannot be shown, because the
function for it has panicked`. Nothing else ends because of it.

The kind also says what to do next, and `exit_code` makes a number of it for whoever has started the program. It is 75 if
the next start can just go on later (`Stopped`, `Running`, `Unavailable`, `Lost`), and 78 if somebody has to look at it
first (`Changed`, `GivenUp`, `Abandoned`, `Tables`, `Misuse`). It is 1 for the others, of which nobody can tell.

## Watching and operating

**R32. A start says what it does.** It does so through `tracing`. Every event and every span has the target `batchwright`, whatever it is
about, so a filter can go by that in all versions 1.x. All of it is in a span `job` with the fields `job` and `key`, and what is about a
part in one span `part` with `step` and `part` inside of that. The spans are there on every level, and that of the start is closed when
`Job::run` comes back. So a program that sends its spans away can end right after the job. A time is a number of milliseconds, in a field
whose name ends with `_ms`.

These four say how a start has ended, one of them for each start that has begun and for each one that was refused. Their words, levels
and fields stay the same in all versions 1.x, and so do the fields `job`, `key`, `step` and `part`. So an alarm can go by them. More
events and fields can come.

| | | Fields |
|---|---|---|
| `INFO` | `the run is completed` | `run`, `start`, `elapsed_ms` |
| `INFO` | `the run was completed before` | `run`, `start`, `elapsed_ms` |
| `INFO` | `the start was stopped`. If something went wrong as well this is a `WARN`, and has an `error` | `run`, `start`, `elapsed_ms` |
| `WARN` | `the start has failed` | `run`, `start`, `elapsed_ms`, `error` |

In between a start says what happens to it. A warning means that somebody may want to look, so what passes within a second is only
said on the level `DEBUG`, and so are each single wait for a connection (R15) and the steps inside of parts, of which there can be thousands.

| | | Fields |
|---|---|---|
| `INFO` | `a step begins`, before its first function is called | `step` |
| `INFO` | `the step is done`, with the counts of all starts. If that was so before, `the step was done before` on the level `DEBUG` | `step`, `read`, `written`, `rejected`, `in_doubt`, `elapsed_ms` |
| `INFO` | `at work`, every 30 seconds for each step at the top, with what this start has saved for it, and the records of each second since the line before | `step`, `read`, `written`, `rejected`, `per_second`, `elapsed_ms` |
| `WARN` | `nothing was saved for a while`, after a sixth of the `stall_limit` (R15), once after each save. Not for a part if it is a step inside of it | `step`, `part`, `after_ms`, `stall_limit_ms` |
| `WARN` | `a part has failed`, at that moment, also if others go on for hours | `step`, `part`, `error` |
| `WARN` | `an item is set aside` | `position`, `kind`, `reason` |
| `WARN` | `tries again`, why, and after which pause | `error` |
| `WARN` | `a statement has failed, and the function has gone on. What its other statements have written is saved`, in MySQL and MariaDB, once for each step (R21) | `step`, `part`, `failed` |
| `WARN` | `the database does not answer`, while the start still waits, after 5 seconds or half of the time that the call has, once for each call, but for the heartbeat only once until it works again. If the call waits for that on purpose, `waits for another transaction to end` | `what`, `after_ms` |
| `INFO` | `the database answers again` | `after_ms` |
| `WARN` | `the leases cannot be renewed`, once, and an `INFO` when `the leases are renewed again` | `after_ms`, `error` |
| `INFO` | `goes on with a part that was begun before`. If its processes have vanished before they saved anything this is a `WARN` | `step`, `part`, `position` |
| `WARN` | `another process has the part now` | `step`, `part` |
| `INFO` | that it waits for another process or for another step, once for each part | `step` |
| `INFO` | `waits for a connection`, and which setting lets more functions have one, as soon as the parts of a step have waited for 5 seconds in all (R15). Once for each step at the top, with what is inside of it | `step`, `part` |
| `INFO` | that `a signal`, `the program` or `somebody` `has asked this start to stop` (R29) | `signal` |
| `WARN` | `a signal came again, and ends the program at once`, outside of the span | `signal`, `starts` |
| `WARN` | `the job goes on without a step that has failed` | `step`, `failure` |
| `WARN` | `a function panicked, and the job has gone on` | `step`, `error` |

A start asks the database for a sign of life every few seconds. So the first of these lines about the database comes within 10 seconds after
it has gone away, also if only a function of the job works, which the engine cannot look into. A function that keeps the thread for itself
is not taken for a database that does not answer.

The report of a start has the counts of each step, whether the step was done already when this start came to it, how long the start was in
it, and where the time went (R38). It also has the numbers of the whole run, over all its starts and processes: what was read and written,
what was set aside or is in doubt, and how many steps have no result. `is_clean` says that nothing of the last three was left. They are
those that the run has from the moment of its end (R33), so no other question is asked for them, and a start that finds the run completed
reports the same.

**R33. Whoever looks at a run changes nothing.** `find`, `runs`, `starts`, `steps` and `rejects` read what is saved, and hold
nobody up. Whether a process is alive is judged by its last heartbeat and its lease.

A run that somebody works on says so, whatever became of the start that began last: it has the number of starts at work, and
of these it shows the one that was heard of last. Only if there is none it shows the one that began last. What the starts of a
run have read and written, what was set aside or is in doubt, and how many steps have no result (R4) is added up when
somebody asks. A run that is completed has these numbers from the moment of its end, so nobody has to add them up any more.

Nobody has worked on a run because a start of it was refused (R5). So it counts as idle (`idle`) also if a scheduler tries it every minute.
Whatever depends on the time, such as how long ago something was, goes by the clock of the database. So do all times that are stored, because
the clock of a program can be wrong by hours. Only in MongoDB a step has the time of its program until its parts are made, right after that.

`delete` only takes runs that have ended, with everything about them. A start with the same key does its work again after
that, in a run with another number.

**R38. A start tells what it has done.** The function that is given to `Job::watch` is called after each save that gets a part further,
when the start is done with a step, and at the end of the start. It gets what is new since the last time: the counts, and where the time
went. So whoever adds all of it up, also that of several processes, has all that they have done. After a crash the last of it is missing.
It gets everything as it is, also the key. If it panics, a warning says so, it is not called any more, and nothing ends because of it. A
start that is refused or finds the run completed does not call it, and nobody is told of a step that was done before.

The time goes to reading, to the functions that work on items, to those that write or send, which is also what a file takes that the step
writes, to the calls with which the engine saves something, and to waiting: for another process, for a connection and for the next try. That
of several parts at the same time is added up, so it can be longer than the step.

The history has a row for each start and each step at the top to which it has come, with what is inside of the step, and for each thing
that each start does. The row says how many parts the start took, what it has saved, where the time went, and how it ended: as
`completed`, `stopped` or `failed`, and why. Without an end the start is still in the step, or it has vanished there. A step that was done
before the start came to it has no row. The rows are written with the heartbeat, and once more before the end of the start is noted. So
after a crash they are behind by a third of a lease, and never in the transaction of a chunk. Nothing depends on them: this is a call
of its own, which holds up neither the heartbeat nor the job, and if it fails, one warning says so and the job goes on. A start that has
ended is not written about any more, however late a call arrives.

**R40. What an operator asks and does is a command.** `operate::operate` gives a program the same commands for every store, and the program
`batchwright` has them for everybody else. `runs`, `show`, `rejects` and `check` only look (R33). `show` alone has the answer to what has
happened in the night: how the run stands and why, which steps have failed and why, what was set aside, how far a file is that a step writes
(R34), what each start has done, where its time went, and what somebody can do now. If a process has vanished after it has saved something,
it counts as heard of at that moment, also if its last heartbeat was before that. `rejects` says what it means for an item to be in doubt
(R22).

`check` is for an alarm. It ends with 0 if all is well, and with 2 if something is not. Then it names each run with what is wrong with it: a
job of which no run was completed in time (`--late`), also if it was never started, a run that nobody goes on with (`--idle`), and one that
was completed although something was left out (`--unclean`). Every command ends with 1 if the database does not answer or refuses it, and
with 64 if the arguments are wrong. A `check` that is not told what to look for is wrong as well, or an alarm would be silent for ever.

`abandon`, `again`, `drop-step` and `delete` cannot be undone. Without `--yes` they say what they would do, do nothing and end with 64.

With `--json` the output is one object in each line. In all versions 1.x its fields keep their names and what they mean, and only new ones
come. The words without it can change.

Keys, errors and positions can come from outside. No character of them reaches a terminal that would obey it. If nobody reads the output to
its end, as with `| head`, the command ends and nothing is wrong.

The program `batchwright` shows the password of an address nowhere, also not in the error about an address that it cannot read. It refuses an
address of PostgreSQL, MySQL or MariaDB on another computer that does not say whether to use TLS (`sslmode`, `ssl-mode`), because the
driver would go on without it and not say so.

## Testing a job

**R39. A test can let the process of a job die at every moment.** `testing::at_every_crash` runs a test once without a crash, and notes each
call with which the job changes something in its store. Then it runs the test once more for each of them, and every time one thing
goes wrong:
- The process dies right before the call, or right after it, when the call has worked and nobody has heard the answer. It also dies while a
  function works that is told whether its work may have been done before, which are those of `.run` and the ones that send: each
  time that this function waits for something.
- The database undoes a transaction at its end, and the same process does it once more (R19).
- The start is asked to stop (R29): once it has a part, and in front of each save.

After that the program is started again until it returns without an error, and then the test looks at what is there. A program that is not
done after ten starts fails the test, and so does a start that does not come to its end. Without a crash it has ten minutes for that. All others
have a minute, or twenty times as long as the longest one without a crash if that is more. If the clock of the test is paused, ten seconds take the
place of each minute. A test in which no job has done anything fails as well, because it says nothing.

What dies does not clean up. Its functions are dropped where they are. Its transactions go away with them and not with a call, so the
database undoes them. Its parts are not given back, and its start has no end. But nobody waits for a lease: those of the dead process are made so
short that they are over at once. So the next start finds all of it as it would be some time later (R11, R13).

A test that fails says which crash it was, in words such as ``the process died right after the 3rd chunk of `load` was saved``, what the job has
done in each start, and the number with which `at_crash` runs this one alone. The same job has the same numbers each time.

The program is tested as it is, with any store. Every job belongs to the process that the program starts in its own task, or with
`Job::spawn`. Of moments that only differ in the number of a chunk or a part ten are tried, with the first one and the last.

`testing::chunks` runs steps in a run of their own, and there the process dies after so many chunks were saved. No other chunk is saved after that,
also if several parts are worked on at the same time. Then the run is given up, unless it was completed before (R5).

All of this is behind the feature `testing`. A program that is built without it has nothing of it.

## What the engine cannot see

- A writer that uses another connection than the transaction it was given. Its rows are not protected.
- In PostgreSQL, that a function or a trigger compares the `xmin` of a row with the number of the transaction. Behind a savepoint,
  while the engine looks for a bad item (R21), the rows have another one.
- What a function leaves in the session of its transaction, such as a temporary table or a lock that belongs to the
  session. Another function can get the same connection later. In PostgreSQL a connection is not used again if one of
  the usual settings was changed for the whole session. In MySQL and MariaDB it is the same, also if a temporary table is left.
- In MySQL and MariaDB, that a writer passes over the error of a statement, as with `let _ = ..`. Only this statement is undone. The
  others are saved, and the step counts all of its items as written. A warning says so (R32), unless the statement has failed before
  the server came to a table, as one with a wrong name does.
- In MySQL and MariaDB, that a table has no transactions, such as one of MyISAM. What was written there stays if the chunk is undone,
  and comes twice when it is written again.
- That a statement is larger than MySQL or MariaDB takes (`max_allowed_packet`). The server closes the connection while it is still on
  its way, which looks like any lost one. So the chunk is written again for as long as the step says, and then the step ends with
  an error that names this as a reason. Write fewer items at once (`chunks`).
- That the server has vanished to which a function has a connection of its own, for example one from the pool. In
  PostgreSQL, MySQL and MariaDB the function waits until the operating system gives up, which takes Linux a quarter of an hour.
  So give its queries a time limit, and make the pool with `pool_options()`, which has an example of both. With
  `net.ipv4.tcp_retries2 = 8` Linux gives up in less than two minutes.
- A value that changes the result but is neither among the parameters nor part of the source's own
  description, such as a changed `where` clause of a query for `pages` that does not say what it asks for (`of`, R28).
- That a quote was forgotten in a file, if a later field has quotes. The first of these closes it, and the rows in
  between are a part of one value.
- That a column of a file is left out, because the type is a tuple with fewer fields, or a map and two columns have the same
  name. That a field of a JSON object is left out, because the type has none for it.
- That a file was cut off before the step has begun, if what is left of its last record looks like a whole one. In a JSON array
  and in a packed file it is noticed.
- Rows that appear behind the position while the job runs, such as an id that was drawn early and
  committed late. Give the query an upper limit below which nothing can appear any more.
- That a source gives other items behind the same position, such as one that reads from a queue. When items are read once more
  after a passing error (R19), these others are worked on in their place, and the first ones are lost if the source has
  acknowledged them (`saved`, R26).
- That a query for pages has no `order by`, as long as the rows still seem to come in order. PostgreSQL gives a row behind all
  others once it was updated. If the key is further than this row by then, the row is not in the answer, and the run is
  completed without it. No test shows that, because nothing was updated there. The same goes for texts that are out of order
  inside of one page (R27): if a process dies in the middle of the page, the next one passes over some of them or does
  them again. `rows` and `documents` write the order themselves (R35).
- Two rows with the same key, if a page of `pages` has only one row. And rows that `fetch` leaves out itself, if a page gets
  empty by that: it counts as the end.
- A query for pages that sorts texts by other rules than it compares them, such as another collation. The
  rows in between are passed over. The same goes for `{ _id: { $gt: last } }` in MongoDB if the `_id`s have
  several types. `rows` and `documents` do both by the same rules.
- Whether the outside acted on a request whose answer was lost. That is what `Doubt` is for.
- That a step was renamed after it was done, if it does not say so (`.formerly`). Its new name is a new step, and its
  work is done again.
- That a process was frozen in the middle of sending, or just before the function of a `.run`. When it
  wakes up, it goes on, although others may have done the same meanwhile.
- The same just before a file gets its name. This only does harm if the run was given up since then, and the next round has written the file
  anew: the old one takes its place. Otherwise nothing is left that could get the name.
- Two parts that write the same file, if no start has worked on both of them (R34). The last one replaces what the other has written. So
  put the number of the part into the name. The same goes for two runs.
- That somebody has taken the finished file away before the part was done. If the process dies at that moment, the next start finds neither
  this file nor the one that it was made of, and ends like one whose disk is gone (R34). So do that in a step of its own.
- What the database has lost in a failover. The note about a chunk that went out can be among it, and then
  the chunk goes out again as if for the first time. A result that a process has seen can be another one
  afterwards.
- What a function takes out of its part in a variable of the job, such as the result of a step inside of the
  part. If a failover takes that step away, the next step outside of the part begins all the same, because it is
  only asked for the steps beside it (R12). It can read what it needs from the database.
- Which part kills a process that works on several at the same time. They can all be given up (R13).
- Which row breaks a rule that the database only checks at the end of a transaction. The one that is set
  aside for it can be another one.
- The difference between values that are the same in JSON, such as `Some(None)` and `None`.
- Whether a step was split if it has one part and the input of that is `null`, such as `()` or `None`. It
  looks the same as a step that was not split, and can become one.
- In MongoDB, that a writer ended the transaction and began another one in the same session, and that a client
  the program has made itself goes through a load balancer (R30).

## The defects of Spring Batch 6 as a checklist

Between 6.0.1 and 6.1.1 the new chunk engine of Spring Batch had 13 defects that lost, repeated or hid
work. Each of them is a case here.

| Spring Batch | What happened there | Rule |
|---|---|---|
| 2de325d1b | the position moved although the chunk failed | R16 |
| #5120 | a stop ended in a version conflict | R29 |
| #5199 | the state of the step was saved outside of the chunk's transaction | R16 |
| #5210, #5247 | items were written twice while the bad one was looked for | R21 |
| #5361, #5377 | a rejected item spoiled the ones after it | R21 |
| #5509 | a write that was tried again returned on a dead transaction, and the chunk was lost | R19, R20 |
| #5558 | a failure while looking for the bad item lost the rest of the chunk, and the step completed | R4, R21 |
| #5594 | a failed commit made the next start skip the chunk | R16, R18 |
| #5599 | an item that was set aside was worked on again after a restart | R16, R21 |
| #1145 | the state was not restored when the first chunk had failed | R16, R28 |
| #5639 | an interrupted process left the step completed with input unread | R4, R29 |
| #5665 | a transaction that could only be rolled back counted as written | R20 |
| #5686 | after tries on a dead transaction nobody asked whether the item could be set aside, and the step failed | R19, R21 |
