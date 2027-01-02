A transaction of your database cannot take back a mail. So a batch job can promise less for what leaves the database than for the rows that
it writes. This chapter says what it can promise, and what you have to decide.

# What "in doubt" means

Your program sends a request, and the answer gets lost:

```text
   the job                                    the service
      |                                            |
      |  "pay 500 to Kim"                          |
      |------------------------------------------->|  pays 500 to Kim
      |                                            |
      |                 X - - - - - - - - - - - - -|  "it is done"
      |      the connection is lost, or the job is killed
      |
      ?   Was it paid or not?
```

For the job this looks the same as a request that never arrived. It cannot tell the two apart, and no program can. Such an item is **in
doubt**.

But the engine knows exactly which items are in doubt, and keeps their number small. Before a chunk goes out, it writes a note about the
chunk into the database. If the process dies then, the next start finds the note. So only the items of one chunk are in doubt, for each part
of a step. All chunks before it were sent, and none behind it was.

What happens to an item in doubt is your decision. There are two ways:

| | An item in doubt | So every item arrives |
|---|---|---|
| [`Doubt::Resend`](crate::Doubt::Resend) | goes out again | at least once, and now and then twice |
| [`Doubt::Record`](crate::Doubt::Record) | does not go out again. It is recorded, so that somebody can look into it | at most once |

# Send it again, with a key

Take `Resend` if the other side notices that it has the item already. Many services take a key with each request for this, often in the HTTP
header `Idempotency-Key`. If a request comes with a key that the service knows, it does nothing, and gives the same answer as the first
time. Such a request is called **idempotent**: if it is sent twice, this has the same effect as sending it once.

This program needs no database, so you can try it. Every third answer of its bank gets lost:

```rust
use batchwright::memory::{Memory, MemoryTx};
use batchwright::{Cx, Doubt, Error, Job, Result, fatal, list, passing};
use std::collections::BTreeMap;
use std::io;
use std::process::ExitCode;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};

/// In place of a service. It knows each payment by its key.
#[derive(Default)]
struct Bank {
    paid: Mutex<BTreeMap<String, i64>>,
    calls: AtomicU32,
}

impl Bank {
    async fn pay(&self, key: String, amount: i64) -> io::Result<u16> {
        self.paid.lock().unwrap().entry(key).or_insert(amount);
        match self.calls.fetch_add(1, Relaxed) % 3 {
            2 => Err(io::ErrorKind::ConnectionReset.into()), // it is paid, but nobody hears of it
            _ => Ok(200),
        }
    }
}

async fn wages(cx: Cx<MemoryTx>, bank: &Bank, month: &str) -> Result<()> {
    let wages = list("wages", vec![("kim", 500), ("lee", 700), ("park", 650), ("choi", 480)]);
    let wages = cx.step("pay").read(wages).at_once(2).max_rejects(10);
    wages.send_one(Doubt::Resend, async |(name, amount), _again| {
        // The same key each time that this payment goes out, in every start.
        let key = format!("wages/{month}/{name}");
        match bank.pay(key, *amount).await.map_err(passing)? {
            200 => Ok(()),
            401 | 403 => Err(fatal("the bank does not let us in")),
            429 | 500.. => Err(passing("the bank is busy")),
            status => Err(format!("status {status}").into()),
        }
    }).await?;
    Ok(())
}

async fn run() -> Result<(), Error> {
    let (store, bank) = (Memory::new(), Bank::default());
    let job = Job::new("wages", "2026-12");
    let report = job.run(&store, async |cx| wages(cx, &bank, "2026-12").await).await?;
    println!("{report}");

    let (calls, paid) = (bank.calls.into_inner(), bank.paid.into_inner().unwrap());
    println!("{calls} calls for {} payments", paid.len());
#   assert_eq!((calls, paid.len()), (5, 4), "the guide says other numbers");
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error:?}");
            error.exit_code().into()
        }
    }
}
```

Here it says `5 calls for 4 payments`. There are three rules for the key:

- It is the same in every try and in every start. So make it from the key of the run and the key of the item, and not from a clock or a
  random number.
- Each item has its own. One key for a whole call does not work, because the same items can go out again together with others.
- It belongs to this work alone. If the wages of November had the same keys as those of December, nobody would be paid in December.

Some services have no such key. Then look for something that does the same: a file with a fixed name, a `PUT` instead of a `POST`, or a
question whether the item is there already. The last argument of the function (`_again` here) is `true` if the item may have been sent
before. That is the moment to ask.

# What the function returns

The function for [`send_one`](crate::Reading::send_one) gets one item, and says what became of it. Only you know what an answer of your
service means. So this is the most important part of a job that sends:

| What you know | Return | What happens |
|---|---|---|
| the service has taken it | `Ok(..)` | it counts as sent |
| there was no answer, or one that says nothing, such as 500 | [`passing(error)`](crate::passing()) | it is in doubt. With `Resend` it goes out again after a pause. With `Record` it is recorded |
| the service has not taken it, but may do so later, such as 429 and 503 | `passing(`[`not_sent(error)`](crate::not_sent())`)` | it goes out again after a pause, with `Record` as well |
| the service does not want this item, such as 400 and 422 | any other error, such as `not_sent("status 422")` | it is a bad item. It is set aside, up to the limit (`max_rejects`) |
| the service wants no item at all, such as 401 | [`fatal(error)`](crate::fatal()) | the step ends at once |

Give your HTTP client a time limit, and mark all its errors with `passing`, as `map_err(passing)` does above. Most errors of a client say
nothing to the engine. Without the mark good items would be set aside because the service was away.

# Do not send it again

Take `Record` if sending an item twice is worse than not sending it. This is so for most mails, and for payments to a service that takes no
keys:

```rust,no_run
# use batchwright::{Cx, Doubt, Result, csv, not_sent, passing};
# #[derive(serde::Deserialize)] struct Mail { to: String, text: String }
/// In place of a call to your mail service. It returns the status of the answer.
async fn post(mail: &Mail) -> Result<u16> {
    Ok(200)
}

async fn send(cx: Cx<()>, file: &str) -> Result<()> {
    let mails = cx.step("mails").read(csv::<Mail>(file)).at_once(20);
    let mails = mails.max_rejects(100).max_in_doubt(50);
    let sent = mails.send_one(Doubt::Record, async |mail, _again| {
        match post(mail).await.map_err(passing)? {
            200 => Ok(()),
            429 | 503 => Err(passing(not_sent("the service is busy"))),
            status => Err(not_sent(format!("status {status}"))),
        }
    }).await?;
    if sent.in_doubt > 0 {
        println!("{} mails may have arrived or not", sent.in_doubt);
    }
    Ok(())
}
# fn main() {}
```

[`max_in_doubt`](crate::Reading::max_in_doubt) says how many items may stay without an answer. Without this setting the step ends at the
first one. Nothing is lost by that: the item is recorded, and the next start goes on behind it. But a night in which fifty answers get lost
could need fifty more starts.

The items in doubt are in the table `batchwright_reject`, each with the error. The command [`rejects`](crate::guide::running#the-commands)
shows them. Somebody has to find out for each of them whether it has arrived.

# One call for many items

Some services take many items with one call. Choose the function that fits:

| A call | Function | Without an answer these are in doubt |
|---|---|---|
| takes one item | [`send_one`](crate::Reading::send_one), with `at_once(20)` for twenty calls at the same time | the item |
| takes many, and has an answer for each | [`send_each`](crate::Reading::send_each), with `chunks(100)` if it takes a hundred | all items of the call |
| takes many, and has one answer for all | [`send`](crate::Reading::send), with `chunks(100)` | all items of the call |

If the process dies, all items of the chunk are in doubt. With `send_one` a chunk has as many items as go out at the same time, which is
twenty here. With `send_each` and `send` it has 1000 unless you set `chunks`. So always set it for these two.

Do not write a loop inside of `send`. If the call for item 500 fails, the engine does not know that the 499 items before it were sent. So
all 1000 are in doubt, and with `Resend` the 499 go out twice. Take `send_one` for one call for each item.

# Keep the answer

Often the answer has something that you need, such as the number of a receipt. For this each of the three functions has a second form:
[`send_one_then`](crate::Reading::send_one_then), [`send_each_then`](crate::Reading::send_each_then) and
[`send_then`](crate::Reading::send_then). It takes one more function, which gets the answers and a transaction. In the same transaction the
engine notes that the items were sent. So your table and the history of the job always say the same:

```rust,no_run
# use batchwright::{Cx, Doubt, Result, postgres::{Pg, PgTx, rows}};
# #[derive(sqlx::FromRow)] struct Invoice { id: i64, customer: String, amount: i64 }
# /// Sends an invoice, and returns the number of its receipt.
# async fn post(invoice: &Invoice) -> Result<String> { Ok(format!("receipt of {}", invoice.id)) }
# async fn job(cx: Cx<PgTx>, store: &Pg) -> Result<()> {
let invoices = rows::<Invoice>(store, "select id, customer, amount from invoice").key("id");
let invoices = cx.step("send").read(invoices).at_once(10);
invoices.send_one_then(
    Doubt::Resend,
    async |invoice, _again| post(invoice).await,
    async |tx, sent| {
        let ids: Vec<_> = sent.iter().map(|(invoice, _)| invoice.id).collect();
        let receipts: Vec<_> = sent.iter().map(|(_, receipt)| receipt.as_deref()).collect();
        let sql = "update invoice set receipt = sent.receipt
                   from unnest($1::bigint[], $2::text[]) as sent (id, receipt) where invoice.id = sent.id";
        sqlx::query(sql).bind(ids).bind(receipts).execute(&mut **tx).await?;
        Ok(())
    },
).await?;
# Ok(()) }
# fn main() {}
```

With `Doubt::Record` the function also gets the items in doubt. They have `None` instead of an answer, so that you can mark them in your own
table.

# First write down what goes out

If it matters what exactly was sent, use two steps. The first one writes it into a table, and the second one sends what is in the table:

```sql
create table mail (
    id bigint generated always as identity primary key,
    day date not null,
    address text not null,
    text text not null,
    sent_at timestamptz
);
```

```rust,no_run
# use batchwright::{Cx, Doubt, Result, postgres::{Pg, PgTx, rows}};
# #[derive(sqlx::FromRow)] struct Mail { id: i64, address: String, text: String }
# async fn post(mail: &Mail) -> Result<()> { Ok(()) }
async fn remind(cx: Cx<PgTx>, store: &Pg, day: &str) -> Result<()> {
    cx.step("write mails").tx(async |tx| {
        let sql = "insert into mail (day, address, text)
                   select $1::date, address, 'Please pay the invoice ' || id from invoice
                   where paid_at is null and due < $1::date";
        sqlx::query(sql).bind(day).execute(&mut **tx).await?;
        Ok(())
    }).await?;

    let mails = rows::<Mail>(store, "select id, address, text from mail where day = $1::date").bind(day);
    let mails = cx.step("send mails").read(mails.key("id")).at_once(20).max_in_doubt(50);
    mails.send_one_then(
        Doubt::Record,
        async |mail, _again| post(mail).await,
        async |tx, mails| {
            let sent = mails.iter().filter(|(_, answer)| answer.is_some());
            let sent: Vec<_> = sent.map(|(mail, _)| mail.id).collect();
            let sql = "update mail set sent_at = now() where id = any($1)";
            sqlx::query(sql).bind(sent).execute(&mut **tx).await?;
            Ok(())
        },
    ).await?;
    Ok(())
}
# fn main() {}
```

The first step is done exactly once, because it only writes into the database. All that can go wrong outside is in the second step. This has
more advantages:

- The mails stay the same, whatever happens meanwhile. Somebody can pay an invoice while the mails go out, or the job can go on only the
  next morning.
- You can look at the mails before they are sent, and count them afterwards.
- If another program of yours sends whatever is in this table, the job needs no second step.

# One file or one mail at the end

For a single thing there is [`run`](crate::Step::run). Its function can do anything. It is done **at least once**: the process can die after
the work, and before the engine has written down that it is done. So the work should do no harm if it is done twice:

```rust,no_run
# use batchwright::{Cx, Result, passing};
# async fn upload(from: &str, to: &str) -> Result<()> { Ok(()) }
# async fn job(cx: Cx<()>, day: &str) -> Result<()> {
// A second upload puts the same file in the same place, so it does no harm.
let (from, to) = (format!("out/sales-{day}.csv"), format!("reports/sales-{day}.csv"));
cx.step("upload").run(async |_again| upload(&from, &to).await.map_err(passing)).await?;
# Ok(()) }
# fn main() {}
```

The argument `again` is `true` if the work may have been done before. That means "perhaps", and not "yes". So `if again { return Ok(()) }`
is wrong, because the process can also have died before it had done anything. If doing it twice is bad, use `again` to look whether the work
is there.

A mail cannot be looked up like this. If it must not go out twice, make a list with one item of it, and send that with `Doubt::Record`:

```rust,no_run
# use batchwright::{Cx, Doubt, Result, list, passing};
# async fn mail(text: &str) -> Result<()> { Ok(()) }
# async fn job(cx: Cx<()>, day: &str) -> Result<()> {
let news = list("news", vec![format!("The sales of {day} are there")]);
cx.step("tell").read(news).max_in_doubt(1)
    .send_one(Doubt::Record, async |text, _again| mail(text).await.map_err(passing)).await?;
# Ok(()) }
# fn main() {}
```

# Writing a file

A file is no part of a transaction either. But the engine can look at what it has written into the file before, and go on behind that.
[`write_to`](crate::Reading::write_to) writes every item once, also if the process dies in between. And the file only gets its name when it
is whole. So nobody ever reads a file of which one half is missing:

```rust
use batchwright::memory::{Memory, MemoryTx};
use batchwright::{Cx, Error, Job, OutFile, Result, csv_line, list};
use std::path::Path;
use std::process::ExitCode;

#[derive(Clone, serde::Serialize)]
struct Sale {
    id: i64,
    amount: i64,
}

async fn export(cx: Cx<MemoryTx>, folder: &Path, day: &str) -> Result<()> {
    let sales = (1..=3).map(|id| Sale { id, amount: 100 * id }).collect();
    let file = OutFile::new(folder.join(format!("sales-{day}.csv"))).header("id,amount\n");
    let sales = cx.step("export").read(list("sales", sales)).chunks(10_000);
    sales.map(async |sale| csv_line(&sale)).write_to(file).await?;
    Ok(())
}

async fn run() -> Result<(), Error> {
    let (store, day) = (Memory::new(), "2026-12-27");
    let folder = std::env::temp_dir();
    let job = Job::new("export", day);
    println!("{}", job.run(&store, async |cx| export(cx, &folder, day).await).await?);
#   let text = std::fs::read_to_string(folder.join("sales-2026-12-27.csv")).unwrap();
#   assert_eq!(text, "id,amount\n1,100\n2,200\n3,300\n");
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error:?}");
            error.exit_code().into()
        }
    }
}
```

Three things are important here:

- The next start goes on with the file that is half written. So the disk has to be there for longer than the process. In a container this
  needs a volume.
- Put the key of the run into the name of the file, and also the number of the part if the step has parts. If two of them write the same
  file, only the last one is left.
- Each chunk waits until the disk has it, so take larger chunks than for a database. 10,000 is a good number.

If the file has to go somewhere, send it in a step of its own behind this one, as with `upload` above. [`OutFile`](crate::OutFile) can do
more: a last line with the number of rows, a JSON array, and packed files.

# Test it

The test from the [first chapter](crate::guide::first_job#a-test-that-kills-it) finds most mistakes of this kind: a mail that is sent in the
function of a `write`, or a `run` that does not look at `again`. Let a [`Fake`] stand for the service. Its function `send` takes the items
one by one, and the process can die between any two of them.
