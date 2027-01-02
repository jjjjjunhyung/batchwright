# In production

For whoever looks after the jobs of others, or after the database that they work in. How a program is written for that
is in [the chapter about running a job](https://docs.rs/batchwright/latest/batchwright/guide/running/): its exit codes,
its signals, a program that makes up for the nights that were missed, and what to do on the morning after a failure.
This page is about everything around the program.

It was tried with PostgreSQL 18.7, MySQL 8.4.13, MariaDB 11.8.10 and MongoDB 6.0. Where something was tried with one of
them only, with another version, or not at all, it says so.

## Before the first night

1. Somebody who owns the tables makes them, and [the job has a user of its own](#the-tables-and-their-rights).
2. The address of the database says how to use [TLS](#tls).
3. You have counted [the connections](#connections). If there is [a pooler or a proxy](#poolers-and-proxies), you know
   its mode.
4. The program has [enough time to stop](#in-kubernetes) before somebody kills it.
5. Something looks from outside whether the job was completed, and [calls somebody](#alarms) if not.
6. Old runs are [deleted](#old-runs), and [the backup](#backups) shows all tables at one moment.

## The tables and their rights

The jobs keep their history in tables whose names begin with `batchwright_`, beside the tables that they write to.
`prepare` makes them, and adds what a newer version of the crate needs. Whoever calls it has to own them. A job does not
have to. So let two users share this:

- One owns the tables, and calls `prepare` once for each new version of the program, before that is rolled out. This is
  a command, `import-orders batch prepare` or `batchwright prepare`. Or a tool for migrations runs the statements. They
  are [in the crate](tables.md).
- The other one is for the jobs, and may not change a table. [tables.md](tables.md#what-a-role-needs) has the statements
  that make it, for PostgreSQL and [for MySQL and MariaDB](tables.md#in-mysql-and-mariadb), and those for an alarm that
  only reads. It also says what each single call needs.

In MongoDB one user with the role `readWrite` of the database is enough for both.

In MySQL, MariaDB and MongoDB all processes that work on the same runs need the same user. If one of them dies, the next
one ends what it has left open in the database, and these servers let only the same user do that.

Three things about PostgreSQL:

- Since version 15 only the owner of a database may make tables in the schema `public`. Anybody else gets `permission
  denied for schema public` from `prepare`. So let the database belong to the role that calls it, or give it [a schema
  of its own](#several-services-in-one-database).
- A new version can need a new table, and the role of the job needs rights for that one as well. It gets them by itself
  if the owner has said this once:

  ```sql
  alter default privileges in schema public grant select, insert, update, delete on tables to shop_batch;
  ```

  Without the rights for `batchwright_work`, which is new in 1.0, a job works all the same. The log has the warning `the
  history cannot be written` then.
- If the role has a limit for its statements (`statement_timeout`), this also cuts off the statements of the job. Its
  step ends with `canceling statement due to statement timeout`, and with the exit code 1. So lift it for this role:
  `alter role shop_batch set statement_timeout = 0`. A step that hangs is ended by its `stall_limit`.

## Poolers and proxies

The engine opens connections of its own, and keeps a transaction open while a function of the job writes. All of a
transaction has to go to the server over the same connection:

| Between the job and the database | |
|---|---|
| something that only hands on bytes, such as HAProxy with `mode tcp` | works, if [its limit for silence](#limits-for-silence) is long enough |
| PgBouncer, `pool_mode = session` | works |
| PgBouncer, `pool_mode = transaction` | works, if it knows prepared statements (`max_prepared_statements`). Since 1.24 it does unless told otherwise, and since 1.21 if it is told so |
| PgBouncer, `pool_mode = statement` | does not work. The job ends after two minutes: `transaction blocks not allowed in statement pooling mode` |
| ProxySQL 3.0.2 | does not work. It closes connections in the middle, and the end of a start cannot be noted |
| MongoDB behind a load balancer (`loadBalanced=true`) | is refused |

### PgBouncer

With version 1.25.1 and the mode `transaction` all tests of the crate for PostgreSQL were run through it. Only those
failed that look at the connection itself, or set something for a whole session. In 69 runs of jobs whose processes were
killed, frozen and cut off, no row was missing or there twice. Three things are to know:

- sqlx says `extra_float_digits` when it connects, and PgBouncer refuses what it does not know: `unsupported startup
  parameter: extra_float_digits`. Let it pass over that, in both modes. From PostgreSQL 12 on this changes nothing:

  ```ini
  ignore_startup_parameters = extra_float_digits
  ```

- What somebody sets for a whole session gets lost, or comes to somebody else. That is so for the `after_connect` of a
  pool, and for a `set` without `local`. `options` in the address are refused, in both modes. Set such things for the
  role, with `alter role .. set ..`. For tables in another schema there is
  [`Pg::schema`](#several-services-in-one-database).
- Its pool needs as many connections as all processes of the job can have together (`default_pool_size`, 20 unless set).
  If there are fewer, the heartbeat waits behind the functions of the job. The log says `the leases cannot be renewed`,
  and other processes take the parts away.

### Limits for silence

While a statement takes long, nothing goes over its connection. A proxy or a load balancer that closes a connection
after some silence cuts such a statement off each time it is tried, and after two minutes the job ends with the code 75.
So this limit has to be longer than the slowest statement of your jobs. With HAProxy 3.2 these are `timeout client` and
`timeout server`: with 6 seconds a step with a statement of 9 seconds never came to its end, and with an hour it did.

## TLS

The address says whether the connection is encrypted, and whether the program looks who is at the other end:

| | In the address |
|---|---|
| PostgreSQL | `?sslmode=verify-full`, and `&sslrootcert=/etc/ca.pem` if the certificate is from an authority of your own |
| MySQL, MariaDB | `?ssl-mode=VERIFY_IDENTITY`, and `&ssl-ca=/etc/ca.pem` |
| MongoDB | `?tls=true`, and `&tlsCAFile=/etc/ca.pem` |

If the address of PostgreSQL, MySQL or MariaDB says nothing, sqlx takes TLS if the server offers it. If not, it goes on
without it and does not say so. `sslmode=require` and `ssl-mode=REQUIRED` want TLS, but take any certificate.

For all of this the program has to turn on TLS in sqlx. Otherwise it says `SQLx was built without TLS support enabled`.
With the feature `tls-rustls` it knows the authorities that a browser knows, and with `tls-rustls-ring-native-roots`
those of the computer. The driver of MongoDB has TLS already. So has the program `batchwright`. It refuses the address
of another computer that says nothing about TLS.

## Connections

A process has up to 24 connections to PostgreSQL, MySQL or MariaDB, and about as many to MongoDB. It only opens those
that it needs. Three pods with the same job can have 72. PostgreSQL allows 100 in all, and MySQL and MariaDB allow 151,
unless `max_connections` says something else. With `max_transactions(4)` and a pool of 5 a process has 13. [The chapter
about the settings](https://docs.rs/batchwright/latest/batchwright/guide/settings/#how-many-connections) says where they
come from, and how many a job needs.

## In Kubernetes

The guide has [a CronJob](https://docs.rs/batchwright/latest/batchwright/guide/running/#a-cronjob) to copy. [The example
`cronjob`](../examples/cronjob) is a whole one: the program, its image, the user with few rights, and [a
script](../examples/cronjob/k8s/try.sh) that starts a Kubernetes 1.37 in a container, takes the machine and the database
away in the middle, and looks at what becomes of the job. These belong together:

| | |
|---|---|
| `stop_within` of the job | some seconds less than `terminationGracePeriodSeconds`, which is 30 unless set. Otherwise the pod is killed in the middle, and the next one waits for the lease |
| `podFailurePolicy` | `FailJob` for the code 78, because the next pod would end like this as well |
| `backoffLimit` | each pod is a start. So `max_starts` has to be larger than one night can have |
| `concurrencyPolicy: Forbid` | no second pod while one is at work. Two would do no harm, and share the work |
| a volume | if a step writes a file (`write_to`). The next pod goes on with the file that is half written. With `parallelism` all pods need the same volume |
| a job that calls `prepare` | before the new version is rolled out, with the user that owns the tables |

## Alarms

A job that nobody has started says nothing. So one alarm has to look from outside:

```sh
batchwright check --late import-orders=26h --idle 1h --unclean --since 1d
```

It ends with 0 if all is well, and with anything else if somebody should look. [The
guide](https://docs.rs/batchwright/latest/batchwright/guide/running/#alarms) says what each option finds. It needs a
user that [may only read](tables.md#what-a-role-needs).

If you have metrics, [the example for Prometheus](../examples/prometheus) has the same as [rules for
alarms](../examples/prometheus/alerts.yml): a job whose last completed run is too old, and one that has left something
out. If you have the log in one place, look for the warnings `the start has failed` and `a part has failed`.

## Old runs

Nobody deletes a run unless you do. In PostgreSQL 18 one with two steps and a single start took 5 kB, and each part of a
step 0.6 kB. So this is no hurry, unless a job has thousands of parts:

```sh
batchwright delete 90d          # says what it would delete
batchwright delete 90d --yes
```

This takes the ended runs of all jobs in these tables. A run that is deleted is forgotten, and a start with its key does
all of its work again. So keep the runs for longer than somebody may ask for the same day. Runs that are open stay.
`check --idle 30d` finds those that nobody goes on with.

## Backups

The rows that a job writes and its position are always saved together. So a backup is good for the jobs if it shows all
tables as they were at one and the same moment. These do, also while jobs are at work:

| | |
|---|---|
| PostgreSQL | `pg_dump` |
| MySQL | `mysqldump --single-transaction` |
| MariaDB | `mariadb-dump --single-transaction` |
| MongoDB | `mongodump --oplog`, and `mongorestore --oplogReplay` to bring it back |

Each of them was tried in the middle of a job. In the restored database the same job was started with the same key. It
went on where the backup was, and every row was there once.

**MongoDB needs the `--oplog`.** Without it each collection is from another moment. In two of two tries the backup had
1,000 orders less than the job had noted as written. Nobody would ever write these.

What is not in the database does not come back with it:

- Mails and calls that went out after the backup go out again, because the job knows nothing of them any more.
- A step that writes a file goes on with the one that is half written. If that is gone, the step ends with an error of
  the kind `Changed`.

So look at `batchwright runs --open` before you start jobs in a restored database, and `abandon` what must not go on.
The same goes for a copy of the database for tests: the open runs in it are real ones, with real customers.

`pg_dump` keeps the tables for as long as it takes, and `prepare` cannot change them meanwhile. It tries for two
minutes, and then ends with `canceling statement due to lock timeout`. Nothing was changed then, and you can call it
again.

## A failover

If another server takes over, a job goes on by itself. It tries for two minutes, or for as long as its `patience` says.
After that it ends with the code 75, and the next start goes on. For this the address has to lead to the new server.

The new server can lack the last commits of the old one. The job notices that, and does this work again. Tried with
PostgreSQL 18.7: the server was killed while its standby was 342 chunks behind. Once the standby had its place, the same
process went on there, and at the end each of the 1.5 million rows was there once.

But nobody can take back what went out in that time. The database does not know of it any more, so it goes out again. If
this must not happen, let the database wait for the standby at each commit, in PostgreSQL with
`synchronous_standby_names`. In the same trial nothing was lost then. In MongoDB each save waits for the majority of the
servers by itself. But a failover of MongoDB, MySQL or MariaDB was not tried.

Do not let a job read from a standby that is behind. A row that is not there yet is passed over, and nobody notices.

## Several services in one database

Jobs with different names do not get in each other's way, and neither do runs with different keys. Two services that
both have a job `nightly` for the same day share its run, and only one of them does the work. So put the name of the
service into the name of the job, such as `billing/nightly`.

Whoever may write to the tables can stop, abandon and delete the runs of all jobs in there. `delete` goes by the time
alone. If that is not wanted, give each service tables of its own:

| | |
|---|---|
| PostgreSQL | `Pg::schema("billing")` in the program, and `batchwright --schema billing` |
| MySQL, MariaDB, MongoDB | a database for each service |

`prepare` makes the schema as well, if its role may do that. A job can still write into tables of other schemas, and
into other databases of the same server if that is MySQL, MariaDB or MongoDB.

## A new version

Programs with different versions of the crate can work with the same tables, also on the same run, from 0.1.0 on. So
nobody has to wait until no job is at work:

1. Call `prepare` with the new version. The programs with the old one go on meanwhile.
2. Replace the programs, one after the other.

If you forget the first step, a job with the new version ends with the code 78 before it does anything, and says to call
`prepare`. [tables.md](tables.md#older-and-newer-versions-of-the-crate) has more about it, also for a way back. If a
tool for migrations changes your database, give the statements a `lock_timeout` of less than a second, and let the tool
try again. Otherwise everybody who uses these tables waits behind them.

What you can change in the job itself while a run is open is [in the
guide](https://docs.rs/batchwright/latest/batchwright/guide/running/#changing-a-job-while-a-run-is-open).

## Clocks

Only the clock of the database counts. The one of the computer on which the job runs does not matter. This was tried
with a PostgreSQL 17.12 whose clock could be set, while two processes worked on the same run:

- It was three days ahead of the job. Nothing happened.
- It jumped ahead by an hour. All leases were over at once, so the second process took the part. The first one noticed
  that when it wanted to save. Every row was there once.
- It went back by an hour, and then the process was killed. To the database that one was alive for another hour, and so
  long the next start would have waited.

So keep the clocks of your database servers in step with NTP, also that of the one that takes over in a failover.
