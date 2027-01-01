-- Adds to the tables of batchwright, version 2, what version 1.0 of the crate needs. `Pg::prepare` runs this file. If your
-- database is changed by migrations only, use it as one. Programs with version 0.1 go on with the tables after that.
--
-- It waits for the transactions that use the tables, and everybody else waits for it. So give it a `lock_timeout` of less than a second,
-- and run it again if that was not enough.

alter table batchwright_version add additions int not null default 0;

-- What was left out in a run that is completed, and when somebody has called `unblock` last.
alter table batchwright_run
    add rejected bigint,
    add in_doubt bigint,
    add left_out int,
    add unblocked_at timestamptz,
    add read bigint,
    add written bigint;

-- How a part reads its source, and the item that was set aside.
alter table batchwright_part add settings json;
alter table batchwright_reject add item text;

-- A start that was refused has not failed.
alter table batchwright_start
    drop constraint batchwright_start_ending_check,
    add constraint batchwright_start_ending_check check (ending in ('completed', 'stopped', 'failed', 'refused'));

-- What each start has done for each step. Each heartbeat changes these rows.
create table batchwright_work (
    start bigint not null references batchwright_start on delete cascade,
    step text collate "C" not null,
    run bigint not null,
    began_at timestamptz not null,
    seen_at timestamptz not null,
    ended_at timestamptz,
    ending text,
    failure text,
    parts int not null,
    read bigint not null,
    written bigint not null,
    rejected bigint not null,
    in_doubt bigint not null,
    chunks bigint not null,
    tries bigint not null,
    read_ms bigint not null,
    work_ms bigint not null,
    write_ms bigint not null,
    save_ms bigint not null,
    wait_ms bigint not null,
    primary key (start, step)
) with (fillfactor = 50);
create index on batchwright_work (run);

update batchwright_version set additions = 1;
