-- The tables of batchwright for MySQL and MariaDB, version 2 with 1 addition. `Mysql::prepare` runs this file. If your database is
-- changed by migrations only, use it as one. The columns are explained in docs/tables.md.
--
-- Every statement is committed by itself, and each can be run again. The version comes last, and nobody works with tables without it.
-- So if this is cut off in the middle, run all of it once more.
--
-- Names are compared byte by byte, also a space at the end. In MariaDB `utf8mb4_0900_bin` is another name for `utf8mb4_nopad_bin`.

create table if not exists batchwright_run (
    run bigint not null auto_increment primary key,
    job varchar(200) not null,
    `key` varchar(200) not null,
    round int not null default 1,
    state varchar(20) not null default 'open',
    params longtext,
    value longtext,
    created_at datetime(6) not null,
    ended_at datetime(6),
    rejected bigint,
    in_doubt bigint,
    left_out int,
    unblocked_at datetime(6),
    `read` bigint,
    written bigint,
    unique key names (job, `key`, round),
    constraint batchwright_run_state check (state in ('open', 'completed', 'abandoned'))
) engine = innodb row_format = dynamic default character set utf8mb4 collate utf8mb4_0900_bin;

create table if not exists batchwright_start (
    start bigint not null primary key,
    run bigint not null,
    host text not null,
    began_at datetime(6) not null,
    seen_at datetime(6) not null,
    ended_at datetime(6),
    ending varchar(20),
    failure text,
    until datetime(6) not null,
    stop boolean not null default false,
    key of_run (run),
    constraint batchwright_start_ending check (ending in ('completed', 'stopped', 'failed', 'refused'))
) engine = innodb row_format = dynamic default character set utf8mb4 collate utf8mb4_0900_bin;

create table if not exists batchwright_step (
    run bigint not null,
    step varchar(750) not null,
    parts int not null,
    start bigint not null,
    created_at datetime(6) not null,
    failure text,
    renamed_to varchar(750),
    primary key (run, step)
) engine = innodb row_format = dynamic default character set utf8mb4 collate utf8mb4_0900_bin;

-- What comes as JSON is stored as text. The type `json` would change a number with many digits.
create table if not exists batchwright_part (
    run bigint not null,
    step varchar(750) not null,
    part int not null,
    input longtext not null,
    owner bigint not null default 0,
    seq bigint not null default 0,
    source longtext,
    position longtext,
    sending longtext,
    `read` bigint not null default 0,
    written bigint not null default 0,
    rejected bigint not null default 0,
    in_doubt bigint not null default 0,
    output longtext,
    done boolean not null default false,
    saved_at datetime(6),
    settings longtext,
    primary key (run, step, part)
) engine = innodb row_format = dynamic default character set utf8mb4 collate utf8mb4_0900_bin;

-- No two parts have the same owner. There is no index for some of the rows only, but one takes many rows without a value: `holder` is the
-- owner, and has none if nobody has the part. The index `free` has the parts that nobody had yet in their order.
create table if not exists batchwright_lease (
    run bigint not null,
    step varchar(750) not null,
    part int not null,
    owner bigint not null default 0,
    start bigint not null default 0,
    until datetime(6) not null default '1970-01-01 00:00:00',
    taken int not null default 0,
    vanished int not null default 0,
    seq bigint not null default 0,
    holder bigint generated always as (nullif(owner, 0)) virtual,
    primary key (run, step, part),
    unique key held (holder),
    key free (run, step, owner, vanished, part)
) engine = innodb row_format = dynamic default character set utf8mb4 collate utf8mb4_0900_bin;

create table if not exists batchwright_reject (
    run bigint not null,
    step varchar(750) not null,
    part int not null,
    position longtext not null,
    kind varchar(20) not null,
    reason text not null,
    created_at datetime(6) not null,
    id bigint not null auto_increment primary key,
    item text,
    key of_run (run),
    constraint batchwright_reject_kind check (kind in ('read', 'work', 'write', 'send', 'doubt'))
) engine = innodb row_format = dynamic default character set utf8mb4 collate utf8mb4_0900_bin;

-- Each heartbeat changes these rows.
create table if not exists batchwright_work (
    start bigint not null,
    step varchar(750) not null,
    run bigint not null,
    began_at datetime(6) not null,
    seen_at datetime(6) not null,
    ended_at datetime(6),
    ending varchar(20),
    failure text,
    parts int not null,
    `read` bigint not null,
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
    primary key (start, step),
    key of_run (run)
) engine = innodb row_format = dynamic default character set utf8mb4 collate utf8mb4_0900_bin;

-- A row for each transaction in which a function of a job works. It is made as the first thing in there and taken away as the last one,
-- so it is only ever seen if the function has committed the transaction itself.
create table if not exists batchwright_mark (
    tx bigint not null primary key,
    run bigint not null,
    key of_run (run)
) engine = innodb row_format = dynamic default character set utf8mb4 collate utf8mb4_0900_bin;

create table if not exists batchwright_version (
    version int not null primary key,
    additions int not null default 0
) engine = innodb row_format = dynamic default character set utf8mb4 collate utf8mb4_0900_bin;

insert ignore into batchwright_version (version, additions) values (2, 1);
