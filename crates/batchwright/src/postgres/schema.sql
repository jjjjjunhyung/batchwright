-- The tables of batchwright, version 2. `Pg::prepare` runs this file. If your database is
-- changed by migrations only, use it as one. The columns are explained in docs/tables.md.

create table batchwright_version (version int primary key);

create table batchwright_run (
    run bigint generated always as identity primary key,
    job text not null,
    key text not null,
    round int not null default 1,
    state text not null default 'open' check (state in ('open', 'completed', 'abandoned')),
    params json,
    value json,
    created_at timestamptz not null default clock_timestamp(),
    ended_at timestamptz,
    unique (job, key, round)
);

create table batchwright_start (
    start bigint primary key,
    run bigint not null references batchwright_run on delete cascade,
    host text not null,
    began_at timestamptz not null default clock_timestamp(),
    seen_at timestamptz not null default clock_timestamp(),
    ended_at timestamptz,
    ending text check (ending in ('completed', 'stopped', 'failed')),
    failure text,
    until timestamptz not null default clock_timestamp(),
    stop boolean not null default false
);
create index on batchwright_start (run);

create table batchwright_step (
    run bigint not null references batchwright_run on delete cascade,
    step text collate "C" not null,
    parts int not null,
    start bigint not null,
    created_at timestamptz not null default clock_timestamp(),
    failure text,
    renamed_to text,
    primary key (run, step)
);

-- One row changes with every chunk, so its page has room for the next version.
create table batchwright_part (
    run bigint not null,
    step text collate "C" not null,
    part int not null,
    input json not null,
    owner bigint not null default 0,
    seq bigint not null default 0,
    source json,
    position json,
    sending json,
    read bigint not null default 0,
    written bigint not null default 0,
    rejected bigint not null default 0,
    in_doubt bigint not null default 0,
    output json,
    done boolean not null default false,
    saved_at timestamptz,
    primary key (run, step, part),
    foreign key (run, step) references batchwright_step on delete cascade
) with (fillfactor = 50);

create table batchwright_lease (
    run bigint not null,
    step text collate "C" not null,
    part int not null,
    owner bigint not null default 0,
    start bigint not null default 0,
    until timestamptz not null default '-infinity',
    taken int not null default 0,
    vanished int not null default 0,
    seq bigint not null default 0,
    primary key (run, step, part),
    foreign key (run, step, part) references batchwright_part on delete cascade
) with (fillfactor = 50);
create unique index on batchwright_lease (owner) where owner <> 0;
create index on batchwright_lease (run, step) where owner <> 0 or vanished > 0;

create table batchwright_reject (
    run bigint not null references batchwright_run on delete cascade,
    step text collate "C" not null,
    part int not null,
    position json not null,
    kind text not null check (kind in ('read', 'work', 'write', 'send', 'doubt')),
    reason text not null,
    created_at timestamptz not null default clock_timestamp(),
    id bigint generated always as identity primary key
);
create index on batchwright_reject (run, step, part);

insert into batchwright_version values (2);
