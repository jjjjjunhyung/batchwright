create table inbox (
    n bigint generated always as identity primary key,
    -- What the sender calls the message. Nobody can tell whether one without an id comes again.
    id text unique,
    body bytea not null,
    received_at timestamptz not null default now(),
    -- The run that works on it. Empty until one takes it.
    run bigint
);
create index on inbox (run, n);
create index on inbox (received_at);

create table account (
    name text primary key,
    balance bigint not null
);
