-- Brings the tables of batchwright from version 1 to version 2. `Pg::prepare` runs this file. If your
-- database is changed by migrations only, use it as one.

-- A database that publishes the changes of all tables refuses to delete from one without a key.
alter table batchwright_version add primary key (version);
alter table batchwright_reject add id bigint generated always as identity primary key;

-- Until when a start counts as alive, and whether somebody has asked it to stop.
alter table batchwright_start
    add until timestamptz not null default clock_timestamp(),
    add stop boolean not null default false;
-- Why a step has failed without which the job has gone on, and which step it is only an older name of.
alter table batchwright_step add failure text, add renamed_to text;
-- An item can be set aside because it cannot be sent.
alter table batchwright_reject
    drop constraint batchwright_reject_kind_check,
    add check (kind in ('read', 'work', 'write', 'send', 'doubt'));

update batchwright_version set version = 2;
