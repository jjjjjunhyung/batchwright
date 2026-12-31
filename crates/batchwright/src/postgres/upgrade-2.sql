-- Brings the tables of batchwright from version 1 to version 2. `Pg::prepare` runs this file. If your
-- database is changed by migrations only, use it as one.

-- A database that publishes the changes of all tables refuses to delete from one without a key.
alter table batchwright_version add primary key (version);
alter table batchwright_reject add id bigint generated always as identity primary key;

update batchwright_version set version = 2;
