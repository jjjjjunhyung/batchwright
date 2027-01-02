-- `settle prepare` runs this as the owner of the tables, each time a new version is rolled out. So all of it can come more than once.
create table if not exists orders (
    day date not null,
    id bigint not null,
    customer text not null,
    amount bigint not null,
    primary key (day, id)
);

create table if not exists invoice (
    day date not null,
    customer text not null,
    amount bigint not null,
    -- What the service has answered.
    receipt text,
    primary key (day, customer)
);

-- All that the job itself may do. It has a login of its own, and cannot change or drop a table with that.
grant select, insert on orders to settle;
grant select, insert, update on invoice to settle;
grant select on batchwright_version to settle;
grant select, insert, update on batchwright_run, batchwright_start, batchwright_step, batchwright_part, batchwright_work to settle;
grant select, insert, update, delete on batchwright_lease to settle;
grant select, insert on batchwright_reject to settle;
