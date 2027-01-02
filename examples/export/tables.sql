create table orders (
    id bigint primary key,
    day date not null,
    customer text not null,
    amount bigint not null
);
create index on orders (day, id);
