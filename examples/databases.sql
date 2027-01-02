-- Each example has a database of its own. PostgreSQL runs this once, when its container begins without data.
create database avro;
\connect avro
\i /examples/avro/tables.sql
create database export;
\connect export
\i /examples/export/tables.sql
create database kafka;
\connect kafka
\i /examples/kafka/tables.sql
create database opentelemetry;
\connect opentelemetry
\i /examples/opentelemetry/tables.sql
create database prometheus;
\connect prometheus
\i /examples/prometheus/tables.sql
create database queue;
\connect queue
\i /examples/queue/tables.sql
create database xml;
\connect xml
\i /examples/xml/tables.sql
-- `settle prepare` makes the tables of this one.
create database settle;
create role settle login password 'settle';
