-- A run of batchwright 0.1.0 whose process was killed in the middle, with the tables of that version. `job.rs` is the job.
-- What it has written is in the table `rows`, which has to be there. `batchwright-upgrade record` has made this file.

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

insert into batchwright_run (run, job, key, round, state, params, value, created_at, ended_at) overriding system value values
    ('1', 'import', '2027-01-01', '1', 'open', E'{"year":2027,"shop":"the \\"new\\" one''s café"}', NULL, '2027-01-01 16:05:15.832574+00', NULL);
insert into batchwright_start (start, run, host, began_at, seen_at, ended_at, ending, failure, until, stop) overriding system value values
    ('7337917338343934954', '1', 'somewhere, process 28516', '2027-01-01 16:05:15.834871+00', '2027-01-01 16:05:15.999163+00', NULL, NULL, NULL, '2027-01-01 16:05:45.999164+00', 'false');
insert into batchwright_step (run, step, parts, start, created_at, failure, renamed_to) overriding system value values
    ('1', 'day', '1', '7337917338343934954', '2027-01-01 16:05:15.867868+00', NULL, NULL),
    ('1', 'files', '8', '7337917338343934954', '2027-01-01 16:05:15.959106+00', NULL, NULL),
    ('1', 'files[3] > last', '1', '7337917338343934954', '2027-01-01 16:05:16.000073+00', NULL, NULL),
    ('1', 'files[3] > rows', '1', '7337917338343934954', '2027-01-01 16:05:16.01226+00', NULL, NULL),
    ('1', 'load', '1', '7337917338343934954', '2027-01-01 16:05:15.876446+00', NULL, NULL),
    ('1', 'loaded', '1', '7337917338343934954', '2027-01-01 16:05:15.908774+00', NULL, NULL),
    ('1', 'offers', '1', '7337917338343934954', '2027-01-01 16:05:15.938924+00', 'step `offers`: cannot send the chunk from 5 to 8: nobody wants them', NULL),
    ('1', 'shapes', '1', '7337917338343934954', '2027-01-01 16:05:15.92028+00', NULL, NULL),
    ('1', 'windows', '1', '7337917338343934954', '2027-01-01 16:05:15.932842+00', NULL, NULL);
insert into batchwright_part (run, step, part, input, owner, seq, source, position, sending, read, written, rejected, in_doubt, output, done, saved_at) overriding system value values
    ('1', 'day', '0', 'null', '2085883449397587232', '1', NULL, NULL, NULL, '0', '0', '0', '0', '{"date":"2027-01-01","number":5}', 'true', '2027-01-01 16:05:15.871652+00'),
    ('1', 'files', '0', '{"Orders":1000}', '5956321970006155392', '1', '{"csv":{"bytes":151,"fingerprint":"d04514e18b1e5c95"}}', '{"line":7,"next":{"byte":92,"line":8,"record":5}}', NULL, '4', '3', '1', '0', NULL, 'false', '2027-01-01 16:05:15.989747+00'),
    ('1', 'files', '1', '{"OrdersByTime":2000}', '8231678804755372721', '1', '{"csv":{"bytes":151,"time":"1790000000.123456789"}}', '{"line":7,"next":{"byte":92,"line":8,"record":5}}', NULL, '4', '3', '1', '0', NULL, 'false', '2027-01-01 16:05:15.964314+00'),
    ('1', 'files', '2', '{"Row":{"id":2900}}', '1740933475148484057', '1', NULL, NULL, NULL, '0', '0', '0', '0', 'null', 'true', '2027-01-01 16:05:15.994025+00'),
    ('1', 'files', '3', '{"Rows":{"first":3001,"last":3007}}', '5553564239664152853', '0', NULL, NULL, NULL, '0', '0', '0', '0', NULL, 'false', NULL),
    ('1', 'files', '4', '"Mails"', '3975607775522014951', '3', '{"key":"day, id"}', '["2027-01-01",3]', '{"maybe":[["2027-01-01",4],["2027-01-01",5],["2027-01-01",6]]}', '3', '3', '0', '0', NULL, 'false', '2027-01-01 16:05:15.998868+00'),
    ('1', 'files', '5', '"Calls"', '8975427786814401806', '3', '{"key":"name"}', '"call 2"', '{"maybe":["call 3"],"settled":["call 4","call 5"]}', '4', '3', '1', '0', NULL, 'false', '2027-01-01 16:05:16.012492+00'),
    ('1', 'files', '6', '"Pushes"', '5372918286557222900', '3', '{"key":"_id"}', '{"$oid":"6a0fb3cf0000000000000003"}', '{"maybe":[{"$oid":"6a0fb3cf0000000000000004"},{"$oid":"6a0fb3cf0000000000000005"},{"$oid":"6a0fb3cf0000000000000006"}]}', '3', '3', '0', '0', NULL, 'false', '2027-01-01 16:05:16.003355+00'),
    ('1', 'files', '7', '{"Rows":{"first":4001,"last":4003}}', '0', '0', NULL, NULL, NULL, '0', '0', '0', '0', NULL, 'false', NULL),
    ('1', 'files[3] > last', '0', 'null', '8266659201889013183', '1', NULL, NULL, NULL, '0', '0', '0', '0', '3007', 'true', '2027-01-01 16:05:16.004058+00'),
    ('1', 'files[3] > rows', '0', 'null', '8461769086362755970', '1', '{"key":"id"}', '3003', NULL, '3', '3', '0', '0', NULL, 'false', '2027-01-01 16:05:16.017966+00'),
    ('1', 'load', '0', 'null', '8659131412310391531', '3', '{"csv":{"bytes":151,"fingerprint":"d04514e18b1e5c95"}}', '{"line":12,"next":{"byte":151,"line":13,"record":10}}', NULL, '9', '7', '2', '0', NULL, 'true', '2027-01-01 16:05:15.897691+00'),
    ('1', 'loaded', '0', 'null', '4644804197379114257', '1', NULL, NULL, NULL, '0', '0', '0', '0', '{"read":9,"written":7,"rejected":2,"in_doubt":0}', 'true', '2027-01-01 16:05:15.913504+00'),
    ('1', 'offers', '0', 'null', '0', '3', '{"key":"id"}', '4', NULL, '4', '4', '0', '4', NULL, 'true', '2027-01-01 16:05:15.944898+00'),
    ('1', 'shapes', '0', 'null', '5015538823637525065', '2', '{"csv":{"bytes":143,"fingerprint":"abd64dcdfcb76f84"}}', '{"line":12,"next":{"byte":142,"line":13,"record":7}}', NULL, '6', '0', '6', '0', NULL, 'true', '2027-01-01 16:05:15.926053+00'),
    ('1', 'windows', '0', 'null', '8994462043845662273', '1', '{"csv":{"bytes":35,"fingerprint":"fb105452af8373d7"}}', '{"line":5,"next":{"byte":36,"line":6,"record":3}}', NULL, '3', '0', '3', '0', NULL, 'true', '2027-01-01 16:05:15.934943+00');
insert into batchwright_lease (run, step, part, owner, start, until, taken, vanished, seq) overriding system value values
    ('1', 'files', '0', '5956321970006155392', '7337917338343934954', '2027-01-01 16:05:45.96045+00', '1', '0', '0'),
    ('1', 'files', '1', '8231678804755372721', '7337917338343934954', '2027-01-01 16:05:45.961988+00', '1', '0', '0'),
    ('1', 'files', '3', '5553564239664152853', '7337917338343934954', '2027-01-01 16:05:45.990836+00', '1', '0', '0'),
    ('1', 'files', '4', '3975607775522014951', '7337917338343934954', '2027-01-01 16:05:45.994078+00', '1', '0', '0'),
    ('1', 'files', '5', '8975427786814401806', '7337917338343934954', '2027-01-01 16:05:45.995993+00', '1', '0', '0'),
    ('1', 'files', '6', '5372918286557222900', '7337917338343934954', '2027-01-01 16:05:45.9992+00', '1', '0', '0'),
    ('1', 'files', '7', '0', '0', '-infinity', '0', '0', '0'),
    ('1', 'files[3] > rows', '0', '8461769086362755970', '7337917338343934954', '2027-01-01 16:05:46.014971+00', '1', '0', '0');
insert into batchwright_reject (run, step, part, position, kind, reason, created_at, id) overriding system value values
    ('1', 'files', '0', '{"line":7,"next":{"byte":92,"line":8,"record":5}}', 'read', 'CSV deserialize error: record 4 (line: 7, byte: 79): field 2: invalid digit found in string', '2027-01-01 16:05:15.989924+00', '17'),
    ('1', 'files', '1', '{"line":7,"next":{"byte":92,"line":8,"record":5}}', 'read', 'CSV deserialize error: record 4 (line: 7, byte: 79): field 2: invalid digit found in string', '2027-01-01 16:05:15.964334+00', '16'),
    ('1', 'files', '5', '"call 2"', 'send', 'nothing was sent: there is no such number', '2027-01-01 16:05:15.999754+00', '18'),
    ('1', 'load', '0', '{"line":7,"next":{"byte":92,"line":8,"record":5}}', 'read', 'CSV deserialize error: record 4 (line: 7, byte: 79): field 2: invalid digit found in string', '2027-01-01 16:05:15.885273+00', '1'),
    ('1', 'load', '0', '{"line":8,"next":{"byte":98,"line":9,"record":6}}', 'work', 'order 5 costs less than nothing', '2027-01-01 16:05:15.892077+00', '2'),
    ('1', 'offers', '0', '5', 'doubt', 'it may have been sent, and the job goes on without the step', '2027-01-01 16:05:15.953024+00', '12'),
    ('1', 'offers', '0', '6', 'doubt', 'it may have been sent, and the job goes on without the step', '2027-01-01 16:05:15.953046+00', '13'),
    ('1', 'offers', '0', '7', 'doubt', 'it may have been sent, and the job goes on without the step', '2027-01-01 16:05:15.953048+00', '14'),
    ('1', 'offers', '0', '8', 'doubt', 'it may have been sent, and the job goes on without the step', '2027-01-01 16:05:15.953049+00', '15'),
    ('1', 'shapes', '0', '{"line":10,"next":{"byte":134,"line":11,"record":5}}', 'read', 'CSV deserialize error: record 4 (line: 10, byte: 122): field 0: invalid digit found in string', '2027-01-01 16:05:15.924294+00', '6'),
    ('1', 'shapes', '0', '{"line":11,"next":{"byte":136,"line":12,"record":6}}', 'read', 'the row has 1 fields, and the first one 2', '2027-01-01 16:05:15.926076+00', '7'),
    ('1', 'shapes', '0', '{"line":12,"next":{"byte":142,"line":13,"record":7}}', 'work', 'nobody wants it', '2027-01-01 16:05:15.926094+00', '8'),
    ('1', 'shapes', '0', '{"line":4,"next":{"byte":46,"line":5,"record":2}}', 'work', 'nobody wants it', '2027-01-01 16:05:15.924231+00', '3'),
    ('1', 'shapes', '0', '{"line":6,"next":{"byte":61,"line":8,"record":3}}', 'work', 'nobody wants it', '2027-01-01 16:05:15.924289+00', '4'),
    ('1', 'shapes', '0', '{"line":9,"next":{"byte":122,"line":10,"record":4}}', 'work', 'nobody wants it', '2027-01-01 16:05:15.924292+00', '5'),
    ('1', 'windows', '0', '{"line":1,"next":{"byte":9,"line":1,"record":1}}', 'work', 'nobody wants it', '2027-01-01 16:05:15.934957+00', '9'),
    ('1', 'windows', '0', '{"line":3,"next":{"byte":27,"line":4,"record":2}}', 'work', 'nobody wants it', '2027-01-01 16:05:15.934975+00', '10'),
    ('1', 'windows', '0', '{"line":5,"next":{"byte":36,"line":6,"record":3}}', 'work', 'nobody wants it', '2027-01-01 16:05:15.934977+00', '11');
insert into rows (id) overriding system value values
    ('1'),
    ('1001'),
    ('1002'),
    ('1003'),
    ('2'),
    ('2001'),
    ('2002'),
    ('2003'),
    ('2900'),
    ('3'),
    ('3001'),
    ('3002'),
    ('3003'),
    ('6'),
    ('7'),
    ('8'),
    ('9');
select setval(pg_get_serial_sequence('batchwright_run', 'run'), max(run)) from batchwright_run;
select setval(pg_get_serial_sequence('batchwright_reject', 'id'), max(id)) from batchwright_reject;
