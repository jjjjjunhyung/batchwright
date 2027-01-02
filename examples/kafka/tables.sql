-- The id of the topic and not its name, because one that is made anew begins with the same offsets again.
create table message (
    topic_id text, partition int, at bigint,
    key bytea, body bytea,
    primary key (topic_id, partition, at)
);

-- Up to which offset the messages belong to a run.
create table handed_out (
    topic_id text, partition int,
    up_to bigint not null,
    primary key (topic_id, partition)
);
