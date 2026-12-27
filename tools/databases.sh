#!/bin/sh
# Starts a PostgreSQL and a MongoDB for the tests, on their usual ports.
set -eu

docker run -d --name batchwright-test-pg -e POSTGRES_PASSWORD=batch -p 127.0.0.1:5432:5432 \
    postgres:17-alpine -c fsync=off -c max_connections=300
# Only a replica set has transactions.
docker run -d --name batchwright-test-mongodb -p 127.0.0.1:27017:27017 mongo:6.0 --replSet rs --bind_ip_all

set_up='rs.initiate({ _id: "rs", members: [{ _id: 0, host: "127.0.0.1:27017" }] }).ok'
until docker exec batchwright-test-mongodb mongosh --quiet --eval "$set_up"; do sleep 1; done
until docker exec batchwright-test-mongodb mongosh --quiet --eval 'quit(db.hello().isWritablePrimary ? 0 : 1)'; do sleep 1; done
until docker exec batchwright-test-pg pg_isready -h 127.0.0.1 -U postgres; do sleep 1; done
