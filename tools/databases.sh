#!/bin/sh
# Starts a PostgreSQL and a MongoDB for the tests, on their usual ports. Usage: databases.sh [PostgreSQL] [MongoDB], with
# the versions.
set -eu
postgres="postgres:${1:-17}-alpine"
mongodb="mongo:${2:-6.0}"

docker run -d --name batchwright-test-pg -e POSTGRES_PASSWORD=batch -p 127.0.0.1:5432:5432 \
    "$postgres" -c fsync=off -c max_connections=300
# Only a replica set has transactions.
docker run -d --name batchwright-test-mongodb -p 127.0.0.1:27017:27017 "$mongodb" --replSet rs --bind_ip_all

set_up='rs.initiate({ _id: "rs", members: [{ _id: 0, host: "127.0.0.1:27017" }] }).ok'
until docker exec batchwright-test-mongodb mongosh --quiet --eval "$set_up"; do sleep 1; done
until docker exec batchwright-test-mongodb mongosh --quiet --eval 'quit(db.hello().isWritablePrimary ? 0 : 1)'; do sleep 1; done
until docker exec batchwright-test-pg pg_isready -h 127.0.0.1 -U postgres; do sleep 1; done
