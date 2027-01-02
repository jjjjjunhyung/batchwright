#!/bin/sh
# Starts the databases for the tests. Usage, with the versions if they are not to be the usual ones:
#
#   databases.sh [PostgreSQL] [MongoDB]       on their usual ports
#   databases.sh mysql [MySQL] [MariaDB]      on the ports 3306 and 3307. Nobody needs a password there.
set -eu

if [ "${1:-}" = mysql ]; then
    # Not even a lost second would hurt here. And no test has to send much to find out what is too much for one message.
    quick="--innodb-flush-log-at-trx-commit=0 --innodb-doublewrite=OFF --skip-log-bin --max-connections=300 --max-allowed-packet=16M"
    # shellcheck disable=SC2086
    docker run -d --name batchwright-test-mysql -e MYSQL_ALLOW_EMPTY_PASSWORD=yes -p 127.0.0.1:3306:3306 "mysql:${2:-8.4}" $quick
    # shellcheck disable=SC2086
    docker run -d --name batchwright-test-mariadb -e MARIADB_ALLOW_EMPTY_ROOT_PASSWORD=yes -p 127.0.0.1:3307:3306 \
        "mariadb:${3:-11.8}" $quick
    # While it makes its files, the server only listens to those in its container who use no address.
    until docker exec batchwright-test-mysql mysql -h 127.0.0.1 -u root -e 'select 1'; do sleep 1; done
    until docker exec batchwright-test-mariadb mariadb -h 127.0.0.1 -u root -e 'select 1'; do sleep 1; done
    exit
fi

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
