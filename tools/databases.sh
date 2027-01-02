#!/bin/sh
# Starts databases for the tests, each on its usual port. Usage, with the versions if they are not to be the usual ones:
#
#   databases.sh [PostgreSQL] [MongoDB]       17 and 6.0
#   databases.sh postgres [version]           only this one
#   databases.sh mongodb [version]
#   databases.sh mysql [MySQL] [MariaDB]      8.4 on port 3306, and 11.8 on 3307. Nobody needs a password there.
#
# Not even a lost second would hurt here, so PostgreSQL, MySQL and MariaDB do not wait for the disk when something is committed. With
# WAIT_FOR_DISK=1 they do, as they always do unless told otherwise.
#
# In a workflow the steps after this one get the addresses, in the variables that the tests read.
set -eu

# A variable and its value for the steps that come after this one.
say() {
    [ -z "${GITHUB_ENV:-}" ] || echo "$1=$2" >>"$GITHUB_ENV"
}

postgres() {
    options="-c max_connections=300"
    [ -n "${WAIT_FOR_DISK:-}" ] || options="$options -c fsync=off"
    # shellcheck disable=SC2086
    docker run -d --name batchwright-test-pg -e POSTGRES_PASSWORD=batch -p 127.0.0.1:5432:5432 "postgres:${1:-17}-alpine" $options
    say BATCHWRIGHT_PG postgres://postgres:batch@127.0.0.1:5432/postgres
}

mongodb() {
    # Only a replica set has transactions.
    docker run -d --name batchwright-test-mongodb -p 127.0.0.1:27017:27017 "mongo:${1:-6.0}" --replSet rs --bind_ip_all
    say BATCHWRIGHT_MONGODB 'mongodb://127.0.0.1:27017/?directConnection=true&replicaSet=rs'
}

mysql() {
    # No test has to send much to find out what is too much for one message.
    options="--max-connections=300 --max-allowed-packet=16M"
    [ -n "${WAIT_FOR_DISK:-}" ] || options="$options --innodb-flush-log-at-trx-commit=0 --innodb-doublewrite=OFF --skip-log-bin"
    # shellcheck disable=SC2086
    docker run -d --name batchwright-test-mysql -e MYSQL_ALLOW_EMPTY_PASSWORD=yes -p 127.0.0.1:3306:3306 "mysql:${1:-8.4}" $options
    # shellcheck disable=SC2086
    docker run -d --name batchwright-test-mariadb -e MARIADB_ALLOW_EMPTY_ROOT_PASSWORD=yes -p 127.0.0.1:3307:3306 \
        "mariadb:${2:-11.8}" $options
    say BATCHWRIGHT_MYSQL mysql://root@127.0.0.1:3306/mysql
    say BATCHWRIGHT_MARIADB mysql://root@127.0.0.1:3307/mysql
}

# While a server makes its files, it only listens to those in its container who use no address.
postgres_is_there() {
    until docker exec batchwright-test-pg pg_isready -h 127.0.0.1 -U postgres; do sleep 1; done
}

mongodb_is_there() {
    set_up='rs.initiate({ _id: "rs", members: [{ _id: 0, host: "127.0.0.1:27017" }] }).ok'
    until docker exec batchwright-test-mongodb mongosh --quiet --eval "$set_up"; do sleep 1; done
    until docker exec batchwright-test-mongodb mongosh --quiet --eval 'quit(db.hello().isWritablePrimary ? 0 : 1)'; do sleep 1; done
}

mysql_is_there() {
    until docker exec batchwright-test-mysql mysql -h 127.0.0.1 -u root -e 'select 1'; do sleep 1; done
    until docker exec batchwright-test-mariadb mariadb -h 127.0.0.1 -u root -e 'select 1'; do sleep 1; done
}

case "${1:-}" in
    postgres | mongodb | mysql)
        which="$1"
        shift
        "$which" "$@"
        "${which}_is_there"
        ;;
    *)
        postgres "${1:-}"
        mongodb "${2:-}"
        postgres_is_there
        mongodb_is_there
        ;;
esac
