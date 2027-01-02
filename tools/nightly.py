#!/usr/bin/env python3
"""Lets a job load real data while its processes are killed, and compares what it leaves behind with the data.

The data is public: https://static.crates.io/archive/version-downloads/index.html has a file for each day, with the
downloads of every version of every crate. That is more than 400,000 rows a day. The job is in crates/batchwright-nightly:
it loads a day, adds its rows to the sums over some days, and takes the oldest day out again.

Usage:
    python3 tools/nightly.py postgres://postgres:secret@127.0.0.1:5432/postgres [--container NAME] [..]
    python3 tools/nightly.py mysql://root@127.0.0.1:3306/mysql [--container NAME] [..]
    python3 tools/nightly.py mariadb://root@127.0.0.1:3307/mysql [--container NAME] [..]
    python3 tools/nightly.py 'mongodb://127.0.0.1:27017/?directConnection=true&replicaSet=rs' [--container NAME] [..]

The address is that of a server on which this can make the database `nightly`. This is what happens in a night:

1. The run that the last night has left in the middle goes on, with the program of today.
2. The last version of the crate that is published begins with another day. Its processes are killed in the middle, and the
   program of today goes on with the run. MySQL and MariaDB came with 1.0.0. So there the program of today does all of
   it until that one is published.
3. The program of today begins with one more day, and is killed in the middle. This one is for the next night.

Until a run is completed its processes are killed, stand still, are told to stop, lose their connections, or hear nothing
for a while. After each run all tables are compared with the files, row for row. This goes past the crate and past the
drivers: the tables come from the client programs of the databases, and the files are read here.

The database has to live until the next night. At home it just stays there. In GitHub's workflow (nightly.yml) every night
begins with an empty server, so `--state FOLDER` brings back what is in the folder, and leaves the database there if
all went well.

If anything is not as it should be, this ends with 1, and the logs of all processes stay in the folder for it.
"""

import argparse
import csv
import json
import os
import pathlib
import random
import re
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import tomllib
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parent.parent
ARCHIVE = "https://static.crates.io/archive/version-downloads/"
DATABASE = "nightly"
# How many days stay in the tables beside the one that is loaded.
KEEP = 2
# How long a run may take, in seconds. It is much longer than any of them needs.
LIMIT = 30 * 60
# What is done to the processes, and how often of a hundred times.
HARMS = {"killed": 50, "told to stop": 10, "frozen": 15, "cut off": 20, "held up": 5}


class Wrong(Exception):
    """Something is not as it should be."""


class Relay:
    """Stands between a process and the database, and can end its connections or let nothing through for a while."""

    def __init__(self, server):
        self.server = server
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.port = self.listener.getsockname()[1]
        self.passable = threading.Event()
        self.passable.set()
        self.open = []
        threading.Thread(target=self.listen, daemon=True).start()

    def listen(self):
        while True:
            try:
                client, _ = self.listener.accept()
            except OSError:
                return
            try:
                server = socket.create_connection(self.server)
            except OSError:
                client.close()
                continue
            try:
                for one in [client, server]:
                    one.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                # The process was killed before this has looked at its connection.
                self.end(client, server)
                continue
            self.open.append((client, server))
            # Each of these closes both of them at its end, so nothing else can be done with them from here on.
            for one, other in [(client, server), (server, client)]:
                threading.Thread(target=self.carry, args=(one, other), daemon=True).start()

    def carry(self, one, other):
        try:
            while data := one.recv(1 << 16):
                self.passable.wait()
                other.sendall(data)
        except OSError:
            pass
        self.end(one, other)

    def end(self, *sockets):
        for one in sockets:
            try:
                # Whoever waits for something from it hears of this, and not of `close` alone.
                one.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            one.close()

    def cut(self):
        """Ends all connections that are open now."""
        while self.open:
            self.end(*self.open.pop())

    def close(self):
        self.listener.close()
        self.passable.set()
        self.cut()


class Process:
    """One process that works on a day, over a relay of its own."""

    def __init__(self, night, program, day, number):
        self.night = night
        self.relay = Relay(night.database.server)
        self.name = f"{day}-{number:03}{'-published' if program == night.published else ''}"
        # Every start can have chunks of another size, as after a new release.
        chunk = random.choice([100, 250, 500, 1000, 2500])
        address = night.database.address("127.0.0.1", self.relay.port)
        command = [program, "load", address, day, night.data.path(day), str(chunk), str(KEEP)]
        self.log = night.folder / f"{self.name}.log"
        with open(self.log, "w", encoding="utf-8") as log:
            self.child = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=log, text=True)
        # How many rows of the file it has written. Not all of them have to be saved.
        self.rows = 0
        self.said = None
        self.is_killed = self.is_told_to_stop = False
        self.listener = threading.Thread(target=self.listen, daemon=True)
        self.listener.start()

    def listen(self):
        for line in self.child.stdout:
            if line.startswith("{"):
                self.said = json.loads(line)
            elif line.startswith("load "):
                self.rows += int(line.split()[1])

    def hurt(self, how):
        if how == "killed":
            self.is_killed = True
            self.child.kill()
        elif how == "told to stop":
            self.is_told_to_stop = True
            self.child.terminate()
        elif how == "frozen":
            self.child.send_signal(signal.SIGSTOP)
            threading.Timer(random.uniform(0.3, 4), lambda: self.child.send_signal(signal.SIGCONT)).start()
        elif how == "cut off":
            self.relay.cut()
        else:
            self.relay.passable.clear()
            threading.Timer(random.uniform(0.3, 6), self.relay.passable.set).start()

    def end(self):
        """What the process has said about its end, which has come. Empty if it was killed."""
        self.listener.join()
        self.relay.close()
        if not self.said and not self.is_killed and not self.is_told_to_stop:
            raise Wrong(f"{self.name} ended with {self.child.returncode} and without a word, see {self.log}")
        return self.said or {}


class PostgreSQL:
    scheme = "postgres"
    port = 5432
    # The first published version that has it, and what has to be turned on in there.
    since = (0, 0, 1)
    features = ()

    def __init__(self, address, container):
        self.parts = urllib.parse.urlsplit(address)
        self.server = (self.parts.hostname, self.parts.port or self.port)
        self.container = container

    def address(self, host=None, port=None):
        """That of the database, over the relay that is there if one is named."""
        login, at, place = self.parts.netloc.rpartition("@")
        place = f"{host}:{port}" if host else place
        return self.parts._replace(netloc=login + at + place, path=f"/{DATABASE}").geturl()

    def call(self, program, *args, database=DATABASE, **how):
        """Runs a client program of the database, in the container if there is one."""
        if self.container:
            user = ["-U", self.parts.username or "postgres"]
            command = ["docker", "exec", "-i", self.container, program, *user, "-d", database, *args]
        else:
            command = [program, "-d", self.parts._replace(path=f"/{database}").geturl(), *args]
        return subprocess.run(command, check=True, **how)

    def ask(self, sql, database=DATABASE):
        args = ["-X", "-q", "-v", "ON_ERROR_STOP=1", "-c", f"copy ({sql}) to stdout with (format csv)"]
        answer = self.call("psql", *args, database=database, stdout=subprocess.PIPE, text=True).stdout
        return list(csv.reader(answer.splitlines()))

    def table(self, name, *columns):
        return self.ask(f"select {', '.join('run' if column == '_id' else column for column in columns)} from {name}")

    def downloads(self):
        return self.ask("select day, version, downloads from downloads")

    def sums(self):
        return self.ask("select version, days, downloads from sums")

    def days(self):
        return self.ask("select day, versions, downloads, is_gone from days order by at")

    def make(self):
        """Makes the database, if it is not there. Returns whether it was."""
        if self.ask(f"select 1 from pg_database where datname = '{DATABASE}'", database="postgres"):
            return True
        self.call("psql", "-X", "-q", "-c", f"create database {DATABASE}", database="postgres")
        return False

    def save(self, file):
        self.call("pg_dump", "--format=custom", stdout=file)

    def restore(self, file):
        self.call("pg_restore", "--exit-on-error", "--single-transaction", stdin=file)


class MySQL:
    scheme = "mysql"
    port = 3306
    since = (1, 0, 0)
    features = ("mysql", "batchwright/mysql")
    # How its client programs are called, and what each of them is told.
    client, dump, options = "mysql", "mysqldump", ()

    def __init__(self, address, container):
        self.parts = urllib.parse.urlsplit(address)
        self.server = (self.parts.hostname, self.parts.port or self.port)
        self.container = container

    address = PostgreSQL.address

    def call(self, program, *args, **how):
        user = [f"--user={self.parts.username or 'root'}", *self.options]
        password = {"MYSQL_PWD": urllib.parse.unquote(self.parts.password or "")}
        if self.container:
            # Inside it the server has its usual port.
            names = [part for name in password for part in ("-e", name)]
            command = ["docker", "exec", "-i", *names, self.container, program, *user, *args]
        else:
            place = [f"--host={self.server[0]}", f"--port={self.server[1]}", "--protocol=tcp"]
            command = [program, *place, *user, *args]
        return subprocess.run(command, check=True, env={**os.environ, **password}, **how)

    def ask(self, sql, database=DATABASE):
        """The rows of an answer. None of these texts has a tab or the end of a line in it."""
        args = ["--batch", "--skip-column-names", "-e", sql, database]
        answer = self.call(self.client, *args, stdout=subprocess.PIPE, text=True).stdout
        return [["" if value == "NULL" else value for value in row.split("\t")] for row in answer.splitlines()]

    def table(self, name, *columns):
        columns = ["run" if column == "_id" else column for column in columns]
        return self.ask(f"select {', '.join(f'`{column}`' for column in columns)} from {name}")

    downloads, sums = PostgreSQL.downloads, PostgreSQL.sums

    def days(self):
        return self.ask("select day, versions, downloads, if(is_gone, 't', 'f') from days order by at")

    def make(self):
        """Makes the database, if it is not there. Returns whether it was."""
        there = self.ask(f"select 1 from information_schema.schemata where schema_name = '{DATABASE}'", "information_schema")
        if not there:
            self.call(self.client, "-e", f"create database {DATABASE}")
        return bool(there)

    def save(self, file):
        self.call(self.dump, "--single-transaction", "--no-tablespaces", DATABASE, stdout=file)

    def restore(self, file):
        self.call(self.client, DATABASE, stdin=file)


class MariaDB(MySQL):
    scheme = "mariadb"
    client, dump = "mariadb", "mariadb-dump"
    # Without a password each call would say that it does not look at the certificate.
    options = ("--skip-ssl-verify-server-cert",)


class MongoDB:
    scheme = "mongodb"
    port = 27017
    since = (0, 0, 1)
    features = ()

    def __init__(self, address, container):
        self.parts = urllib.parse.urlsplit(address)
        self.server = (self.parts.hostname, self.parts.port or self.port)
        self.container = container
        if "directConnection=true" not in self.parts.query:
            sys.exit("without `directConnection=true` the processes would find a way past the relay")

    address = PostgreSQL.address

    def call(self, program, *args, **how):
        if self.container:
            # Inside it the server has its usual port.
            return subprocess.run(["docker", "exec", "-i", self.container, program, *args], check=True, **how)
        place = self.parts._replace(path="/").geturl()
        return subprocess.run([program, f"--uri={place}", *args], check=True, **how)

    def table(self, name, *columns):
        fields = ["--type=csv", "--noHeaderLine", f"--fields={','.join(columns)}"]
        args = ["--quiet", f"--db={DATABASE}", f"--collection={name}", *fields]
        answer = self.call("mongoexport", *args, stdout=subprocess.PIPE, text=True).stdout
        return list(csv.reader(answer.splitlines()))

    def downloads(self):
        return self.table("downloads", "_id.day", "_id.version", "downloads")

    def sums(self):
        return self.table("sums", "_id", "days", "downloads")

    def days(self):
        rows = self.table("days", "_id", "versions", "downloads", "is_gone", "at")
        return [row[:4] for row in sorted(rows, key=lambda row: row[4])]

    def make(self):
        return bool(self.table("days", "_id"))

    def save(self, file):
        self.call("mongodump", "--quiet", f"--db={DATABASE}", "--gzip", "--archive", stdout=file)

    def restore(self, file):
        self.call("mongorestore", "--quiet", "--gzip", "--archive", "--stopOnError", stdin=file)


class Data:
    """The files of the days that are needed."""

    def __init__(self, folder, rows):
        self.folder = folder
        # How many rows of each file are used, if not all of them.
        self.rows = rows

    def path(self, day):
        return str(self.folder / f"{day}.csv")

    def fetch(self, name):
        request = urllib.request.Request(ARCHIVE + name, headers={"User-Agent": "nightly-load/1.0"})
        for pause in [10, 60, 300, None]:
            try:
                with urllib.request.urlopen(request, timeout=60) as answer:
                    return answer.read()
            except OSError as error:
                if pause is None or getattr(error, "code", 500) < 500:
                    raise
                print(f"{name} cannot be fetched: {error}", flush=True)
                time.sleep(pause)

    def files(self):
        """The size of the file of each day."""
        files = {file["name"].removesuffix(".csv"): file["size"] for file in json.loads(self.fetch("index.json"))}
        for day in files:
            if not re.fullmatch(r"\d{4}-\d\d-\d\d", day):
                raise Wrong(f"the list of files has {day!r}, which is no day")
        return files

    def newest_without(self, days):
        """The newest day that is not among these."""
        return max(self.files().keys() - days)

    def get(self, day):
        """Fetches the file of a day."""
        content = self.fetch(f"{day}.csv")
        if len(content) != (size := self.files()[day]):
            raise Wrong(f"{day} has {len(content)} bytes, and the list of files says {size}")
        if self.rows:
            content = b"\n".join(content.split(b"\n")[: self.rows + 1]) + b"\n"
        # Nobody finds a half of it, also if this is killed.
        new = self.folder / "new"
        new.write_bytes(content)
        new.rename(self.path(day))

    def read(self, day):
        """The rows of a day in the order of the file: a version, and how often it was downloaded."""
        if not pathlib.Path(self.path(day)).exists():
            self.get(day)
        with open(self.path(day), newline="", encoding="utf-8") as file:
            rows = csv.reader(file)
            if next(rows) != ["version_id", "downloads"]:
                raise Wrong(f"the file of {day} has other columns")
            return [(int(version), int(downloads)) for version, downloads in rows]


class Night:
    def __init__(self, database, data, folder, program, published):
        self.database = database
        self.data = data
        self.folder = folder
        self.program = program
        self.published = published
        self.started = 0
        self.harms = dict.fromkeys(HARMS, 0)
        self.unblocked = 0
        # A line for each run.
        self.table = []

    def say(self, command, *args, program=None):
        """Runs the program for something that is no work on a day."""
        call = [program or self.program, command, self.database.address(), *args]
        done = subprocess.run(call, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        said = json.loads(done.stdout.splitlines()[-1]) if done.stdout else {}
        if done.returncode:
            raise Wrong(f"`{command}` failed: {said.get('error', done.stderr)}")
        return said

    def last_days(self):
        """What the tables have noted about the days that were done, and the days of the runs that are open."""
        days = self.database.days()
        done = {day: (int(versions), int(count), is_gone.startswith("t")) for day, versions, count, is_gone in days}
        runs = self.database.table("batchwright_run", "key", "state")
        return done, [day for day, state in runs if state == "open"]

    def work_on(self, day, what, begins=None, leaves=False):
        """Lets processes work on a day until its run is completed, and hurts them meanwhile.

        With `begins` the first ones have this program, until about a third of the file is there. With `leaves` all of them
        are killed once about a half is there, and the run stays open.
        """
        rows, began = len(self.data.read(day)), time.monotonic()
        program, changes_at = begins or self.program, rows * random.uniform(0.2, 0.4)
        leaves_at = rows * random.uniform(0.3, 0.6)
        alive, written, started, harms = [], 0, self.started, sum(self.harms.values())
        next_harm, completed = time.monotonic() + 0.3, None
        try:
            while not completed:
                if time.monotonic() - began > LIMIT:
                    raise Wrong(f"{day} is not done after {LIMIT} s")
                for process in [process for process in alive if process.child.poll() is not None]:
                    alive.remove(process)
                    written += process.rows
                    completed = self.ended(process, day) or completed
                so_far = written + sum(process.rows for process in alive)
                is_changing = program != self.program and so_far > changes_at
                if is_changing or leaves and so_far > leaves_at:
                    self.kill(alive)
                    if not is_changing:
                        break
                    program = self.program
                if not alive and not completed:
                    for _ in range(random.choice([1, 1, 2, 3])):
                        self.started += 1
                        alive.append(Process(self, program, day, self.started))
                if alive and time.monotonic() > next_harm:
                    how = random.choices(list(HARMS), HARMS.values())[0]
                    self.harms[how] += 1
                    random.choice(alive).hurt(how)
                    # On a slow computer a process can need longer than this to begin. So the pauses get longer with every
                    # minute, and a run comes to its end everywhere.
                    minutes = (time.monotonic() - began) / 60
                    next_harm = time.monotonic() + random.uniform(0.05, 1.5) * (1 + minutes)
                time.sleep(0.02)
            # The others find out that it is done.
            for process in alive:
                process.child.send_signal(signal.SIGCONT)
                try:
                    process.child.wait(60)
                except subprocess.TimeoutExpired:
                    raise Wrong(f"{process.name} goes on, and {day} was done a minute ago, see {process.log}") from None
                said = self.ended(process, day)
                if completed and said and said["total"] != completed["total"]:
                    raise Wrong(f"{day} came to {completed['total']}, and for another process to {said['total']}")
        finally:
            self.kill(alive)
        took = time.monotonic() - began
        started, harms = self.started - started, sum(self.harms.values()) - harms
        self.table.append([what, day, f"{rows:,}", str(started), str(harms), f"{took:.0f} s"])
        print(f"{what}: {day}, {rows:,} rows, {started} processes, {harms} times hurt, {took:.0f} s", flush=True)
        if completed:
            self.start_again(day, completed)

    def kill(self, processes):
        while processes:
            process = processes.pop()
            process.is_killed = True
            process.child.kill()
            process.child.wait()
            process.end()

    def ended(self, process, day):
        """Returns what a process has said if it has completed the run. It may only fail for a reason."""
        said = process.end()
        if "total" in said:
            return said
        if said.get("failed") == "GivenUp":
            # So many were killed before they could save anything. Somebody has to say that it may go on.
            self.unblocked += 1
            self.say("unblock", day)
        elif said and not (said.get("failed") == "Stopped" and process.is_told_to_stop):
            raise Wrong(f"{process.name} failed: {said}, see {process.log}")
        return None

    def complete(self, day, what, **how):
        """Lets processes work on a day until it is done, and compares everything."""
        before = [other for other, (_, _, is_gone) in self.last_days()[0].items() if not is_gone]
        self.work_on(day, what, **how)
        self.compare(day, before)

    def start_again(self, day, completed):
        """A start of a run that is completed does nothing, whichever version it has, and returns the same."""
        for program in filter(None, [self.program, self.published]):
            said = self.say("load", day, self.data.path(day), "1000", str(KEEP), program=program)
            if said != {**completed, "already": True}:
                raise Wrong(f"one more start of {day} says {said}, and it was {completed}")

    def compare(self, last=None, before=()):
        """Compares all tables with the files. `last` is the day whose run was completed last, and `before` has the days
        that were there then."""
        done, still_open = self.last_days()
        there = {}
        for day, version, downloads in self.database.downloads():
            there.setdefault(day, []).append((int(version), int(downloads)))
        sums, is_summing = {}, False
        for day, (versions, downloads, is_gone) in done.items():
            if is_gone:
                if day in there:
                    raise Wrong(f"{day} is gone, and {len(there[day])} of its rows are there")
                continue
            file = self.data.read(day)
            self.same(f"the rows of {day}", file, there.pop(day, []))
            self.same(f"the total of {day}", [(len(file), sum(row[1] for row in file))], [(versions, downloads)])
            for version, count in file:
                days, all_of_them = sums.get(version, (0, 0))
                sums[version] = (days + 1, all_of_them + count)
        for day, rows in there.items():
            if day not in still_open:
                raise Wrong(f"{len(rows)} rows are there of {day}, which nobody has loaded")
            # A run that was left in the middle of its file has the first rows of that, as many as the engine has counted.
            file = self.data.read(day)
            self.same(f"the first rows of {day}", file[: self.counted(day)], rows)
            # With all of them it can have begun to add them to the sums.
            is_summing |= len(rows) == len(file)
        if not is_summing:
            found = [(int(version), int(days), int(count)) for version, days, count in self.database.sums()]
            self.same("the sums", [(version, *numbers) for version, numbers in sums.items()], found)
        self.look_at_runs(done, last, before)
        return len(done)

    def same(self, what, wanted, found):
        """Both have the same rows, in any order, and each of them once."""
        if sorted(wanted) == sorted(found):
            return
        missing, too_many = set(wanted) - set(found), set(found) - set(wanted)
        twice = len(found) - len(set(found))
        raise Wrong(
            f"{what}: {len(wanted)} expected, {len(found)} there, {len(missing)} missing such as {sorted(missing)[:3]}, "
            f"{len(too_many)} too many such as {sorted(too_many)[:3]}, {twice} twice"
        )

    def counted(self, day):
        """How many rows of its file the engine has read for a day."""
        runs = [run for run, key in self.database.table("batchwright_run", "_id", "key") if key == day]
        parts = self.database.table("batchwright_part", "run", "step", "read")
        return sum(int(read) for run, step, read in parts if run in runs and step == "load")

    def look_at_runs(self, done, last, before):
        """Nothing was left out of a run that is completed, and the engine has counted as many rows as there are."""
        columns = ["key", "state", "read", "written", "rejected", "in_doubt", "left_out"]
        for day, state, *numbers in self.database.table("batchwright_run", *columns):
            if state == "open":
                continue
            read, written, *none = (int(number or 0) for number in numbers)
            # The rows of its file were loaded, and then added to the sums. Those of the days that went away were read, too.
            wanted = 2 * done[day][0] + sum(done[other][0] for other in before if done[other][2])
            if state != "completed" or any(none) or read != written or day == last and read != wanted:
                raise Wrong(f"the run of {day} is {state} with {numbers}, and {wanted} rows were to be read")


def build(folder, name, *features):
    """Builds a program, and returns where it is."""
    command = ["cargo", "build", "--package", name, "--message-format=json-render-diagnostics"]
    command += [f"--features={','.join(features)}"] if features else []
    built = subprocess.run(command, cwd=folder, stdout=subprocess.PIPE, text=True, check=True).stdout
    messages = map(json.loads, built.splitlines())
    return next(message["executable"] for message in messages if message.get("executable"))


def build_published(folder, database):
    """The program with the last version of the crate that is published, or nothing if that does not have the database yet."""
    lock = tomllib.loads((folder / "Cargo.lock").read_text(encoding="utf-8"))
    version = next(package["version"] for package in lock["package"] if package["name"] == "batchwright")
    if tuple(map(int, version.split("."))) < database.since:
        return None
    return build(folder, "batchwright-nightly-last", *database.features)


def play(night):
    """One night. Returns how many days were compared at its end."""
    night.say("prepare")
    done, still_open = night.last_days()
    for day in still_open:
        night.complete(day, "left by the last night")
    done, _ = night.last_days()
    who = "the published version" if night.published else "this version"
    night.complete(night.data.newest_without(done), f"begun by {who}", begins=night.published)

    done, _ = night.last_days()
    for day, (_, _, is_gone) in done.items():
        if is_gone:
            pathlib.Path(night.data.path(day)).unlink(missing_ok=True)
    night.say("delete", "30")
    night.work_on(night.data.newest_without(done), "left for the next night", leaves=True)
    return night.compare()


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("address")
    parser.add_argument("--container", help="the one that has the client programs of the database, such as psql")
    parser.add_argument("--state", type=pathlib.Path, help="a folder with the database and the files of the last night")
    parser.add_argument("--nights", type=int, default=1, help="so many of them, one after the other")
    parser.add_argument("--rows", type=int, help="only so many of each file, to try it out")
    parser.add_argument("--seed", type=int, default=time.time_ns() % 1_000_000, help="for what happens to whom")
    options = parser.parse_args()

    kinds = [kind for kind in [PostgreSQL, MySQL, MariaDB, MongoDB] if options.address.startswith(kind.scheme)]
    if not kinds:
        sys.exit("the address has to begin with postgres://, mysql://, mariadb:// or mongodb://")
    database = kinds[0](options.address, options.container)
    folder = ROOT / "target" / "nightly" / database.scheme
    state = options.state or folder / "state"
    shutil.rmtree(folder / "logs", ignore_errors=True)
    for needed in [folder / "logs", state]:
        needed.mkdir(parents=True, exist_ok=True)
    random.seed(options.seed)
    print(f"seed {options.seed}", flush=True)

    here = ROOT / "crates" / "batchwright-nightly"
    programs = build(here, "batchwright-nightly"), build_published(here / "last", database)
    dump = state / "database"
    was_there = database.make()
    if options.state and dump.exists():
        if was_there:
            sys.exit(f"the database {DATABASE} is there already, so what is in {state} cannot be brought back")
        with open(dump, "rb") as file:
            database.restore(file)

    night = Night(database, Data(state, options.rows), folder / "logs", *programs)
    if not night.published:
        print("the published version does not have this database yet, so this one does all of it", flush=True)
    try:
        for _ in range(options.nights):
            days = play(night)
    except Wrong as wrong:
        print(f"WRONG: {wrong}", flush=True)
        # Somebody has to look at it, perhaps on another computer.
        with open(folder / "logs" / "database", "wb") as file:
            database.save(file)
        sys.exit(1)
    finally:
        print(f"\n| {' | '.join(['Run', 'Day', 'Rows', 'Processes', 'Harms', 'Time'])} |\n|{'---|' * 6}")
        for row in night.table:
            print(f"| {' | '.join(row)} |")
        harms = ", ".join(f"{times} {how}" for how, times in night.harms.items())
        print(f"\nOf {night.started} processes: {harms}. Parts freed {night.unblocked} times.", flush=True)
    print(f"All tables are the same as the files. {days} days so far.")
    if options.state:
        with open(dump, "wb") as file:
            database.save(file)


if __name__ == "__main__":
    main()
