"""What tools/nightly.py notices, with tables that are only here, and a server that only says what it has heard."""

import pathlib
import socket
import struct
import tempfile
import threading
import unittest
import unittest.mock

import nightly
from nightly import Data, MariaDB, MongoDB, MySQL, Night, PostgreSQL, Relay, Wrong

FILES = {
    "2026-10-01": [(7, 10), (3, 20), (9, 1)],
    "2026-10-02": [(3, 5), (7, 1)],
    "2026-10-03": [(8, 2), (3, 4), (1, 1), (7, 7)],
}


class Tables:
    """The tables after a night. The first day is done and gone, the second one is there, and the last one has two rows."""

    def __init__(self):
        self.there = [("2026-10-02", 3, 5), ("2026-10-02", 7, 1), ("2026-10-03", 8, 2), ("2026-10-03", 3, 4)]
        self.all_sums = [(3, 1, 5), (7, 1, 1)]
        self.all_days = [("2026-10-01", 3, 31, "t"), ("2026-10-02", 2, 6, "f")]
        # The run of the second day has also read the rows of the day that went away.
        self.runs = [
            (1, "2026-10-01", "completed", 6, 6, 0, 0, 0),
            (2, "2026-10-02", "completed", 7, 7, 0, 0, 0),
            (3, "2026-10-03", "open", "", "", "", "", ""),
        ]
        self.parts = [(1, "load", 3), (2, "load", 2), (2, "sum", 2), (3, "load", 2)]

    def downloads(self):
        return self.texts(self.there)

    def sums(self):
        return self.texts(self.all_sums)

    def days(self):
        return self.texts(self.all_days)

    def table(self, name, *columns):
        names, rows = {
            "batchwright_run": (["_id", "key", "state", "read", "written", "rejected", "in_doubt", "left_out"], self.runs),
            "batchwright_part": (["run", "step", "read"], self.parts),
        }[name]
        return self.texts([row[names.index(column)] for column in columns] for row in rows)

    @staticmethod
    def texts(rows):
        return [[str(value) for value in row] for row in rows]


class Comparing(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        for day, rows in FILES.items():
            lines = ["version_id,downloads", *(f"{version},{downloads}" for version, downloads in rows)]
            pathlib.Path(folder.name, f"{day}.csv").write_text("\n".join(lines) + "\n", encoding="utf-8")
        self.tables = Tables()
        self.night = Night(self.tables, Data(pathlib.Path(folder.name), None), None, "this", "published")

    def compare(self):
        return self.night.compare("2026-10-02", ["2026-10-01"])

    def test_tables_that_are_the_same_as_the_files(self):
        self.assertEqual(self.compare(), 2)
        # In whatever order the database has them.
        for rows in [self.tables.there, self.tables.all_sums, self.tables.runs, self.tables.parts]:
            rows.reverse()
        self.assertEqual(self.compare(), 2)

    def test_a_run_that_was_left_while_it_adds_up_is_no_mistake(self):
        self.tables.there += [("2026-10-03", 1, 1), ("2026-10-03", 7, 7)]
        self.tables.parts = [*self.tables.parts[:3], (3, "load", 4), (3, "sum", 1)]
        self.tables.all_sums += [(1, 1, 1)]
        self.assertEqual(self.compare(), 2)

    def test_everything_else_is_noticed(self):
        first, second = ("2026-10-02", 3, 5), ("2026-10-03", 8, 2)
        gone, run = (1, "2026-10-01", "completed", 6, 6, 0, 0, 0), (2, "2026-10-02", "completed", 7, 7, 0, 0, 0)
        # In one of the tables these rows take the place of a row.
        for table, row, rows, words in [
            ("there", first, [], "the rows of 2026-10-02: 2 expected, 1 there, 1 missing such as [(3, 5)]"),
            ("there", first, [first, first], "the rows of 2026-10-02: 2 expected, 3 there, 0 missing such as [], 0 too"),
            ("there", first, [("2026-10-02", 3, 6)], "1 missing such as [(3, 5)], 1 too many such as [(3, 6)]"),
            ("there", first, [first, ("2026-10-01", 3, 20)], "2026-10-01 is gone, and 1 of its rows are there"),
            ("there", first, [first, ("2026-09-09", 1, 1)], "1 rows are there of 2026-09-09, which nobody has loaded"),
            # The third row of the file came before the first one, or the engine has counted one that is not there.
            ("there", second, [("2026-10-03", 1, 1)], "the first rows of 2026-10-03: 2 expected, 2 there, 1 missing"),
            ("parts", (3, "load", 2), [(3, "load", 3)], "the first rows of 2026-10-03: 3 expected, 2 there"),
            ("all_sums", (3, 1, 5), [(3, 2, 25)], "the sums: 2 expected, 2 there, 1 missing such as [(3, 1, 5)]"),
            ("all_sums", (3, 1, 5), [], "the sums: 2 expected, 1 there"),
            ("all_days", ("2026-10-02", 2, 6, "f"), [("2026-10-02", 2, 7, "f")], "the total of 2026-10-02: 1 expected"),
            ("runs", run, [(*run[:5], 1, 0, 0)], "the run of 2026-10-02 is completed with ['7', '7', '1', '0', '0']"),
            ("runs", run, [(*run[:4], 6, 0, 0, 0)], "the run of 2026-10-02 is completed with ['7', '6', '0', '0', '0']"),
            ("runs", run, [(*run[:3], 8, 8, 0, 0, 0)], "and 7 rows were to be read"),
            ("runs", gone, [(1, "2026-10-01", "abandoned", 6, 6, 0, 0, 0)], "the run of 2026-10-01 is abandoned"),
        ]:
            with self.subTest(words):
                self.tables = self.night.database = Tables()
                all_rows = getattr(self.tables, table)
                at = all_rows.index(row)
                all_rows[at : at + 1] = rows
                with self.assertRaises(Wrong) as noticed:
                    self.compare()
                self.assertIn(words, str(noticed.exception))


class Published(unittest.TestCase):
    """The program with the published version has the databases that this one has."""

    def features(self, version, database):
        """What is turned on for it, or nothing if it is not built."""
        with tempfile.TemporaryDirectory() as folder:
            lock = f'[[package]]\nname = "batchwright"\nversion = "{version}"\n'
            pathlib.Path(folder, "Cargo.lock").write_text(lock, encoding="utf-8")
            with unittest.mock.patch.object(nightly, "build", lambda folder, name, *features: features):
                return nightly.build_published(pathlib.Path(folder), database)

    def test_mysql_is_there_from_1_0_0_on(self):
        for version in ["0.1.0", "0.10.2", "1.0.0", "1.10.0", "2.0.0"]:
            for database in [PostgreSQL, MongoDB]:
                self.assertEqual(self.features(version, database), (), version)
            for database in [MySQL, MariaDB]:
                there = None if version.startswith("0.") else ("mysql", "batchwright/mysql")
                self.assertEqual(self.features(version, database), there, version)


class Relaying(unittest.TestCase):
    def setUp(self):
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.addCleanup(self.listener.close)
        threading.Thread(target=self.answer, daemon=True).start()
        self.relay = Relay(self.listener.getsockname())
        self.addCleanup(self.relay.close)

    def answer(self):
        """Sends back whatever comes, on each connection."""

        def one(client):
            with client:
                while data := client.recv(100):
                    client.sendall(data)

        while True:
            try:
                client, _ = self.listener.accept()
            except OSError:
                return
            threading.Thread(target=one, args=(client,), daemon=True).start()

    def connect(self):
        client = socket.create_connection(("127.0.0.1", self.relay.port))
        self.addCleanup(client.close)
        client.settimeout(5)
        return client

    def test_connections_are_cut_and_new_ones_work(self):
        client = self.connect()
        client.sendall(b"one")
        self.assertEqual(client.recv(100), b"one")
        self.relay.cut()
        with self.assertRaises((ConnectionError, AssertionError)):
            self.assertNotEqual(client.recv(100), b"")
        other = self.connect()
        other.sendall(b"two")
        self.assertEqual(other.recv(100), b"two")

    def test_a_process_that_is_killed_while_it_connects_does_not_end_the_relay(self):
        at_once = struct.pack("ii", 1, 0)
        for _ in range(300):
            client = socket.create_connection(("127.0.0.1", self.relay.port))
            # So the other side hears of it at once, as when a process is killed with something left to read.
            client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, at_once)
            client.close()
        other = self.connect()
        other.sendall(b"three")
        self.assertEqual(other.recv(100), b"three")

    def test_nothing_gets_through_for_a_while(self):
        client = self.connect()
        self.relay.passable.clear()
        client.sendall(b"late")
        client.settimeout(0.2)
        with self.assertRaises(TimeoutError):
            client.recv(100)
        client.settimeout(5)
        self.relay.passable.set()
        self.assertEqual(client.recv(100), b"late")


if __name__ == "__main__":
    unittest.main()
