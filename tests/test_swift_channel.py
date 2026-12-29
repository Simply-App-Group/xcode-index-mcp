"""Tests of the channel between server.py and the Swift service, against an in-process fake service.

Run: python -m unittest discover -s tests -v
"""
import asyncio
import json
import os
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

from mcp.server.mcpserver.exceptions import ToolError

from xcode_index_mcp import server


class FakeService:
    """Speaks the Swift service's protocol on the socket that `service` chose for its Swift process.

    `spawn` stands in for starting the real binary: it starts a real (idle) child process and,
    like a new Swift process, listens on the socket and begins without a loaded index. `script` holds one behaviour per
    coming query; without one, a query is answered correctly. Like the real service, a query
    without a loaded index gets an empty result, not an error.
    """

    def __init__(self, service):
        self.service = service
        self.listens = True
        self.paths = []
        self.listeners = []
        self.script = []
        self.load_script = []
        self.requests = []
        self.processes = []
        self.connections = []
        self.loaded = None
        self.opened = None  # the index store this process holds; like the real one, it opens only one
        self.found = {}  # project name -> store that a search by name finds now, if not the usual one
        self.deleted = set()
        self.in_flight = 0
        self.overlaps = 0

    async def close(self):
        for listener in self.listeners:
            (await listener).close()
        for writer in self.connections:
            writer.transport.abort()
        for process in self.processes:
            if process.poll() is None:
                process.kill()
            process.wait()
            process.stdin.close()

    def spawn(self):
        self.loaded = self.opened = None
        directory = self.service._directory
        self.paths.append((directory.socket_path, directory.database_path))
        if self.listens:
            listener = socket.socket(socket.AF_UNIX)
            listener.bind(directory.socket_path)  # fails, as in the real service, if the file still exists
            self.listeners.append(asyncio.ensure_future(asyncio.start_unix_server(self.client, sock=listener)))
        process = subprocess.Popen(["/bin/sleep", "600"], stdin=subprocess.PIPE, pass_fds=(directory.link,),
                                   preexec_fn=os.setpgrp)
        self.processes.append(process)
        return process

    def crash(self):
        """The service process dies, and with it its connection."""
        self.processes[-1].kill()
        self.processes[-1].wait()
        self.connections[-1].transport.abort()

    @staticmethod
    def answer(request, hits=None):
        pattern = request["params"].get("pattern")
        value = {"pattern": pattern, "occurrences": [f"hit for {pattern}"] if hits is None else hits}
        return json.dumps({"id": request["id"], "result": {"type": "patternSearch", "value": value}}).encode() + b"\n"

    async def client(self, reader, writer):
        self.connections.append(writer)
        try:
            while line := await reader.readline():
                request = json.loads(line)
                self.requests.append(request)
                self.in_flight += 1
                self.overlaps += self.in_flight > 1
                try:
                    if request["method"] == "is_available":
                        behaviour = self.load_script.pop(0) if self.load_script else self.load
                    else:
                        behaviour = self.script.pop(0) if self.script else self.correct
                    await behaviour(request, writer)
                    await writer.drain()
                finally:
                    self.in_flight -= 1
        except (ConnectionError, asyncio.CancelledError):
            pass
        finally:
            writer.close()

    async def load(self, request, writer):
        name = request["params"]["projectName"]
        store = request["params"].get("storePath")
        error = None
        if store in self.deleted:
            error = f"Index store no longer exists: {store}"
        elif name.startswith("Unknown"):
            error = f"Store path not found for project: {name}"
        store = store or self.found.get(name, f"/DerivedData/{name}")
        if error:
            status = {"available": False, "error": error}
        elif self.opened not in (None, store):
            status = {"available": False, "needsNewProcess": True}
        else:
            self.opened, self.loaded = store, name
            status = {"available": True, "storePath": store}
        answer = {"id": request["id"], "result": {"type": "status", "value": status}}
        writer.write(json.dumps(answer | ({"error": error} if error else {})).encode() + b"\n")

    async def correct(self, request, writer):
        await asyncio.sleep(0)
        writer.write(self.answer(request, None if self.loaded else []))

    async def silent(self, request, writer):
        await asyncio.sleep(3600)

    def late(self, seconds):
        async def behaviour(request, writer):
            await asyncio.sleep(seconds)
            writer.write(self.answer(request))
        return behaviour

    def sized(self, size):
        """An answer line of exactly `size` bytes, without the newline."""
        async def behaviour(request, writer):
            padding = size - (len(self.answer(request, [""])) - 1)
            writer.write(self.answer(request, ["x" * padding]))
        return behaviour

    async def wrong_id(self, request, writer):
        writer.write(self.answer({"id": "0", "params": {"pattern": "somebody else's"}}))

    def rejected(self, error, request_id=None):
        """How the service answers a line it cannot take, with the request's own id by default."""
        async def behaviour(request, writer):
            answer = {"id": request["id"] if request_id is None else request_id, "error": error,
                      "result": {"type": "status", "value": {"available": False, "error": error}}}
            writer.write(json.dumps(answer).encode() + b"\n")
        return behaviour

    async def answered_twice(self, request, writer):
        writer.write(self.answer(request) * 2)

    async def garbage(self, request, writer):
        writer.write(b"\xff\xfe not json\n")

    async def not_an_object(self, request, writer):
        writer.write(b"[1]\n")

    async def no_result(self, request, writer):
        writer.write(json.dumps({"id": request["id"]}).encode() + b"\n")

    async def cut_off(self, request, writer):
        writer.write(self.answer(request)[:20])
        await writer.drain()
        writer.close()

    async def reported_error(self, request, writer):
        writer.write(json.dumps({"id": request["id"], "error": "File does not exist at path: /x",
                                 "result": {"type": "symbols", "value": {}}}).encode() + b"\n")

    async def die(self, request, writer):
        self.crash()


async def until(condition, seconds=3):
    """Whether `condition` becomes true within the time."""
    end = time.monotonic() + seconds
    while not condition() and time.monotonic() < end:
        await asyncio.sleep(0.01)
    return condition()


class ChannelTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.service, self.fake = self.new_server()
        self.patch(server, "swift_service", self.service)
        self.patch(server, "QUERY_TIMEOUT_SECONDS", 0.3)
        self.patch(server, "LOAD_TIMEOUT_SECONDS", 0.3)
        self.patch(server, "START_TIMEOUT_SECONDS", 0.5)

    def new_server(self):
        """A fresh object instead of the module's singleton: no atexit hook, fake process."""
        with mock.patch.multiple(server.SwiftService, _instance=None, _initialized=False), \
                mock.patch.object(server.atexit, "register"):
            service = server.SwiftService()
        fake = FakeService(service)
        service._spawn_process = fake.spawn
        self.addAsyncCleanup(self.end_server, service, fake)
        return service, fake

    async def end_server(self, service, fake):
        """What the end of the server process does: its processes and its open files go away."""
        service._discard_session()
        await fake.close()
        if service._directory is not None:
            directory, service._directory = service._directory, None
            directory.release()
            directory.cleaner.wait(timeout=5)

    def patch(self, target, name, value):
        patcher = mock.patch.object(target, name, value)
        patcher.start()
        self.addCleanup(patcher.stop)

    async def search(self, pattern):
        """The hits for `pattern`; fails if the answer belongs to another question."""
        value = (await server.search_pattern(pattern))["value"]
        self.assertEqual(value["pattern"], pattern)
        return value["occurrences"]

    async def assertCorrect(self, pattern):
        self.assertEqual(await self.search(pattern), [f"hit for {pattern}"])

    async def assertFails(self, behaviour, text):
        """One query gets `behaviour` and must end in an error; the ones after it must be correct."""
        self.fake.script = [behaviour]
        with self.assertRaisesRegex(ToolError, text):
            await self.search("failing")
        for i in range(3):
            await self.assertCorrect(f"after{i}")

    # I1: one exchange at a time

    async def test_i1_concurrent_calls_each_get_their_own_answer(self):
        await server.load_index("App")
        for i in range(200):
            await asyncio.gather(self.assertCorrect(f"a{i}"), self.assertCorrect(f"b{i}"))
        self.assertEqual(self.fake.overlaps, 0)
        self.assertEqual(len(self.fake.connections), 1)

    async def test_i1_concurrent_first_calls_share_one_process(self):
        await asyncio.gather(server.load_index("App"), self.assertCorrect("a"), self.assertCorrect("b"))
        self.assertEqual(len(self.fake.processes), 1)
        self.assertEqual(self.fake.overlaps, 0)

    async def test_i1_failure_of_one_call_does_not_reach_the_waiting_ones(self):
        await server.load_index("App")
        self.fake.script = [self.fake.silent]
        results = await asyncio.gather(self.search("failing"), self.assertCorrect("b"),
                                       self.assertCorrect("c"), return_exceptions=True)
        self.assertIsInstance(results[0], ToolError)
        self.assertEqual(results[1:], [None, None])

    # I2: only the answer to the caller's own request

    async def test_i2_answer_with_another_id_is_an_error(self):
        await server.load_index("App")
        await self.assertFails(self.fake.wrong_id, "does not belong")

    async def test_i2_surplus_answer_never_reaches_the_next_caller(self):
        await server.load_index("App")
        self.fake.script = [self.fake.answered_twice]
        await self.assertCorrect("first")
        with self.assertRaisesRegex(ToolError, "does not belong"):
            await self.search("second")
        await self.assertCorrect("third")

    async def test_i2_ids_are_unique(self):
        for i in range(20):
            await server.load_index("App")
            await self.assertCorrect(f"p{i}")
        self.fake.crash()
        await self.assertCorrect("after restart")
        ids = [r["id"] for r in self.fake.requests]
        self.assertEqual(len(set(ids)), len(ids))

    # I3: a failed exchange discards the connection

    async def test_i3_correct_answers_after_every_kind_of_failure(self):
        self.patch(server, "RESPONSE_LIMIT_BYTES", 100_000)
        await server.load_index("App")
        for name, behaviour, text in [
            ("over the limit", self.fake.sized(300_000), "limit of 100000 bytes"),
            ("late answer", self.fake.late(0.4), "within 0.3 seconds"),
            ("wrong id", self.fake.wrong_id, "does not belong"),
            ("garbage", self.fake.garbage, "Failed to decode"),
            ("not an object", self.fake.not_an_object, "does not belong"),
            ("no result", self.fake.no_result, "result"),
            ("cut off", self.fake.cut_off, "closed the connection"),
            ("process dies", self.fake.die, "Swift service error"),
        ]:
            with self.subTest(name):
                connections, process = len(self.fake.connections), self.fake.processes[-1]
                await self.assertFails(behaviour, text)
                self.assertEqual(len(self.fake.connections), connections + 1)
                self.assertIsNotNone(process.poll(), "the process of the failed exchange still runs")

    async def test_i3_cancelled_exchange_does_not_corrupt_the_next(self):
        await server.load_index("App")
        self.fake.script = [self.fake.late(0.1)]
        call = asyncio.create_task(self.search("cancelled"))
        while self.fake.script:
            await asyncio.sleep(0.001)
        call.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await call
        for i in range(3):
            await self.assertCorrect(f"after{i}")
            await asyncio.sleep(0.05)
        self.assertEqual(len(self.fake.connections), 2)

    async def test_i3_cancelling_a_waiting_call_leaves_the_running_one_alone(self):
        await server.load_index("App")
        self.fake.script = [self.fake.late(0.1)]
        running = asyncio.create_task(self.assertCorrect("running"))
        while self.fake.script:
            await asyncio.sleep(0.001)
        waiting = asyncio.create_task(self.search("waiting"))
        await asyncio.sleep(0.01)
        waiting.cancel()
        await running
        self.assertTrue(waiting.cancelled())
        await self.assertCorrect("next")
        self.assertEqual(len(self.fake.connections), 1)
        self.assertNotIn("waiting", [r["params"].get("pattern") for r in self.fake.requests])

    async def test_i3_error_reported_by_the_service_keeps_the_connection(self):
        await server.load_index("App")
        self.fake.script = [self.fake.reported_error]
        with self.assertRaisesRegex(ToolError, "^Swift service error: File does not exist at path: /x$"):
            await server.symbol_occurrences("/x", 1)
        await self.assertCorrect("next")
        self.assertEqual(len(self.fake.connections), 1)

    # I4: answers up to the limit

    async def test_i4_default_limit_covers_the_largest_measured_answer(self):
        self.patch(server, "QUERY_TIMEOUT_SECONDS", 30)
        await server.load_index("App")
        self.fake.script = [self.fake.sized(12_915_650)]
        self.assertGreater(len((await self.search("large"))[0]), 12_900_000)
        await self.assertCorrect("next")

    async def test_i4_limit_is_exact(self):
        self.patch(server, "RESPONSE_LIMIT_BYTES", 100_000)
        await server.load_index("App")
        self.fake.script = [self.fake.sized(100_000)]
        await self.search("at the limit")
        await self.assertFails(self.fake.sized(100_001), "limit of 100000 bytes")

    # I5: no exchange waits forever

    async def test_i5_missing_answer_ends_in_an_error(self):
        await server.load_index("App")
        await asyncio.wait_for(self.assertFails(self.fake.silent, "no answer to search_pattern within 0.3 seconds"), 5)

    async def test_i5_service_that_never_listens_ends_in_an_error(self):
        self.fake.listens = False
        with self.assertRaisesRegex(ToolError, "Failed to connect to Swift service within 0.5 seconds"):
            await asyncio.wait_for(server.load_index("App"), 5)
        self.assertIsNone(self.service.swift_process)

    async def test_i5_process_that_exits_at_start_ends_in_an_error(self):
        self.service._spawn_process = lambda: subprocess.Popen(
            ["/usr/bin/false"], stdin=subprocess.PIPE, preexec_fn=os.setpgrp)
        with self.assertRaisesRegex(ToolError, "exited with status 1"):
            await asyncio.wait_for(server.load_index("App"), 5)

    # I6: a dead process is started again

    async def test_i6_next_call_after_process_exit_starts_a_new_one(self):
        await server.load_index("App")
        for call in (lambda: self.assertCorrect("query"), lambda: server.load_index("App")):
            self.fake.crash()
            started = len(self.fake.processes)
            await call()
            self.assertEqual(len(self.fake.processes), started + 1)

    async def test_i6_process_exit_alone_is_noticed(self):
        """The process is gone but its connection still looks open."""
        await server.load_index("App")
        os.killpg(self.fake.processes[-1].pid, signal.SIGKILL)
        self.fake.processes[-1].wait()
        await self.assertCorrect("query")
        self.assertEqual(len(self.fake.processes), 2)

    async def test_i6_connection_closed_while_idle_is_noticed(self):
        await server.load_index("App")
        self.fake.connections[-1].close()
        await asyncio.sleep(0.05)
        await self.assertCorrect("query")

    # I7: no answer from a service without an index

    async def test_i7_query_before_load_index_is_an_error(self):
        for call in (server.search_pattern("a"), server.get_occurrences("u", ["definition"]),
                     server.symbol_occurrences("/x", 1)):
            with self.assertRaisesRegex(ToolError, "No index is loaded. Call load_index"):
                await call
        self.assertEqual(self.fake.requests, [])

    async def test_i7_new_process_loads_the_last_project_before_the_query(self):
        await server.load_index("First")
        await server.load_index("App")
        self.fake.crash()
        self.fake.requests.clear()
        await self.assertCorrect("query")
        self.assertEqual([(r["method"], r["params"]) for r in self.fake.requests],
                         [("is_available", {"projectName": "App", "storePath": "/DerivedData/App"}),
                          ("search_pattern", {"pattern": "query"})])

    async def test_i7_failed_reload_is_an_error_and_is_tried_again(self):
        await server.load_index("App")
        self.fake.crash()

        async def refused(request, writer):
            request["params"]["projectName"] = "Unknown"
            await self.fake.load(request, writer)
        self.fake.load_script = [refused, self.fake.silent]
        with self.assertRaisesRegex(ToolError, "could not be loaded again.*call load_index: .*Store path not found"):
            await self.search("query")
        with self.assertRaisesRegex(ToolError, "no answer to is_available"):
            await self.search("query")
        await self.assertCorrect("query")

    async def test_i7_refused_load_keeps_the_earlier_project(self):
        await server.load_index("App")
        with self.assertRaisesRegex(
                ToolError, "^Failed to load index for project 'Unknown': "
                           "Swift service error: Store path not found for project: Unknown$"):
            await server.load_index("Unknown")
        await self.assertCorrect("query")
        self.assertEqual(self.fake.loaded, "App")

    async def test_i7_load_with_unknown_outcome_requires_a_new_load_index(self):
        await server.load_index("App")
        self.fake.load_script = [self.fake.silent]
        with self.assertRaisesRegex(ToolError, "no answer to is_available"):
            await server.load_index("Other")
        with self.assertRaisesRegex(ToolError, "No index is loaded"):
            await self.search("query")
        self.assertTrue((await server.load_index("Other")))
        await self.assertCorrect("query")

    # R1: a rejection reaches the caller with its reason

    async def test_r1_rejection_reaches_the_caller_and_keeps_the_session(self):
        await server.load_index("App")
        for name, behaviour, text in [
            ("id unknown to the service", self.fake.rejected("Request too large, limit is 1048576 bytes", ""),
             "^Swift service error: Request too large, limit is 1048576 bytes$"),
            ("own id", self.fake.rejected("Invalid request"), "^Swift service error: Invalid request$"),
        ]:
            with self.subTest(name):
                await self.assertFails(behaviour, text)
                self.assertEqual(len(self.fake.connections), 1)

    async def test_r1_rejection_of_another_request_stays_a_failed_exchange(self):
        await server.load_index("App")
        await self.assertFails(self.fake.rejected("Invalid request", "0"), "does not belong")
        self.assertEqual(len(self.fake.connections), 2)

    async def test_r1_answer_without_id_and_error_is_not_returned(self):
        await server.load_index("App")

        async def nameless(request, writer):
            writer.write(self.fake.answer({"id": "", "params": {"pattern": "somebody else's"}}))
        await self.assertFails(nameless, "does not belong")

    async def test_r1_rejected_load_keeps_the_earlier_project(self):
        await server.load_index("App")
        self.fake.load_script = [self.fake.rejected("Request too large", "")]
        with self.assertRaisesRegex(ToolError, "Request too large"):
            await server.load_index("Other")
        await self.assertCorrect("query")
        self.assertEqual(self.fake.loaded, "App")

    # P2: a reload opens the store the caller loaded, whatever its name finds now

    async def test_p2_reload_opens_the_same_store(self):
        await server.load_index("App")
        self.fake.found["App"] = "/DerivedData/App-second-checkout"
        self.fake.crash()
        await self.assertCorrect("query")
        self.assertEqual(self.fake.opened, "/DerivedData/App")
        # An explicit load_index searches by name, as before
        self.fake.crash()
        await server.load_index("App")
        self.fake.crash()
        await self.assertCorrect("query")
        self.assertEqual(self.fake.opened, "/DerivedData/App-second-checkout")

    async def test_p2_deleted_store_asks_for_load_index(self):
        await server.load_index("App")
        self.fake.found["App"] = "/DerivedData/App-second-checkout"
        self.fake.deleted.add("/DerivedData/App")
        self.fake.crash()
        for _ in range(2):
            with self.assertRaisesRegex(ToolError, "call load_index: .*no longer exists: /DerivedData/App$"):
                await self.search("query")
        await server.load_index("App")
        await self.assertCorrect("query")

    async def test_p2_reload_is_refused_without_the_same_store(self):
        def reporting(status):
            async def behaviour(request, writer):
                self.fake.loaded = "App"
                answer = {"id": request["id"], "result": {"type": "status", "value": {"available": True} | status}}
                writer.write(json.dumps(answer).encode() + b"\n")
            return behaviour
        self.fake.load_script = [reporting({})]
        await server.load_index("App")
        await self.assertCorrect("same session")
        self.fake.crash()
        with self.assertRaisesRegex(ToolError, "not known exactly .*call load_index"):
            await self.search("query")
        await server.load_index("App")
        self.fake.crash()
        self.fake.load_script = [reporting({"storePath": "/DerivedData/Other"})]
        with self.assertRaisesRegex(ToolError, "another index store"):
            await self.search("query")
        await self.assertCorrect("query")

    # P3: a service process opens one store

    async def test_p3_another_store_gets_a_new_process(self):
        for i, name in enumerate(["App", "Other", "App"]):
            self.assertTrue(await server.load_index(name))
            await self.assertCorrect("query")
            self.assertEqual((self.fake.loaded, len(self.fake.processes)), (name, i + 1))
        self.assertEqual(len(set(self.fake.paths)), 1)

    async def test_p3_second_name_and_refused_name_keep_the_process(self):
        self.fake.found["AppAlias"] = "/DerivedData/App"
        await server.load_index("App")
        await server.load_index("AppAlias")
        with self.assertRaises(ToolError):
            await server.load_index("Unknown")
        await self.assertCorrect("query")
        self.assertEqual(len(self.fake.processes), 1)

    # O1: every server has its own service

    async def test_o1_servers_do_not_influence_each_other(self):
        other, other_fake = self.new_server()

        async def other_is_right():
            answer = await other.send_request("search_pattern", {"pattern": "p"})
            self.assertEqual(answer["value"]["occurrences"], ["hit for p"])
            self.assertEqual(other_fake.loaded, "Other")
        await asyncio.gather(server.load_index("App"), other.send_request("is_available", {"projectName": "Other"}))
        self.assertNotEqual(self.service._directory.path, other._directory.path)
        await other_is_right()
        self.assertEqual(self.fake.loaded, "App")
        await self.assertFails(self.fake.wrong_id, "does not belong")
        await other_is_right()
        await self.end_server(self.service, self.fake)
        await other_is_right()
        self.assertEqual((len(other_fake.processes), len(other_fake.connections)), (1, 1))
        self.assertEqual(len([r for r in other_fake.requests if r["method"] == "is_available"]), 1)

    async def test_o6_directory_is_private_and_the_socket_path_fits(self):
        def check():
            directory = self.service._directory
            self.assertEqual(stat.S_IMODE(os.stat(directory.path).st_mode), 0o700)
            self.assertLessEqual(len(os.fsencode(directory.socket_path)), server.SOCKET_PATH_LIMIT_BYTES)
        await server.load_index("App")
        check()
        await self.end_server(self.service, self.fake)
        with tempfile.TemporaryDirectory() as base:
            deep = os.path.join(base, "d" * 100)
            os.mkdir(deep)
            with mock.patch.object(tempfile, "tempdir", deep):
                await server.load_index("App")
        check()

    # O4, O5: one directory for all services of a server, and none after it

    async def test_o4_restarts_use_the_same_directory(self):
        await server.load_index("App")
        for _ in range(10):
            await self.assertFails(self.fake.garbage, "Failed to decode")
        self.assertEqual(len(self.fake.processes), 11)
        self.assertEqual(len(set(self.fake.paths)), 1)

    async def test_o4_directory_is_removed_after_the_last_process_that_used_it(self):
        await server.load_index("App")
        directory, self.service._directory = self.service._directory, None
        os.mkdir(directory.database_path)
        directory.release()  # the server is gone, its service is not yet
        with self.assertRaises(subprocess.TimeoutExpired):
            directory.cleaner.wait(timeout=0.3)
        self.assertTrue(os.path.isdir(directory.database_path))
        self.service._discard_session()
        directory.cleaner.wait(timeout=3)
        self.assertFalse(os.path.exists(directory.path))

    async def test_o4_missing_directory_is_replaced(self):
        await server.load_index("App")
        lost = self.service._directory
        os.unlink(lost.socket_path)
        os.rmdir(lost.path)
        await self.assertCorrect("still connected")
        self.fake.crash()
        await self.assertCorrect("after restart")
        self.assertNotEqual(self.service._directory.path, lost.path)
        lost.cleaner.wait(timeout=3)

    # S1: a signal ends the server and the Swift process at once

    class Exited(BaseException):
        """Stands in for os._exit, which never returns."""

    def signal_now(self):
        """The signal handler, as if it interrupted the code that is running right now."""
        with mock.patch.object(server.os, "_exit", side_effect=self.Exited) as leave, \
                mock.patch.object(server.asyncio, "run", side_effect=AssertionError("asyncio in a signal handler")):
            try:
                server.handle_shutdown(signal.SIGTERM, None)
            except self.Exited:
                pass
        return leave.mock_calls == [mock.call(0)]

    def assertKilled(self, process):
        self.assertEqual(process.wait(timeout=2), -signal.SIGKILL)

    async def test_s1_signal_kills_the_process_and_leaves(self):
        await server.load_index("App")
        self.assertTrue(self.signal_now())
        self.assertKilled(self.fake.processes[-1])

    async def test_s1_signal_without_or_with_an_exited_process_leaves(self):
        self.assertTrue(self.signal_now())
        await server.load_index("App")
        os.killpg(self.fake.processes[-1].pid, signal.SIGKILL)  # not reaped yet
        self.assertTrue(self.signal_now())
        self.fake.processes[-1].wait()
        self.assertTrue(self.signal_now())

    async def test_s1_signal_during_an_exchange(self):
        await server.load_index("App")
        self.fake.script = [self.fake.silent]
        call = asyncio.create_task(self.search("running"))
        while self.fake.script:
            await asyncio.sleep(0.001)
        self.assertTrue(self.signal_now())
        self.assertKilled(self.fake.processes[-1])
        with self.assertRaises(ToolError):
            await call

    async def test_s1_signal_while_popen_holds_its_lock(self):
        await server.load_index("App")
        process = self.fake.processes[-1]
        with process._waitpid_lock:  # as inside process.wait() of _discard_session
            started = asyncio.get_running_loop().time()
            self.assertTrue(self.signal_now())
            self.assertLess(asyncio.get_running_loop().time() - started, 0.5)
        self.assertKilled(process)

    async def test_s1_signal_while_the_process_is_created(self):
        """The process exists, but Popen has not returned: the kill follows once the pid is known."""
        def spawn():
            process = self.fake.spawn()
            self.assertFalse(self.signal_now())
            self.assertIsNone(process.poll())
            return process
        self.service._spawn_process = spawn

        def leave(status):
            self.assertKilled(self.fake.processes[-1])  # before leaving, not by a later discard
            raise self.Exited
        with mock.patch.object(server.os, "_exit", side_effect=leave):
            with self.assertRaises(self.Exited):
                await server.load_index("App")

    async def test_s1_signal_during_a_failed_start_is_not_lost(self):
        def spawn():
            self.assertFalse(self.signal_now())
            raise FileNotFoundError("IndexStoreMCPService")
        self.service._spawn_process = spawn
        with mock.patch.object(server.os, "_exit", side_effect=self.Exited):
            with self.assertRaises(self.Exited):
                await server.load_index("App")


SERVICE = os.path.join(os.path.dirname(__file__), "../swift-service/.build/debug/IndexStoreMCPService")


@unittest.skipUnless(os.path.exists(SERVICE), "the Swift service is not built")
class ServiceOutputTest(unittest.TestCase):
    """P1 with real processes: the service must not block on output that nobody reads."""

    CODE = """
import asyncio
from xcode_index_mcp import server
server.LOAD_TIMEOUT_SECONDS = 3
async def main():
    for _ in range(1000):
        try:
            await server.load_index("NoSuchProject_xyz")
        except Exception as e:
            assert "Store path not found" in str(e), e
asyncio.run(main())
"""

    def test_p1_service_works_while_nobody_reads_the_servers_output(self):
        unread, output = os.pipe()
        self.addCleanup(os.close, unread)
        try:
            process = subprocess.Popen([sys.executable, "-c", self.CODE], stdin=subprocess.DEVNULL,
                                       stdout=output, stderr=output)
        finally:
            os.close(output)
        self.addCleanup(process.wait)
        self.addCleanup(process.kill)
        self.assertEqual(process.wait(timeout=30), 0)


@unittest.skipUnless(os.path.exists(SERVICE), "the Swift service is not built")
class ServerEndTest(unittest.IsolatedAsyncioTestCase):
    """O2 and O4 with real processes: whatever ends the server, its service and its directory go too."""

    # Starts the service without loading an index, reports it and waits for the end of stdin
    CODE = """
import asyncio, sys
from xcode_index_mcp import server
async def main():
    try:
        await server.load_index("NoSuchProject_xyz")
    except Exception as e:
        assert "Store path not found" in str(e), e
    print("READY", server.swift_service.swift_process.pid, server.swift_service._directory.path, flush=True)
    if await asyncio.to_thread(sys.stdin.readline):
        server.swift_service._directory.release()
    await asyncio.to_thread(sys.stdin.read)
asyncio.run(main())
"""

    def start(self):
        """A server process with a running service: the process, the service's pid and the directory."""
        process = subprocess.Popen([sys.executable, "-c", self.CODE], stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        self.addCleanup(process.stdout.close)
        self.addCleanup(process.stdin.close)
        self.addCleanup(process.wait)
        self.addCleanup(process.kill)
        for line in process.stdout:
            if line.startswith(b"READY"):
                break
        _, pid, directory = line.decode().split()
        self.assertTrue(os.path.exists(os.path.join(directory, "service.sock")))
        return process, int(pid), directory

    async def assertEndsWithTheServer(self, end):
        process, pid, directory = self.start()
        end(process)

        def service_is_gone():
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                return True
        self.assertTrue(await until(lambda: process.poll() is not None), "the server still runs")
        if not await until(service_is_gone):
            os.kill(pid, signal.SIGKILL)
            self.fail("the service outlived its server")
        self.assertTrue(await until(lambda: not os.path.exists(directory)), "the directory is still there")

    async def test_o2_sigkill(self):
        await self.assertEndsWithTheServer(lambda process: process.send_signal(signal.SIGKILL))

    async def test_o4_sigterm(self):
        await self.assertEndsWithTheServer(lambda process: process.send_signal(signal.SIGTERM))

    async def test_o4_sigint(self):
        await self.assertEndsWithTheServer(lambda process: process.send_signal(signal.SIGINT))

    async def test_o4_end_of_input(self):
        await self.assertEndsWithTheServer(lambda process: process.stdin.close())

    async def test_o4_directory_stays_while_the_service_could_still_write(self):
        process, _, directory = self.start()
        process.stdin.write(b"release\n")  # now only the service still holds the link
        process.stdin.flush()
        await asyncio.sleep(0.5)
        self.assertTrue(os.path.exists(directory), "removed under a living service")
        process.kill()
        self.assertTrue(await until(lambda: not os.path.exists(directory)), "the directory is still there")


if __name__ == "__main__":
    unittest.main()
