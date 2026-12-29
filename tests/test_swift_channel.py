"""Tests of the channel between server.py and the Swift service, against an in-process fake service.

Run: python -m unittest discover -s tests -v
"""
import asyncio
import json
import os
import signal
import subprocess
import unittest
from unittest import mock

from mcp.server.mcpserver.exceptions import ToolError

from xcode_index_mcp import server


class FakeService:
    """Speaks the Swift service's protocol on an ephemeral port.

    `spawn` stands in for starting the real binary: it starts a real (idle) child process and,
    like a new Swift process, begins without a loaded index. `script` holds one behaviour per
    coming query; without one, a query is answered correctly. Like the real service, a query
    without a loaded index gets an empty result, not an error.
    """

    def __init__(self):
        self.script = []
        self.load_script = []
        self.requests = []
        self.processes = []
        self.connections = []
        self.loaded = None
        self.in_flight = 0
        self.overlaps = 0

    async def open(self):
        self.tcp = await asyncio.start_server(self.client, "127.0.0.1", 0)
        self.port = self.tcp.sockets[0].getsockname()[1]

    async def close(self):
        self.tcp.close()
        for writer in self.connections:
            writer.transport.abort()
        for process in self.processes:
            if process.poll() is None:
                process.kill()
            process.wait()

    def spawn(self):
        self.loaded = None
        process = subprocess.Popen(["/bin/sleep", "600"], preexec_fn=os.setpgrp)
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
        if name.startswith("Unknown"):
            error = f"Store path not found for project: {name}"
            answer = {"id": request["id"], "error": error,
                      "result": {"type": "status", "value": {"available": False, "error": error}}}
        else:
            self.loaded = name
            answer = {"id": request["id"], "result": {"type": "status", "value": {"available": True}}}
        writer.write(json.dumps(answer).encode() + b"\n")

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


class ChannelTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.fake = FakeService()
        await self.fake.open()
        # A fresh object instead of the module's singleton: no atexit hook, own port, fake process
        with mock.patch.multiple(server.SwiftService, _instance=None, _initialized=False), \
                mock.patch.object(server.atexit, "register"):
            self.service = server.SwiftService()
        self.service.host, self.service.port = "127.0.0.1", self.fake.port
        self.service._spawn_process = self.fake.spawn
        self.patch(server, "swift_service", self.service)
        self.patch(server, "QUERY_TIMEOUT_SECONDS", 0.3)
        self.patch(server, "LOAD_TIMEOUT_SECONDS", 0.3)
        self.patch(server, "START_TIMEOUT_SECONDS", 0.5)

    async def asyncTearDown(self):
        self.service._discard_session()
        await self.fake.close()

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
        self.fake.tcp.close()
        with self.assertRaisesRegex(ToolError, "Failed to connect to Swift service within 0.5 seconds"):
            await asyncio.wait_for(server.load_index("App"), 5)
        self.assertIsNone(self.service.swift_process)

    async def test_i5_process_that_exits_at_start_ends_in_an_error(self):
        self.fake.tcp.close()
        self.service._spawn_process = lambda: subprocess.Popen(["/usr/bin/false"], preexec_fn=os.setpgrp)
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
                         [("is_available", {"projectName": "App"}), ("search_pattern", {"pattern": "query"})])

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


if __name__ == "__main__":
    unittest.main()
