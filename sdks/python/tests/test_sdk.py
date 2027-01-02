"""Runs against a real orchestrator: ORCH_URL, and API_TOKEN if it has one."""

import asyncio
import os
import threading
import time
import unittest
import uuid

from lightkeel import (
    CALL_MARGIN, ApiError, Client, Confirmed, Context, FatalError, Signal, TaskFailed, TaskTimeout, TransportError, Worker, block, parallel, retry_policy,
    sequence,
)


@unittest.skipUnless(os.environ.get("ORCH_URL"), "needs ORCH_URL")
class SdkTest(unittest.TestCase):
    def setUp(self):
        self.client = Client.from_env()
        self.queue = f"py-{uuid.uuid4().hex[:12]}"
        self.client.configure_queue(self.queue, retry_backoff_ms=10, lease_ms=1000, max_attempts=3)
        self.worker = Worker(self.client, self.queue, concurrency=16)
        self.addCleanup(self.client.close)
        self.addCleanup(self.worker.stop)

    def test_plain_task(self):
        self.worker.on(self.queue, lambda ctx: {"got": ctx.payload, "same": ctx.input == ctx.payload})
        self.worker.start()
        task = self.client.run(self.queue, {"a": [1, "ü"]})
        self.assertEqual(task.result, {"got": {"a": [1, "ü"]}, "same": True})

    def test_batch_submit(self):
        seen = []
        self.worker.on(self.queue, lambda ctx: seen.append(ctx.payload) or ctx.payload)
        tasks = [{"queue": self.queue, "payload": i} for i in range(1500)]
        tasks[700] = {"queue": self.queue, "payload": 700, "on_failure": block("undo")}  # no plan
        tasks.append({"queue": self.queue, "payload": "once", "idempotency_key": "k"})
        tasks.append({"queue": self.queue, "payload": "once", "idempotency_key": "k"})
        results = self.client.submit_batch(tasks)
        self.assertEqual(len(results), 1502)
        self.assertIsInstance(results[700], ApiError)
        self.assertEqual(results[700].status, 400)
        self.assertEqual(results[1500].id, results[1501].id)
        self.assertFalse(results[1501].created)
        self.worker.start()
        deadline = time.time() + 20
        while len(seen) < 1500 and time.time() < deadline:
            time.sleep(0.05)
        self.assertEqual(sorted(p for p in seen if p != "once"), [i for i in range(1500) if i != 700])

    def test_plan_passes_input_payload_and_results(self):
        self.worker.on("a", lambda ctx: ctx.input["n"] + 1)

        @self.worker.on("b")
        async def b(ctx):
            return ctx.results["a"] * ctx.payload

        self.worker.on("c", lambda ctx: ctx.results["a"] * 100)
        self.worker.on("d", lambda ctx: [ctx.results["b"], ctx.results["c"]])
        self.worker.start()
        plan = sequence("a", parallel(block("b", payload=10), "c"), "d")
        task = self.client.run(self.queue, {"n": 1}, plan=plan)
        self.assertEqual(task.result["d"], [20, 200])
        self.assertEqual([b["state"] for b in task.blocks], ["succeeded"] * 4)

    def test_errors_are_retried_but_fatal_ones_are_not(self):
        attempts = []

        def flaky(ctx):
            attempts.append(ctx.attempt)
            if ctx.attempt < 3:
                raise ValueError("not\0yet")
            return "ok"

        def fatal(ctx):
            attempts.append(ctx.attempt)
            raise FatalError("no such order")

        self.worker.on("flaky", flaky)
        self.worker.on("fatal", fatal)
        self.worker.on("bad", lambda ctx: object())
        self.worker.start()
        self.assertEqual(self.client.run(self.queue, plan=block("flaky")).result, {"flaky": "ok"})
        self.assertEqual(attempts, [1, 2, 3])
        attempts.clear()
        with self.assertRaises(TaskFailed) as e:
            self.client.run(self.queue, plan=sequence("fatal", "flaky"))
        self.assertIn("no such order", e.exception.task.error)
        self.assertEqual(attempts, [1])
        with self.assertRaisesRegex(TaskFailed, "not JSON"):
            self.client.run(self.queue, plan=block("bad"))
        with self.assertRaisesRegex(TaskFailed, "no handler"):
            self.client.run(self.queue, plan=block("nobody"))

    def test_retry_policies(self):
        attempts = []

        class ValidationError(Exception):
            pass

        def check(ctx):
            attempts.append(ctx.attempt)
            raise ValidationError("amount < 0")

        def flaky(ctx):
            attempts.append(ctx.attempt)
            if ctx.attempt < 4:
                raise TimeoutError("slow")
            return ctx.attempt

        self.worker.on("check", check)
        self.worker.on("flaky", flaky)
        self.worker.start()
        # The worker reports "ValidationError: amount < 0"; the policy makes it final.
        task_policy = retry_policy(initial_ms=5, non_retryable_errors=["ValidationError"])
        with self.assertRaises(TaskFailed) as e:
            self.client.run(self.queue, plan=block("check"), retry=task_policy)
        self.assertEqual(attempts, [1])
        self.assertEqual(e.exception.task.retry["non_retryable_errors"], ["ValidationError"])
        # The block allows more attempts than the queue's 3, with the task's 5 ms first wait.
        attempts.clear()
        plan = block("flaky", retry=retry_policy(max_attempts=4, multiplier=1.0))
        task = self.client.run(self.queue, plan=plan, retry=task_policy)
        self.assertEqual(task.result, {"flaky": 4})
        self.assertEqual(attempts, [1, 2, 3, 4])
        # Details show the policy in effect, and when a waiting task retries.
        waiting = self.client.submit(self.queue, retry=retry_policy(initial_ms=60_000, max_attempts=2))
        self.assertEqual(
            self.client.get(waiting.id).retry,
            {"initial_ms": 60_000, "multiplier": 2.0, "max_ms": 60_000, "max_attempts": 2},
        )
        with self.assertRaisesRegex(ApiError, "retry.multiplier"):
            self.client.submit(self.queue, retry=retry_policy(multiplier=0.5))

    def test_on_failure_steps(self):
        def charge(ctx):
            ctx.sub_block("card", lambda key: "tx-1")
            raise FatalError("no answer")

        self.worker.on("load", lambda ctx: ctx.failure)
        self.worker.on("charge", charge)
        self.worker.on("refund", lambda ctx: [
            ctx.failure.cancelled, ctx.failure.error, ctx.failure.blocks[0].name,
            ctx.failure.blocks[0].sub_blocks, ctx.input,
        ])
        self.worker.start()
        with self.assertRaises(TaskFailed) as e:
            self.client.run(self.queue, 5, plan=sequence("load", "charge"), on_failure="refund")
        error = "block charge failed: no answer"
        self.assertEqual(e.exception.task.error, error)
        refund = e.exception.task.result["refund"]
        self.assertEqual(refund, [False, error, "charge", {"card": "tx-1"}, 5])
        task = self.client.run(self.queue, plan="load", on_failure="refund")
        self.assertEqual(task.result, {"load": None})

    def test_sub_blocks_resume(self):
        ran = []

        def ship(ctx):
            first = ctx.sub_block("pick", lambda key: ran.append(key) or (1, 2))
            if ctx.attempt == 1:
                raise RuntimeError("crash")
            return [first, ctx.sub_block("pack", lambda key: ran.append(key) or "packed")]

        self.worker.on(self.queue, ship)
        self.worker.start()
        task = self.client.run(self.queue)
        self.assertEqual(task.result, [[1, 2], "packed"])
        self.assertEqual(ran, [f"{task.id}:pick", f"{task.id}:pack"])

    def test_heartbeats_keep_a_long_task(self):
        def slow(ctx):
            time.sleep(2.5)  # the lease is 1 s
            return ctx.attempt

        self.worker.on(self.queue, slow)
        self.worker.start()
        self.assertEqual(self.client.run(self.queue).result, 1)

    def test_a_hung_attempt_times_out_although_it_heartbeats(self):
        self.worker.on(self.queue, lambda ctx: time.sleep(3) or "late")
        self.worker.start()
        with self.assertRaises(TaskFailed) as err:
            self.client.run(self.queue, timeout_ms=1500, max_attempts=1, timeout=10)
        self.assertIn("timeout_ms (1500 ms)", err.exception.task.error)

    def test_a_sleep_frees_the_worker_and_resumes_after_it(self):
        runs, charges = [], []

        def nap(ctx):
            runs.append(ctx.attempt)
            ctx.sub_block("charge", lambda key: charges.append(key) or "ok")
            ctx.sleep("cool-down", 1.5)
            return ctx.attempt

        self.worker.on(self.queue, nap)
        self.worker.start()
        started = time.monotonic()
        task = self.client.submit(self.queue)
        while self.client.get(task.id).state != "sleeping":
            self.assertLess(time.monotonic() - started, 5)
            time.sleep(0.05)
        done = self._wait(task.id)
        self.assertEqual(done.state, "succeeded")
        self.assertGreaterEqual(time.monotonic() - started, 1.5)
        self.assertEqual(done.result, 1, "a sleep is not a retry")
        self.assertEqual((runs, len(charges)), ([1, 1], 1))

    def test_a_delayed_task_waits_as_sleeping(self):
        self.worker.on(self.queue, lambda ctx: "ran")
        self.worker.start()
        started = time.monotonic()
        task = self.client.submit(self.queue, delay_ms=1000)
        self.assertEqual(task.state, "sleeping")
        done = self._wait(task.id)
        self.assertEqual(done.result, "ran")
        self.assertGreaterEqual(time.monotonic() - started, 1.0)

    def test_a_signal_wakes_a_waiting_handler(self):
        runs, charges = [], []
        repeated = threading.Event()  # holds the task open until the repeat is sent

        def approve(ctx):
            runs.append(ctx.attempt)
            ctx.sub_block("charge", lambda key: charges.append(key) or "ok")
            got = ctx.await_signal("approval", "approve", 30)
            repeated.wait(5)
            return {"by": got.payload["by"], "id": got.id, "name": got.name, "at": got.sent_at_ms > 0}

        self.worker.on(self.queue, approve)
        self.worker.start()
        task = self.client.submit(self.queue)
        self._wait_for(lambda: self.client.get(task.id).awaiting_signal == "approve")
        self.assertEqual(self.client.get(task.id).state, "sleeping")
        self.assertTrue(self.client.signal(task.id, "approve", {"by": "ana"}, id="s-1"))
        self.assertFalse(self.client.signal(task.id, "approve", {"by": "bo"}, id="s-1"), "a repeat is dropped")
        repeated.set()
        done = self._wait(task.id)
        self.assertEqual(done.state, "succeeded")
        self.assertEqual(done.result, {"by": "ana", "id": "s-1", "name": "approve", "at": True})
        self.assertIsNone(done.awaiting_signal)
        self.assertEqual((runs, len(charges)), ([1, 1], 1), "a wait is not a retry")
        with self.assertRaises(ApiError) as err:
            self.client.signal(task.id, "approve", id="s-2")
        self.assertEqual((err.exception.status, err.exception.code), (409, "task_ended"))

    def test_a_signal_sent_before_the_wait_is_taken_at_once(self):
        gate = threading.Event()

        def take(ctx):
            gate.wait(5)
            first = ctx.await_signal("first", "go", 0.5)
            second = ctx.await_signal("second", "go", 0.5)
            return [first.payload, second]

        self.worker.on(self.queue, take)
        self.worker.start()
        task = self.client.submit(self.queue)
        self.assertTrue(self.client.signal(task.id, "go", 7, id="early"))
        self.assertTrue(self.client.signal(task.id, "other", 8, id="unrelated"))
        gate.set()
        done = self._wait(task.id)
        self.assertEqual(done.result, [7, None], "the second wait timed out")

    def test_a_wait_for_a_step_another_kind_recorded_fails(self):
        def mixed(ctx):
            ctx.sub_block("step", lambda key: {"wake_at_ms": 1})
            return ctx.await_signal("step", "go", 1)

        self.worker.on(self.queue, mixed)
        self.worker.start()
        done = self._wait(self.client.submit(self.queue).id)
        self.assertEqual(done.state, "failed")
        self.assertIn("not by a wait for a signal", done.error)
        self.assertEqual(done.attempt, 1, "fatal: not retried")

    def test_labels_find_tasks(self):
        batch = uuid.uuid4().hex
        a = self.client.submit(self.queue, 1, labels={"batch": batch, "customer": "acme"}, idempotency_key=f"{batch}-a")
        time.sleep(0.005)
        b = self.client.submit(self.queue, 2, labels={"batch": batch, "customer": "other"})
        self.assertEqual(self.client.get(a.id).labels, {"batch": batch, "customer": "acme"})

        page = self.client.tasks(labels={"batch": batch})
        self.assertEqual([t.id for t in page.tasks], [b.id, a.id])
        self.assertIsNone(page.next)
        first = self.client.tasks(queue=self.queue, labels={"batch": batch, "customer": "acme"}, states=["queued"]).tasks
        self.assertEqual([t.id for t in first], [a.id])
        self.assertEqual((first[0].labels["customer"], first[0].idempotency_key, first[0].graph), ("acme", f"{batch}-a", False))
        self.assertEqual([t.id for t in self.client.tasks(idempotency_prefix=batch).tasks], [a.id])
        self.assertEqual(self.client.tasks(labels={"batch": batch}, states=["failed"]).tasks, [])
        one = self.client.tasks(labels={"batch": batch}, limit=1)
        self.assertEqual([t.id for t in one.tasks], [b.id])
        rest = self.client.tasks(labels={"batch": batch}, limit=1, after=one.next)
        self.assertEqual([t.id for t in rest.tasks], [a.id])
        since = self.client.tasks(labels={"batch": batch}, since_ms=first[0].created_at_ms + 1).tasks
        self.assertEqual([t.id for t in since], [b.id])
        with self.assertRaises(ApiError) as bad:
            self.client.tasks(states=["asleep"])
        self.assertEqual(bad.exception.status, 400)

    def _wait_for(self, check, seconds=5):
        until = time.monotonic() + seconds
        while not check():
            self.assertLess(time.monotonic(), until)
            time.sleep(0.05)

    def _wait(self, task_id):
        until = time.monotonic() + 10
        while True:
            task = self.client.get(task_id)
            if task.done or time.monotonic() > until:
                return task
            time.sleep(0.05)

    def test_cancel_reaches_the_handler(self):
        started, stopped = threading.Event(), threading.Event()

        def wait(ctx):
            started.set()
            if ctx.wait_cancelled(10):
                stopped.set()

        self.worker.on(self.queue, wait)
        self.worker.start()
        with self.assertRaises(TaskTimeout) as late:
            self.client.run(self.queue, timeout=0.3)
        self.assertTrue(started.wait(5))
        self.client.cancel(late.exception.task.id)
        self.assertTrue(stopped.wait(5))

    def test_one_key_runs_in_order(self):
        seen, busy = [], threading.Lock()

        def handler(ctx):
            self.assertTrue(busy.acquire(blocking=False), "two at once")
            time.sleep(0.005)
            seen.append(ctx.payload)
            busy.release()

        self.worker.on(self.queue, handler)
        self.worker.start()
        for i in range(20):
            last = self.client.submit(self.queue, i, concurrency_key="k", idempotency_key=f"{self.queue}-{i}")
        again = self.client.submit(self.queue, 0, idempotency_key=f"{self.queue}-19")
        self.assertEqual((again.id, again.created), (last.id, False))
        while not self.client.get(last.id).done:
            time.sleep(0.02)
        self.assertEqual(seen, list(range(20)))

    def test_stop_finishes_running_work_quickly(self):
        self.worker.on(self.queue, lambda ctx: time.sleep(0.5) or "done")
        self.worker.start()
        time.sleep(0.2)
        task = self.client.submit(self.queue)
        time.sleep(0.2)
        started = time.monotonic()
        self.assertTrue(self.worker.stop())
        self.assertLess(time.monotonic() - started, 3)
        self.assertEqual(self.client.get(task.id).result, "done")

    def test_client_errors(self):
        with self.assertRaises(ApiError) as e:
            self.client.submit("not a queue name")
        self.assertEqual(e.exception.status, 400)
        with self.assertRaises(ValueError):
            self.client.submit(self.queue, float("nan"))
        with self.assertRaises(TransportError):
            Client("http://127.0.0.1:1").get("x")
        if os.environ.get("API_TOKEN"):
            with self.assertRaises(ApiError) as e:
                Client(os.environ["ORCH_URL"], token="wrong").queues()
            self.assertEqual(e.exception.status, 401)


class SubmitBodyTest(unittest.TestCase):
    """What submit sends, checked against a stand-in server."""

    def test_random_keys_are_kept_only_with_the_task(self):
        import http.server
        import json

        bodies = []

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                bodies.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
                out = json.dumps({"id": "t", "queue": "q", "state": "queued", "attempt": 0}).encode()
                self.send_response(201)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(out)))
                self.end_headers()
                self.wfile.write(out)

            def log_message(self, *args):
                pass

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        client = Client(f"http://127.0.0.1:{server.server_address[1]}")
        self.addCleanup(client.close)

        client.submit("q")
        client.submit("q", idempotency_key="pay-1")
        client.submit("q", idempotency_key="pay-2", idempotency_ttl_ms=60_000)
        random, mine, ttl = bodies
        self.assertTrue(random["idempotency_key"])
        self.assertEqual(random["idempotency_ttl_ms"], 0)
        self.assertNotIn("idempotency_ttl_ms", mine)
        self.assertEqual(ttl["idempotency_ttl_ms"], 60_000)


class _Standby:
    """A fake orchestrator that does not lead: answers 503 not_leader to everything."""

    def __init__(self):
        import http.server

        class Handler(http.server.BaseHTTPRequestHandler):
            def _refuse(self):
                self.rfile.read(int(self.headers.get("content-length") or 0))
                body = b'{"error":{"code":"not_leader","message":"standby"}}'
                self.send_response(503)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            do_GET = do_POST = do_PUT = _refuse

            def log_message(self, *args):
                pass

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_port}"

    def close(self):
        self.server.shutdown()
        self.server.server_close()


@unittest.skipUnless(os.environ.get("ORCH_URL"), "needs ORCH_URL")
class FailoverTest(unittest.TestCase):
    def test_moves_past_dead_and_standby_addresses(self):
        standby = _Standby()
        self.addCleanup(standby.close)
        real = os.environ["ORCH_URL"]
        client = Client(f"http://127.0.0.1:1,{standby.url},{real}", token=os.environ.get("API_TOKEN"))
        self.addCleanup(client.close)
        queue = f"py-{uuid.uuid4().hex[:12]}"
        client.configure_queue(queue, retry_backoff_ms=10)
        worker = Worker(client, queue)
        worker.on(queue, lambda ctx: ctx.payload * 2)
        worker.start()
        self.addCleanup(worker.stop)
        self.assertEqual(client.run(queue, 21).result, 42)
        self.assertEqual(client._current, 2, "remembers the leader")

    def test_only_standbys_is_an_error(self):
        standby = _Standby()
        self.addCleanup(standby.close)
        client = Client(f"{standby.url},http://127.0.0.1:1")
        self.addCleanup(client.close)
        with self.assertRaises(TransportError):
            client.queues()
        with self.assertRaises(ApiError) as caught:
            client.queues()  # now starting at the standby again
        self.assertEqual(caught.exception.code, "not_leader")

    def test_other_errors_are_not_retried_elsewhere(self):
        client = Client(f"{os.environ['ORCH_URL']},http://127.0.0.1:1", token=os.environ.get("API_TOKEN"))
        self.addCleanup(client.close)
        with self.assertRaises(ApiError) as caught:
            client.get(str(uuid.uuid4()))
        self.assertEqual(caught.exception.status, 404)
        self.assertEqual(client._current, 0)


class _CutOff(Client):
    """A client whose heartbeats never get through: a worker cut off from the orchestrator."""

    def _call(self, method, path, body=None, traceparent=None, conn=None, broken_off=None):
        if path.endswith("/heartbeat"):
            raise TransportError("cut off")
        return super()._call(method, path, body, traceparent, conn, broken_off)


class DeadlineUnitTest(unittest.TestCase):
    """The deadline that a lease carries, and the timeouts derived from it."""

    @staticmethod
    def _ctx(deadline_in_ms):
        leased = {"id": "t", "queue": "q", "attempt": 1, "lease_token": 1, "lease_ms": 30_000}
        if deadline_in_ms is not None:
            leased["deadline_in_ms"] = deadline_in_ms
        return Context(None, leased)

    def test_without_a_limit_a_call_keeps_its_own_timeout(self):
        ctx = self._ctx(None)
        self.assertIsNone(ctx.deadline)
        self.assertIsNone(ctx.remaining())
        self.assertEqual(ctx.timeout_for(90), 90)
        self.assertFalse(ctx.timed_out or ctx.cancelled)

    def test_a_call_gets_the_shorter_of_its_timeout_and_the_time_left(self):
        ctx = self._ctx(10_000)
        self.assertEqual(ctx.timeout_for(1), 1)
        self.assertGreater(ctx.timeout_for(60), 9)
        self.assertLessEqual(ctx.timeout_for(60), 10 - CALL_MARGIN)
        self.assertLessEqual(ctx.remaining(), 10)

    def test_no_call_is_made_with_less_than_the_margin_left(self):
        ctx = self._ctx(int(CALL_MARGIN * 1000 / 2))
        with self.assertRaisesRegex(TimeoutError, "not enough time left"):
            ctx.timeout_for(1)
        time.sleep(CALL_MARGIN)
        self.assertEqual(ctx.remaining(), 0.0, "never below 0")
        self.assertTrue(ctx.timed_out and ctx.cancelled, "past the deadline")


@unittest.skipUnless(os.environ.get("ORCH_URL"), "needs ORCH_URL")
class DeadlineTest(unittest.TestCase):
    """A worker stops its handlers at their deadline, without hearing it from the
    orchestrator: leases of 30 s mean heartbeats only every 10 s."""

    def setUp(self):
        self.client = Client.from_env()
        self.queue = f"py-{uuid.uuid4().hex[:12]}"
        self.client.configure_queue(self.queue, retry_backoff_ms=10, lease_ms=30_000, max_attempts=1)
        self.worker = Worker(self.client, self.queue, concurrency=4)
        self.addCleanup(self.client.close)
        self.addCleanup(self.worker.stop)

    def test_the_handler_sees_the_time_left(self):
        self.worker.on(self.queue, lambda ctx: ctx.remaining())
        self.worker.start()
        self.assertIsNone(self.client.run(self.queue).result)
        left = self.client.run(self.queue, timeout_ms=5000).result
        self.assertTrue(4.5 <= left <= 5, left)
        left = self.client.run(self.queue, timeout_ms=5000, max_duration_ms=2000).result
        self.assertTrue(1.5 <= left <= 2, f"the earlier limit: {left}")

    def test_a_hung_async_handler_is_stopped_at_its_deadline(self):
        ran = []

        @self.worker.on(self.queue)
        async def hang(ctx):
            began = time.monotonic()
            try:
                await asyncio.sleep(60)
            finally:
                ran.append(time.monotonic() - began)

        self.worker.start()
        with self.assertRaises(TaskFailed) as err:
            self.client.run(self.queue, timeout_ms=1000, timeout=10)
        self.assertIn("timeout_ms (1000 ms)", err.exception.task.error)
        self.assertEqual(len(ran), 1)
        self.assertTrue(0.9 <= ran[0] < 1.5, f"stopped after {ran[0]:.3f} s; the deadline was 1 s")

    def test_a_timed_out_attempt_is_retried_once_its_handler_stops(self):
        # Leases of 30 s: unless the worker says it stopped, the retry waits for them.
        self.client.configure_queue(self.queue, retry_backoff_ms=10, lease_ms=30_000, max_attempts=2)
        first_ended = []

        @self.worker.on(self.queue)
        async def hang_once(ctx):
            if ctx.attempt == 1:
                try:
                    await asyncio.sleep(60)
                finally:
                    first_ended.append(time.monotonic())
            if not first_ended or time.monotonic() < first_ended[0]:
                raise FatalError("the retry started before the first attempt stopped")
            return ctx.attempt

        self.worker.start()
        began = time.monotonic()
        self.assertEqual(self.client.run(self.queue, timeout_ms=1000, timeout=20).result, 2)
        took = time.monotonic() - began
        self.assertLess(took, 4, f"the retry waited for the lease: {took:.1f} s")

    def test_a_blocking_handler_is_told_at_its_deadline(self):
        seen = []

        def wait(ctx):
            began = time.monotonic()
            ctx.wait_cancelled(60)
            seen.append((time.monotonic() - began, ctx.timed_out))
            raise RuntimeError("stopped")

        self.worker.on(self.queue, wait)
        self.worker.start()
        with self.assertRaises(TaskFailed) as err:
            self.client.run(self.queue, timeout_ms=1000, timeout=10)
        self.assertIn("timeout_ms (1000 ms)", err.exception.task.error, "not the handler's own error")
        ran, timed_out = seen[0]
        self.assertTrue(timed_out)
        self.assertTrue(0.9 <= ran < 1.5, f"told after {ran:.3f} s")

    def test_a_call_never_outlives_the_attempt(self):
        import socket
        import urllib.request

        silent = socket.socket()
        silent.bind(("127.0.0.1", 0))
        silent.listen(8)
        self.addCleanup(silent.close)
        url = f"http://127.0.0.1:{silent.getsockname()[1]}/pay"

        ended = []

        def call(ctx):
            began = time.monotonic()
            try:
                urllib.request.urlopen(url, data=b"{}", timeout=ctx.timeout_for(60))
            except OSError as err:
                ended.append((repr(err), time.monotonic() - began))
                raise FatalError(f"{type(err).__name__} after {time.monotonic() - began:.3f} s")
            return "answered"

        self.worker.on(self.queue, call)
        self.worker.start()
        with self.assertRaises(TaskFailed) as err:
            self.client.run(self.queue, timeout_ms=1000, timeout=10)
        message, took = ended[0]
        self.assertRegex(message, r"timeout|timed out", "the call's own timeout")
        self.assertTrue(0.8 <= took < 1.0, f"the call took {took:.3f} s")
        # On a loaded machine the report can lose the race against the attempt's deadline;
        # then the orchestrator's timeout is recorded instead, which is also correct.
        error = err.exception.task.error
        self.assertTrue(" after " in error or "timeout_ms (1000 ms)" in error, error)

    def test_a_worker_cut_off_from_the_orchestrator_stops_its_handler(self):
        self.client.configure_queue(self.queue, retry_backoff_ms=10, lease_ms=1000, max_attempts=1)
        cut_off = _CutOff.from_env()
        self.addCleanup(cut_off.close)
        worker = Worker(cut_off, self.queue, concurrency=1)
        self.addCleanup(worker.stop)
        seen = []

        def wait(ctx):
            began = time.monotonic()
            ctx.wait_cancelled(10)
            seen.append(time.monotonic() - began)
            raise RuntimeError("stopped")

        worker.on(self.queue, wait)
        worker.start()
        self.client.submit(self.queue)
        end = time.monotonic() + 5
        while not seen and time.monotonic() < end:
            time.sleep(0.02)
        self.assertTrue(seen, "the handler ran on without a lease")
        self.assertTrue(0.8 <= seen[0] < 1.6, f"stopped after {seen[0]:.3f} s; the lease is 1 s, less a tenth")


class SignalOutcomeTest(unittest.TestCase):
    """Only a checkpoint that a wait for a signal recorded is read as one."""

    def test_reads_only_what_a_wait_recorded(self):
        from lightkeel.worker import _signal_outcome

        got = {"id": "a", "name": "go", "payload": [1], "sent_at_ms": 5}
        self.assertEqual(_signal_outcome({"signal": got}), (True, Signal("a", "go", [1], 5)))
        self.assertEqual(_signal_outcome({"timed_out": True}), (True, None))
        others = [
            {"wake_at_ms": 1},
            {"timed_out": False},
            {"timed_out": 1},
            {"signal": None},
            {"signal": "go"},
            {"signal": {"id": "a"}},
            {"signal": got, "timed_out": True},
            {},
            [1],
            "ok",
            None,
        ]
        for other in others:
            self.assertEqual(_signal_outcome(other), (False, None), other)


class _Bank:
    """A payment system on 127.0.0.1: counts requests per key. ``/pay/<key>`` answers 201,
    ``/hang/<key>`` not before 5 s."""

    def __init__(self):
        import http.server

        calls = self.calls = {}
        lock = threading.Lock()

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                _, how, key = self.path.split("/", 2)
                with lock:
                    calls[key] = calls.get(key, 0) + 1
                if how == "hang":
                    time.sleep(5)
                    return
                answer = f"paid {key}".encode()
                self.send_response(201)
                self.send_header("content-length", str(len(answer)))
                self.end_headers()
                self.wfile.write(answer)

            def log_message(self, *args):
                pass

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_port}"

    def count(self, key):
        return self.calls.get(key, 0)

    def close(self):
        self.server.shutdown()
        self.server.server_close()


def _closed_url():
    import socket

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return f"http://127.0.0.1:{s.getsockname()[1]}"


@unittest.skipUnless(os.environ.get("ORCH_URL"), "needs ORCH_URL")
class EffectTest(unittest.TestCase):
    """Calls to an outside system through ``ctx.effect``: made once per occurrence."""

    def setUp(self):
        self.client = Client.from_env()
        self.queue = f"py-{uuid.uuid4().hex[:12]}"
        self.client.configure_queue(self.queue, retry_backoff_ms=10, lease_ms=2000, max_attempts=3)
        self.worker = Worker(self.client, self.queue, concurrency=4)
        self.bank = _Bank()
        self.addCleanup(self.client.close)
        self.addCleanup(self.worker.stop)
        self.addCleanup(self.bank.close)

    def pay_through(self, *targets):
        """Per attempt: a URL to pay through, or "fail" to fail before sending."""
        import urllib.error
        import urllib.request

        @self.worker.on(self.queue)
        def pay(ctx):
            target = targets[min(ctx.attempt, len(targets)) - 1]

            def call_bank(call):
                if target == "fail":
                    raise RuntimeError("validation service down")
                call.sending()
                try:
                    with urllib.request.urlopen(
                        urllib.request.Request(f"{target}/{call.key}", data=b"", method="POST"), timeout=0.3
                    ) as resp:
                        return Confirmed(resp.read().decode())
                except urllib.error.URLError as err:
                    if isinstance(err.reason, ConnectionRefusedError):
                        call.not_sent()
                    raise

            got = ctx.effect(self.queue, ctx.input, call_bank)
            return {"state": got.state, "value": got.value}

        self.worker.start()

    def key(self):
        return f"order-{uuid.uuid4().hex[:12]}"

    def test_a_confirmed_call_is_made_once_for_all_tasks_of_its_occurrence(self):
        self.pay_through(f"{self.bank.url}/pay")
        key = self.key()
        first = self.client.run(self.queue, key)
        self.assertEqual(first.result, {"state": "confirmed", "value": f"paid {key}"})
        self.assertEqual(self.client.run(self.queue, key).result, first.result)
        self.assertEqual(self.bank.count(key), 1)
        entry = self.client.effect(self.queue, key)
        self.assertEqual((entry["state"], entry["task_id"]), ("confirmed", first.id))
        self.assertIsNone(self.client.effect(self.queue, "never"))

    def test_a_failure_before_sending_is_retried_and_pays_once(self):
        self.pay_through("fail", f"{self.bank.url}/pay")
        key = self.key()
        task = self.client.run(self.queue, key)
        self.assertEqual((task.attempt, self.bank.count(key)), (2, 1))

    def test_a_connection_that_never_opened_counts_as_not_sent(self):
        self.pay_through(f"{_closed_url()}/pay", f"{self.bank.url}/pay")
        key = self.key()
        task = self.client.run(self.queue, key)
        self.assertEqual((task.attempt, self.bank.count(key)), (2, 1))

    def until(self, task_id, state):
        deadline = time.monotonic() + 10
        while True:
            task = self.client.get(task_id)
            if task.state == state:
                return task
            self.assertLess(time.monotonic(), deadline, f"not {state}: {task}")
            time.sleep(0.02)

    def test_a_call_that_timed_out_after_sending_is_never_repeated(self):
        # No verifier for the resource (the queue's name): the task waits for a decision.
        self.pay_through(f"{self.bank.url}/hang", f"{self.bank.url}/pay")
        key = self.key()
        task = self.client.submit(self.queue, key)
        waiting = self.until(task.id, "needs_reconciliation")
        self.assertEqual(waiting.attempt, 1)
        self.assertEqual(waiting.awaiting_effect, {"resource": self.queue, "key": key})
        entry = self.client.effect(self.queue, key)
        self.assertEqual(entry["state"], "sent_unknown")
        self.assertTrue(entry["needs_reconciliation"])
        # Nor by another task for the same order: it waits for the same decision.
        other = self.client.submit(self.queue, key)
        self.until(other.id, "needs_reconciliation")
        self.assertEqual(self.bank.count(key), 1)
        # Someone checks with the bank and decides; both go on with the saved value.
        self.client.reconcile(task.id, "confirmed", "p-1", actor="ana", reason="in the statement")
        for t in (task, other):
            self.assertEqual(self.until(t.id, "succeeded").result, {"state": "confirmed", "value": "p-1"})
        self.assertEqual(self.bank.count(key), 1)
        with self.assertRaises(ApiError) as err:
            self.client.reconcile(task.id, "confirmed", actor="ana")
        self.assertEqual(err.exception.code, "effect_conflict")

    def test_a_verifier_that_answers_unknown_three_times_then_confirmed_makes_the_task_succeed_without_a_second_call(self):
        verify = f"{self.queue}-verify"
        self.client.configure_queue(
            verify,
            lease_ms=2000,
            verifies={
                "resource": self.queue,
                "first_backoff_ms": 20,
                "max_backoff_ms": 100,
                "max_attempts": 10,
                "verify_within_ms": 60000,
            },
        )
        asked = []
        verifier = Worker(self.client, verify)
        self.addCleanup(verifier.stop)

        @verifier.on(verify)
        def look_up(ctx):
            asked.append(ctx.input)
            if len(asked) <= 3:
                return {"state": "unknown"}
            return {"state": "confirmed", "outcome": "paid, says the bank"}

        verifier.start()
        self.pay_through(f"{self.bank.url}/hang", f"{self.bank.url}/pay")
        key = self.key()
        task = self.client.run(self.queue, key, timeout=10)
        self.assertEqual(task.result, {"state": "confirmed", "value": "paid, says the bank"})
        self.assertEqual(task.attempt, 1)
        self.assertEqual(self.bank.count(key), 1)
        self.assertEqual(len(asked), 4)
        self.assertEqual((asked[0]["resource"], asked[0]["key"], asked[0]["task_id"]), (self.queue, key, task.id))


class DownstreamTest(unittest.TestCase):
    """Calls reported for a resource's circuit breaker."""

    def setUp(self):
        self.client = Client.from_env()
        self.queue = f"py-{uuid.uuid4().hex[:12]}"
        self.resource = f"{self.queue}-bank"
        self.addCleanup(self.client.close)

    def test_failures_reported_by_a_handler_open_the_circuit_and_the_next_task_waits(self):
        self.client.configure_resource(
            self.resource, breaker={"failure_percent": 50, "min_calls": 2, "open_ms": 60000}
        )
        self.client.configure_queue(self.queue, resource=self.resource, lease_ms=2000, max_attempts=3)
        worker = Worker(self.client, self.queue, concurrency=2)
        self.addCleanup(worker.stop)

        @worker.on(self.queue)
        def pay(ctx):
            ctx.downstream_ok(self.resource)
            ctx.downstream_failed(self.resource)
            ctx.downstream_failed(self.resource)
            return "done"

        worker.start()
        self.assertEqual(self.client.run(self.queue, None, timeout=10).result, "done")
        circuit = self.client.resource(self.resource)["circuit"]
        # 1 of 2 failed opened it; a report while it is open counts for nothing.
        self.assertEqual((circuit["state"], circuit["calls"], circuit["failed"]), ("open", 2, 1))
        waiting = self.client.submit(self.queue, None)
        time.sleep(0.3)
        task = self.client.get(waiting.id)
        self.assertEqual((task.state, task.attempt), ("queued", 0))
        self.client.cancel(waiting.id)


if __name__ == "__main__":
    unittest.main()
