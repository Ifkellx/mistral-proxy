"""No external provider calls. Exercise promotion, resource limits and cancellation."""
from contextlib import contextmanager
import threading
import time
import unittest
from unittest.mock import Mock, patch

from test_empty_retry import bridge, FakeWorker, captured


def worker():
    result = FakeWorker([])
    result.retiring = threading.Event()
    result.failure = None
    result.stop = Mock()
    result.process = Mock()
    result.process.poll.return_value = None
    return result


class RollingTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(captured())
        self.current, self.next = worker(), worker()
        self.spawn = Mock(return_value=self.next)
        self.available = Mock(return_value=True)
        self.enterContext(patch.multiple(bridge, ACP=self.spawn, MAX_TURNS=100,
            ROLLING_LEAD=40, memory_available=self.available, QUIET_SECONDS=30,
            worker_rss_mib=Mock(return_value=200)))
        b = self.b = bridge.Bridge()
        b.acp, b.generation, b.turns, b.leases = self.current, 1, 60, 2

    def schedule(self):
        with self.b.lifecycle:
            self.b._schedule_locked()
            self.b._schedule_locked()
        if self.b.pending:
            self.b.pending.join(2)
            self.assertFalse(self.b.pending.is_alive())

    def test_handoff_only_after_last_session(self):
        b = self.b
        b.leases = 0
        with b.worker() as first:
            with b.worker() as second:
                self.schedule()
                self.spawn.assert_called_once()
                self.assertEqual(self.next.sessions, 1)
                self.assertEqual(self.next.calls, 0)
                self.assertEqual(b.opening.active, 0)
                self.assertIs(first, second)
                b.turns = 100
            self.current.stop.assert_not_called()
            self.assertIs(b.acp, self.current)
        self.current.stop.assert_called_once()
        self.assertIs(b.acp, self.next)
        self.assertFalse(self.next.speculative)
        self.assertEqual((b.generation, b.turns, b.leases), (2, 0, 0))
        self.assertFalse(b.transition)

    def test_no_capacity_or_demand(self):
        b = self.b
        b.opening.active = b.opening.limit
        self.schedule()
        b.opening.active = 0
        b.leases = 1
        self.schedule()
        b.leases, b.turns = 2, 59
        self.schedule()
        b.turns = 60
        with patch.object(bridge, "ROLLING_LEAD", 0):
            self.schedule()
        self.spawn.assert_not_called()

    def test_pressure_before_start(self):
        self.available.return_value = False
        self.schedule()
        self.spawn.assert_not_called()
        self.assertEqual(self.b.opening.active, 0)

    def test_failed_launch_falls_back_to_normal_creation(self):
        self.spawn.side_effect = OSError()
        self.schedule()
        self.assertEqual(self.b.opening.active, 0)
        self.assertIsNone(self.b.standby)
        self.spawn.side_effect = None
        self.b.turns = 100
        # Simulate an already leased final worker completing.
        self.b.acp, self.b.leases, self.b.transition = None, 0, True
        self.b._stop(self.current)
        with self.b.worker() as selected:
            self.assertIs(selected, self.next)

    def test_empty_catalog_discarded(self):
        self.next.options = {}
        self.schedule()
        self.next.stop.assert_called_once()
        self.assertIsNone(self.b.standby)

    def test_dead_candidate_discarded(self):
        self.schedule()
        self.next.process.poll.return_value = 1
        self.assertFalse(self.b._handoff("turn_limit"))
        self.next.stop.assert_called_once()

    def test_retirement_for_fault_never_promotes(self):
        self.schedule()
        self.assertFalse(self.b._handoff("rss_hard"))
        self.next.stop.assert_called_once()

    def test_idle_releases_extra_memory(self):
        self.schedule()
        self.b.leases = 0
        self.b.last_used = time.monotonic() - 16
        self.b.maintain()
        self.next.stop.assert_called_once()
        self.assertIs(self.b.acp, self.current)

    def test_late_result_cannot_replace_active_generation(self):
        entered, finish = threading.Event(), threading.Event()
        session = self.next.session

        @contextmanager
        def delayed():
            entered.set()
            finish.wait(3)
            with session() as result:
                yield result

        self.next.session = delayed
        with self.b.lifecycle:
            self.b._schedule_locked()
        pending = self.b.pending
        try:
            self.assertTrue(entered.wait(2))
            with patch.object(pending, "join") as join:
                self.assertFalse(self.b._handoff("turn_limit"))
                join.assert_called_once_with(timeout=3)
        finally:
            finish.set()
            pending.join(2)
        self.assertIsNone(self.b.standby)
        self.next.stop.assert_called_once()
        self.assertFalse(self.b.preparing)
        self.assertEqual(self.b.opening.active, 0)

    def test_pressure_after_preparation(self):
        self.schedule()
        self.available.return_value = False
        self.assertFalse(self.b._handoff("turn_limit"))
        self.next.stop.assert_called_once()
        self.assertTrue(self.next.speculative)

    def test_unconfirmed_cleanup_never_promotes(self):
        self.next.retiring.set()
        self.schedule()
        self.assertIsNone(self.b.standby)
        self.next.stop.assert_called_once()
        self.assertEqual(self.b.opening.active, 0)

    def test_opening_waiter_has_priority(self):
        self.b.opening.waiters.append(object())
        self.schedule()
        self.spawn.assert_not_called()
