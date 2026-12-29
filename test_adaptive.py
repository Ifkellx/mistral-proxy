"""Deterministic controller and lifecycle tests, no account or network."""
import time
import unittest
from unittest.mock import patch

from test_empty_retry import bridge, captured
from test_lifecycle import worker


class AdaptiveTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(captured())
        self.enterContext(patch.multiple(bridge, ADAPTIVE=True, MAX_ACTIVE=12,
                                        ROLLING_LEAD=60, MAX_TURNS=100))
        self.b = bridge.Bridge()
        self.b.prep_times.append(9.4)

    def rate(self, per_second):
        for i in range(33):
            lead = self.b._lead_locked(i / per_second)
        return lead

    def test_vps_reference(self):
        self.assertEqual(self.rate(5), 59)

    def test_slow_and_fast_caps(self):
        self.assertEqual(self.rate(1), 12)
        self.b.completions.clear()
        self.assertEqual(self.rate(15), 60)

    def test_fixed_and_disabled(self):
        with patch.object(bridge, 'ADAPTIVE', False):
            self.assertEqual(self.rate(5), 60)
        with patch.object(bridge, 'ROLLING_LEAD', 0):
            self.assertEqual(self.rate(5), 0)
        self.assertFalse(self.b.completions)

    def test_generation_change(self):
        self.rate(2)
        self.b._reset_memory()
        self.assertEqual(list(self.b.prep_times), [9.4])
        self.assertFalse(self.b.completions)
        self.assertEqual(self.b._lead_locked(0), 60)

    def test_gap_resets_and_bursts_use_fallback(self):
        self.rate(2)
        self.assertEqual(self.b._lead_locked(22), 60)
        self.assertEqual(len(self.b.completions), 1)
        for _ in range(40):
            self.assertEqual(self.b._lead_locked(22), 60)
        self.assertEqual(len(self.b.completions), 33)

    def test_old_sample_expires(self):
        self.b.prep_times.extend([1] * 5)
        self.assertEqual(self.rate(5), 12)

    def test_memory_guard_can_only_strengthen(self):
        b = self.b
        b.acp, b.leases, b.turns = worker(), 2, 40
        b.prep_rss.append(350.7)
        with patch.object(bridge, 'memory_available', return_value=False) as check, patch.object(bridge, 'ACP') as spawn:
            with b.lifecycle:
                b._schedule_locked()
            b.pending.join(2)
            check.assert_called_once_with(479)
            spawn.assert_not_called()
            self.assertEqual(b.opening.active, 0)

    def test_adaptive_idle_release(self):
        b = self.b
        b.acp, b.standby = worker(), worker()
        spare = b.standby
        b.last_used = time.monotonic() - 6
        with patch.object(bridge, 'worker_rss_mib', return_value=190):
            b.maintain()
        spare.stop.assert_called_once()
        b.acp.stop.assert_not_called()

    def test_only_successful_first_session_seeds_forecast(self):
        b = self.b
        b.prep_times.clear()
        w = worker()
        with patch.object(bridge, 'ACP', return_value=w):
            for _ in range(2):
                with bridge.ExitStack() as stack:
                    b._open(stack)
        self.assertEqual(len(b.prep_times), 1)
