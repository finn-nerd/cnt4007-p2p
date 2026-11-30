# tests for choking.py, run with: python3 -m unittest test_choking -v
# uses a fake peer and fake connections so no sockets

import threading
import time
import unittest
from collections import Counter

from choking import ChokeManager
from messages import CHOKE, UNCHOKE
from neighbor import NeighborState


class FakeConn:
    def __init__(self):
        self.sent = []
        self.closed = False

    def send(self, data):
        self.sent.append(data[4])  # message type byte


class FakeLog:
    def __init__(self):
        self.lines = []

    def preferred_neighbors(self, ids):
        if ids:
            self.lines.append(("preferred", list(ids)))

    def optimistic_neighbor(self, other_id):
        self.lines.append(("optimistic", other_id))


class FakeCommon:
    def __init__(self, k, p, m):
        self.num_preferred = k
        self.unchoke_interval = p
        self.optimistic_interval = m


class FakePeer:
    def __init__(self, k=2, ids=(2, 3, 4, 5, 6), complete=False, p=5, m=15):
        self.peer_id = 1
        self.common = FakeCommon(k, p, m)
        self.log = FakeLog()
        self.state_lock = threading.RLock()
        self.done = threading.Event()
        self.complete = complete
        self.neighbors = {i: NeighborState(i, FakeConn(), 10) for i in ids}

    def has_whole_file(self):
        return self.complete

    def active_neighbors(self):
        return [n for n in self.neighbors.values() if n.is_connected()]


def setup(k=2, ids=(2, 3, 4, 5, 6), complete=False, interested=None, rates=None):
    peer = FakePeer(k, ids, complete)
    for i, n in peer.neighbors.items():
        n.they_are_interested = interested is None or i in interested
        n.bytes_this_interval = (rates or {}).get(i, 0)
    return peer, ChokeManager(peer)


def sent(peer, i):
    return peer.neighbors[i].conn.sent


def unchoked(peer):
    return {i for i, n in peer.neighbors.items() if not n.we_choke_them}


class PreferredTests(unittest.TestCase):
    def test_picks_top_k_by_rate(self):
        peer, c = setup(rates={2: 10, 3: 500, 4: 300, 5: 0, 6: 50})
        c.update_preferred()
        self.assertEqual(c.preferred, {3, 4})
        self.assertEqual(unchoked(peer), {3, 4})
        self.assertEqual(sent(peer, 3), [UNCHOKE])
        self.assertEqual(sent(peer, 2), [])

    def test_only_interested_neighbors(self):
        peer, c = setup(interested={2, 5}, rates={3: 999, 4: 999, 2: 1, 5: 1})
        c.update_preferred()
        self.assertEqual(c.preferred, {2, 5})

    def test_fewer_interested_than_k(self):
        peer, c = setup(k=3, interested={4})
        c.update_preferred()
        self.assertEqual(c.preferred, {4})

    def test_skips_disconnected(self):
        peer, c = setup(rates={3: 500, 4: 300, 5: 100})
        peer.neighbors[3].conn.closed = True
        c.update_preferred()
        self.assertEqual(c.preferred, {4, 5})
        self.assertEqual(sent(peer, 3), [])

    def test_no_repeat_unchoke_and_dropped_get_choked(self):
        peer, c = setup(rates={3: 500, 4: 300})
        c.update_preferred()
        # 3 stays on top, 6 replaces 4
        peer.neighbors[3].bytes_this_interval = 100
        peer.neighbors[6].bytes_this_interval = 90
        c.update_preferred()
        self.assertEqual(c.preferred, {3, 6})
        self.assertEqual(sent(peer, 3), [UNCHOKE])
        self.assertEqual(sent(peer, 4), [UNCHOKE, CHOKE])
        self.assertEqual(sent(peer, 6), [UNCHOKE])

    def test_counters_reset_every_round(self):
        peer, c = setup(rates={2: 5, 3: 6})
        peer.neighbors[4].conn.closed = True
        peer.neighbors[4].bytes_this_interval = 7
        c.update_preferred()
        self.assertTrue(all(n.bytes_this_interval == 0 for n in peer.neighbors.values()))

    def test_ties_broken_randomly(self):
        wins = Counter()
        for _ in range(400):
            peer, c = setup(k=1, rates={i: 7 for i in range(2, 7)})
            c.update_preferred()
            wins.update(c.preferred)
        self.assertEqual(set(wins), {2, 3, 4, 5, 6})
        self.assertTrue(all(v > 40 for v in wins.values()), wins)

    def test_tie_only_among_equal_rates(self):
        # 3 is first, 4/5/6 tie for second
        seconds = Counter()
        for _ in range(300):
            peer, c = setup(k=2, rates={3: 100, 4: 5, 5: 5, 6: 5, 2: 0})
            c.update_preferred()
            self.assertIn(3, c.preferred)
            self.assertNotIn(2, c.preferred)
            seconds.update(c.preferred - {3})
        self.assertEqual(set(seconds), {4, 5, 6})

    def test_complete_file_ignores_rates(self):
        wins = Counter()
        for _ in range(400):
            peer, c = setup(k=1, complete=True, rates={2: 10**6})
            c.update_preferred()
            wins.update(c.preferred)
        self.assertEqual(set(wins), {2, 3, 4, 5, 6})

    def test_does_not_choke_optimistic(self):
        peer, c = setup(rates={3: 500, 4: 300})
        c.update_preferred()
        c.update_optimistic()
        opt = c.optimistic
        self.assertIn(opt, {2, 5, 6})
        c.update_preferred()
        self.assertFalse(peer.neighbors[opt].we_choke_them)
        self.assertNotIn(CHOKE, sent(peer, opt))

    def test_not_interested_preferred_gets_choked_next_round(self):
        peer, c = setup(rates={3: 500, 4: 300})
        c.update_preferred()
        peer.neighbors[3].they_are_interested = False
        c.update_preferred()
        self.assertNotIn(3, c.preferred)
        self.assertTrue(peer.neighbors[3].we_choke_them)

    def test_logs_only_on_change(self):
        peer, c = setup(rates={6: 500, 3: 300})
        c.update_preferred()
        self.assertEqual(peer.log.lines, [("preferred", [3, 6])])
        # same two again so no new log line
        peer.neighbors[3].bytes_this_interval = 9
        peer.neighbors[6].bytes_this_interval = 9
        c.update_preferred()
        self.assertEqual(len(peer.log.lines), 1)

    def test_nobody_interested(self):
        peer, c = setup(interested=set())
        c.update_preferred()
        self.assertEqual(peer.log.lines, [])
        self.assertEqual(unchoked(peer), set())


class OptimisticTests(unittest.TestCase):
    def test_picks_only_choked_and_interested(self):
        for _ in range(200):
            peer, c = setup(interested={2, 3, 4, 5}, rates={2: 9, 3: 8})
            c.update_preferred()
            c.update_optimistic()
            self.assertIn(c.optimistic, {4, 5})
            self.assertEqual(sent(peer, c.optimistic), [UNCHOKE])

    def test_skips_disconnected(self):
        for _ in range(50):
            peer, c = setup(interested={4, 5})
            peer.neighbors[4].conn.closed = True
            c.update_optimistic()
            self.assertEqual(c.optimistic, 5)

    def test_old_optimistic_choked_when_replaced(self):
        peer, c = setup(interested={4, 5}, k=1)
        c.update_optimistic()
        first = c.optimistic
        c.update_optimistic()
        second = c.optimistic
        self.assertNotEqual(first, second)
        self.assertEqual(sent(peer, first), [UNCHOKE, CHOKE])
        self.assertEqual(unchoked(peer), {second})

    def test_old_optimistic_kept_if_now_preferred(self):
        peer, c = setup(interested={4, 5})
        c.update_optimistic()
        first = c.optimistic
        c.preferred = {first}
        c.update_optimistic()
        self.assertFalse(peer.neighbors[first].we_choke_them)
        self.assertEqual(sent(peer, first), [UNCHOKE])

    def test_no_candidates_keeps_current(self):
        peer, c = setup(interested={4})
        c.update_optimistic()
        self.assertEqual(c.optimistic, 4)
        c.update_optimistic()
        self.assertEqual(c.optimistic, 4)
        self.assertEqual(sent(peer, 4), [UNCHOKE])

    def test_logs_pick(self):
        peer, c = setup(interested={5})
        c.update_optimistic()
        self.assertEqual(peer.log.lines, [("optimistic", 5)])

    def test_can_be_preferred_and_optimistic(self):
        peer, c = setup(interested={4}, k=2)
        c.update_optimistic()
        c.update_preferred()
        self.assertEqual(c.preferred, {4})
        self.assertEqual(c.optimistic, 4)
        self.assertEqual(sent(peer, 4), [UNCHOKE])


class TimerTests(unittest.TestCase):
    def test_timers_fire_and_stop(self):
        peer = FakePeer(k=1, ids=(2, 3), p=0.1, m=0.25)
        for n in peer.neighbors.values():
            n.they_are_interested = True
        calls = Counter()
        c = ChokeManager(peer)
        real_pref, real_opt = c.update_preferred, c.update_optimistic
        c.update_preferred = lambda: (calls.update(["p"]), real_pref())
        c.update_optimistic = lambda: (calls.update(["m"]), real_opt())
        c.start()
        time.sleep(1.1)
        peer.done.set()
        start = time.time()
        c.stop()
        self.assertLess(time.time() - start, 0.5)
        self.assertTrue(all(not t.is_alive() for t in c.threads))
        self.assertGreaterEqual(calls["p"], 8)
        self.assertGreaterEqual(calls["m"], 3)

    def test_exception_does_not_kill_timer(self):
        peer = FakePeer(p=0.05)
        c = ChokeManager(peer)
        count = Counter()

        def boom():
            count.update(["x"])
            raise RuntimeError("test")
        c.update_preferred = boom
        import io, contextlib
        with contextlib.redirect_stderr(io.StringIO()):
            c.start()
            time.sleep(0.4)
            peer.done.set()
            c.stop()
        self.assertGreater(count["x"], 2)


class ConcurrencyTest(unittest.TestCase):
    def test_hammer_from_many_threads(self):
        # timers and handlers running at the same time, nobody should be unchoked
        # unless they're preferred or optimistic
        peer, c = setup(k=2, ids=tuple(range(2, 12)))
        stop = threading.Event()
        errors = []

        def handlers():
            import random
            while not stop.is_set():
                i = random.randint(2, 11)
                with peer.state_lock:
                    peer.neighbors[i].bytes_this_interval += random.randint(1, 100)
                    peer.neighbors[i].they_are_interested = random.random() < 0.7

        def timers():
            while not stop.is_set():
                c.update_preferred()
                c.update_optimistic()
                with peer.state_lock:
                    allowed = set(c.preferred) | {c.optimistic}
                    if not unchoked(peer) <= allowed:
                        errors.append((unchoked(peer), allowed))

        ts = [threading.Thread(target=handlers) for _ in range(4)] + [threading.Thread(target=timers)]
        for t in ts:
            t.start()
        time.sleep(1.5)
        stop.set()
        for t in ts:
            t.join()
        self.assertEqual(errors, [])
        # choke/unchoke should alternate for each neighbor
        for n in peer.neighbors.values():
            for a, b in zip(n.conn.sent, n.conn.sent[1:]):
                self.assertNotEqual(a, b)


if __name__ == "__main__":
    unittest.main()
