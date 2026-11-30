# Picks preferred neighbors every p seconds.
# Everyone else stays choked.

import random
import threading
import traceback

from messages import Choke, Unchoke

STOP_TIMEOUT = 2


class ChokeManager:
    def __init__(self, peer):
        self.peer = peer
        self.k = peer.common.num_preferred

        self.preferred = set()

        self.threads = []

    def start(self):
        timers = [
            (self.peer.common.unchoke_interval, self.update_preferred, "preferred"),
        ]
        for interval, job, name in timers:
            t = threading.Thread(target=self.run_every, args=(interval, job),
                                 name=f"{name}-timer", daemon=True)
            self.threads.append(t)
            t.start()

    def run_every(self, interval, job):
        # wait() returns True as soon as done is set so we stop right away on shutdown
        while not self.peer.done.wait(interval):
            try:
                job()
            except Exception:
                traceback.print_exc()

    def stop(self):
        for t in self.threads:
            if t is not threading.current_thread():
                t.join(STOP_TIMEOUT)

    def update_preferred(self):
        with self.peer.state_lock:
            active = self.peer.active_neighbors()
            candidates = [n for n in active if n.they_are_interested]

            # shuffle then sort, sort is stable so ties end up random.
            # if we have the whole file the spec says just pick randomly
            random.shuffle(candidates)
            if not self.peer.has_whole_file():
                candidates.sort(key=lambda n: n.bytes_this_interval, reverse=True)

            new_preferred = {n.peer_id for n in candidates[:self.k]}

            for n in active:
                if n.peer_id in new_preferred:
                    if n.we_choke_them:
                        self.unchoke(n)
                elif not n.we_choke_them:
                    self.choke(n)

            for n in self.peer.neighbors.values():
                n.bytes_this_interval = 0

            changed = new_preferred != self.preferred
            self.preferred = new_preferred

        if changed:
            self.peer.log.preferred_neighbors(sorted(new_preferred))

    # only call these while holding state_lock
    def choke(self, n):
        n.we_choke_them = True
        n.conn.send(Choke().to_bytes())

    def unchoke(self, n):
        n.we_choke_them = False
        n.conn.send(Unchoke().to_bytes())
