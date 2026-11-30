# Everything a peer tracks about one of its neighbors.
# Stored in Peer.neighbors, a dict keyed by peer_id.

# Note: shared between threads, so must hold Peer.state_lock to read or change.


class NeighborState:
    def __init__(self, peer_id, conn, num_pieces):
        self.peer_id = peer_id
        self.conn = conn  # peer's connection to this neighbor

        # which pieces the neighbor has
        self.bitfield = [False] * num_pieces

        self.they_are_interested = False # they want our pieces
        self.we_are_interested = False  # we want theirs

        self.we_choke_them = True # we don't send them pieces
        self.they_choke_us = True # they won't send to us

        # piece index we asked this neighbor for and are still waiting on (or None)
        self.requested_piece = None

        # bytes we got from this neighbor since we last set preferred neighbors
        self.bytes_this_interval = 0

    def is_connected(self):
        return not self.conn.closed

    def has_whole_file(self):
        return all(self.bitfield)

    def __repr__(self):
        return f"Neighbor({self.peer_id}, {sum(self.bitfield)} pieces)"
