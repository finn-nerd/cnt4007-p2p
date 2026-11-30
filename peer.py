# The Peer class, which is responsible for:
# - setting up server socket
# - connecting to and tracking all peer connections
# - tracking which pieces we have so far
# - tracking what we know about each neighbor

import os
import random
import socket
import threading
import time
import struct

from connection import PeerConnection
from messages import (parse_message, Handshake, HANDSHAKE_LENGTH,
                      CHOKE, UNCHOKE, INTERESTED, NOT_INTERESTED,
                      HAVE, BITFIELD, REQUEST, PIECE,
                      Bitfield, Interested, NotInterested, Request, Have, Piece)
from neighbor import NeighborState
from peer_log import PeerLog
from choking import ChokeManager

RETRIES = 10       # how many times to try connecting to a peer
RETRY_DELAY = 1    # seconds between tries
CLOSE_TIMEOUT = 5  # seconds to wait on each connection when shutting down


class Peer:
    def __init__(self, peer_id, common, peers):
        self.peer_id = peer_id
        self.common = common
        self.peers = peers

        # find our own line in PeerInfo.cfg
        self.info = None
        for p in peers:
            if p.peer_id == peer_id:
                self.info = p
        if self.info is None:
            raise ValueError(f"peer {peer_id} is not in PeerInfo.cfg")

        self.folder = f"peer_{peer_id}"
        self.file_path = os.path.join(self.folder, common.file_name)
        self.log = PeerLog(peer_id) # create peer's logger

        # Single lock for all protocol state (bitfield, neighbors, etc.).
        # RLock lets a method holding it call another method that needs it.
        self.state_lock = threading.RLock()

        # True/False for each piece. if we start with the file we have all of them
        self.bitfield = [self.info.has_file] * common.num_pieces

        # peer_id -> NeighborState, added once the handshake is done.
        # Use this to send messages instead of self.connections
        self.neighbors = {}

        # connections where we know the other peer's id (only used for starting/stopping, uses conn_lock)
        self.connections = {}
        # incoming connections that haven't finished the handshake yet
        self.pending = []
        self.conn_lock = threading.Lock()

        self.server = None
        self.done = threading.Event()
        self.stopped = False  # set once stop() has run (uses conn_lock)

        # preferred + optimistic neighbor timers
        self.choker = ChokeManager(self)

        # which method handles which message type (see handle_message)
        self.handlers = {
            CHOKE: self.on_choke,
            UNCHOKE: self.on_unchoke,
            INTERESTED: self.on_interested,
            NOT_INTERESTED: self.on_not_interested,
            HAVE: self.on_have,
            BITFIELD: self.on_bitfield,
            REQUEST: self.on_request,
            PIECE: self.on_piece,
        }

    def peers_before_me(self):
        # we connect to everyone listed above us
        result = []
        for p in self.peers:
            if p.peer_id == self.peer_id:
                break
            result.append(p)
        return result

    def peers_after_me(self):
        # everyone listed below us will connect to us
        index = self.peers.index(self.info)
        return self.peers[index + 1:]

    def has_whole_file(self):
        with self.state_lock:
            return all(self.bitfield)

    def neighbor(self, conn):
        # the NeighborState for a connection. caller should hold state_lock
        return self.neighbors[conn.remote_id]

    def start(self):
        self.setup_folder()
        self.start_server()
        self.choker.start()
        self.connect_to_peers()

    def setup_folder(self):
        os.makedirs(self.folder, exist_ok=True)

        if self.info.has_file:
            # make sure the file is actually there before we start
            if not os.path.exists(self.file_path):
                raise ValueError(f"peer {self.peer_id} should have the file but {self.file_path} doesn't exist")

            # get file size and ensure its the expected file size
            size = os.path.getsize(self.file_path)
            if size != self.common.file_size:
                raise ValueError(f"{self.file_path} is {size} bytes but Common.cfg says {self.common.file_size}")
        else:
            # create file with full file size so pieces that arrive in random order can still be written to correct offset
            with open(self.file_path, "wb") as f:
                f.truncate(self.common.file_size)

    def write_piece(self, index, data):
        # write the data into the file at the specified piece
        with open(self.file_path, "r+b") as f: # read file that already exists and write bytes into it
            f.seek(index * self.common.piece_size)
            f.write(data)

    def read_piece(self, index):
        # read one piece from the file, the last one can be shorter
        with open(self.file_path, "rb") as f:
            f.seek(index * self.common.piece_size)
            return f.read(self.common.get_piece_size(index))

    def start_server(self):
        self.server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        # lets us restart right away without "address already in use"
        self.server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server.bind(("", self.info.port))
        self.server.listen(len(self.peers))

        t = threading.Thread(target=self.accept_loop, daemon=True)
        t.start()
        print(f"Peer {self.peer_id} listening on port {self.info.port}")

    def accept_loop(self):
        while not self.done.is_set():
            try:
                sock, addr = self.server.accept()
            except OSError:
                break  # server got closed, we're shutting down

            conn = PeerConnection(self, sock, None, False)
            with self.conn_lock:
                self.pending.append(conn)
            conn.start()

    def connect_to_peers(self):
        for p in self.peers_before_me():
            sock = self.try_connect(p)
            if sock is None:
                print(f"Peer {self.peer_id} couldn't connect to peer {p.peer_id} at {p.host}:{p.port}")
                continue

            conn = PeerConnection(self, sock, p.peer_id, True)
            self.add_connection(conn)
            self.log.makes_connection(p.peer_id)
            conn.start()

    def try_connect(self, p):
        # the other peer might not be listening yet so retry a few times
        for i in range(RETRIES):
            if self.done.is_set():
                return None
            try:
                return socket.create_connection((p.host, p.port), timeout=5)
            except OSError:
                time.sleep(RETRY_DELAY)
        return None

    def add_connection(self, conn):
        # call this once we know conn.remote_id
        with self.conn_lock:
            if conn in self.pending:
                self.pending.remove(conn)
            self.connections[conn.remote_id] = conn
        conn.sock.settimeout(None)  # create_connection set a timeout, we don't want it after connecting

    def run(self):
        # main thread just waits here until we're told to stop.
        # check_if_everyone_done() sets self.done when every peer has the file.
        self.check_if_everyone_done()  # only matters if we're the only peer
        graceful = True
        try:
            while not self.done.is_set():
                self.done.wait(1) # (1) lets ctrl-c still work to kill
        except KeyboardInterrupt:
            print(f"\nPeer {self.peer_id} interrupted")
            graceful = False
        finally:
            self.stop(graceful)

    def stop(self, graceful=True):
        # graceful=True: send whatever is still queued and let each neighbor close its end first.
        # graceful=False (ctrl-c, startup errors): just close.
        with self.conn_lock:
            if self.stopped:
                return
            self.stopped = True
            all_conns = list(self.connections.values()) + self.pending
        self.done.set()
        self.choker.stop()  # so nothing new gets queued while we're closing

        if self.server:
            try:
                self.server.close()
            except OSError:
                pass
            self.server = None

        if graceful:
            # every writer sends what's left in its queue, all at the same time
            for conn in all_conns:
                conn.finish_sending()
            # once a writer is done, tell that neighbor we're done sending
            for conn in all_conns:
                if conn.writer.is_alive():
                    conn.writer.join(CLOSE_TIMEOUT)
                conn.shutdown_write()
            # wait for each neighbor to close its end (our reader sees EOF).
            # (closing with unread data can make the OS reset the connection, bad)
            for conn in all_conns:
                if conn.reader.is_alive():
                    conn.reader.join(CLOSE_TIMEOUT)

        for conn in all_conns:
            conn.close()
        print(f"Peer {self.peer_id} stopped")

    # these get called by the connection's reader thread

    def on_connect(self, conn):
        # handshake: send/receive the handshake message between peers

        # initialize handshake message with peer's id
        handshake = Handshake(self.peer_id)

        # if peer connection is outgoing, send the handshake message and wait to recieve the handshake ack from other peer
        if conn.outgoing:
            conn.send(handshake.to_bytes())

            ack_msg = conn.recv_exact(HANDSHAKE_LENGTH)

            # get other peer's id from the ack message
            other_id = Handshake.from_bytes(ack_msg).peer_id

            # verify whether other_id from ack_msg is the same id as the id of the peer in the connection
            if other_id != conn.remote_id:
                raise ValueError(f"Expected neighbor id ({conn.remote_id}) does not match received neighbor id ({other_id}).")

        # otherwise, wait for a handshake message and send an ack message to other peer
        else:
            recieved_msg = conn.recv_exact(HANDSHAKE_LENGTH)

            other_id = Handshake.from_bytes(recieved_msg).peer_id

            # verify that other_id from received_msg is the same id as the id of the peer in the connection
            if other_id not in [p.peer_id for p in self.peers_after_me()]:
                raise ValueError(f"Unexpected peer ID: {other_id}")

            # set the connection's remote_id and add connection to this peer's connections
            conn.remote_id = other_id
            self.add_connection(conn)

            conn.send(handshake.to_bytes())

            self.log.connected_from(other_id)

        self.handshake_done(conn)

    def handshake_done(self, conn):
        # both sides have handshaked, so start tracking this neighbor & tell it which pieces we have.

        # adding the neighbor + queueing the bitfield both need state_lock
        # other threads only send through self.neighbors, so nothing can get queued before our bitfield
        # this means bitfield is always the first post-handshake msg
        with self.state_lock:
            self.neighbors[conn.remote_id] = NeighborState(
                conn.remote_id, conn, self.common.num_pieces)

            # a peer with no pieces is allowed to skip the bitfield (neighbors init to all false)
            if any(self.bitfield):
                conn.send(Bitfield(list(self.bitfield)).to_bytes())

    def handle_message(self, conn):
        # verify message length is non-zero/negative
        msg_len = struct.unpack(">I", conn.recv_exact(4))[0]
        if msg_len < 1:
            raise ValueError("Invalid message length.")

        # parse type and payload
        msg_type = conn.recv_exact(1)[0]
        payload = conn.recv_exact(msg_len - 1)

        # parse_message raises ValueError on an unknown type, so the lookup below is safe
        message = parse_message(msg_type, payload, self.common.num_pieces)
        self.handlers[msg_type](conn, message) # pass to handler

    def connection_closed(self, conn):
        with self.conn_lock:
            if conn in self.pending:
                self.pending.remove(conn)
            if self.connections.get(conn.remote_id) is conn:
                del self.connections[conn.remote_id]

        # the neighbor's state is kept (its bitfield counts for check_if_everyone_done),
        # but a piece we were waiting on from it will never come, so free it up
        # for another neighbor to be asked
        with self.state_lock:
            state = self.neighbors.get(conn.remote_id)
            if state is not None and state.conn is conn:
                state.requested_piece = None
                state.they_choke_us = True

                # the freed piece can now be asked for from another neighbor
                self.request_from_idle_neighbors()

    def active_neighbors(self):
        # neighbors whose connection is still open. use this (not self.neighbors)
        # when choosing who to unchoke or request from.
        # caller should hold state_lock
        return [s for s in self.neighbors.values() if s.is_connected()]

    # ---------------------------------------------------------------------
    # message handlers, one per type. each runs on that connection's reader thread.
    # ---------------------------------------------------------------------

    def on_choke(self, conn, msg):
        # log choked by neighbor
        self.log.choked_by(conn.remote_id)

        with self.state_lock:
            state = self.neighbor(conn)

            # set variable to indicate neighbor chokes self now
            state.they_choke_us = True

            # piece that was requested won't come now that self is choked by neighbor, so free it up for another neighbor
            state.requested_piece = None

            # that piece might be one an idle neighbor could give, so let them ask for it
            self.request_from_idle_neighbors()

    def on_unchoke(self, conn, msg):
        # log that neighbor unchokes self, edit variables as such, and request random piece from neighbor
        self.log.unchoked_by(conn.remote_id)
        with self.state_lock:
            state = self.neighbor(conn)
            state.they_choke_us = False
            self.request_random_piece(state)

    def on_request(self, conn, msg):
        index = msg.piece_index
        if index >= self.common.num_pieces:
            raise ValueError(f"peer {conn.remote_id} requested piece {index}, but there are only {self.common.num_pieces}")

        # if we choked them after they sent this, just ignore it (spec says to expect this)
        with self.state_lock:
            if self.neighbor(conn).we_choke_them or not self.bitfield[index]:
                return

        # read outside the lock so a slow read doesn't hold up the other connections
        data = self.read_piece(index)

        # check again, the choke timer might have run while we were reading
        with self.state_lock:
            if self.neighbor(conn).we_choke_them:
                return
            conn.send(Piece(index, data).to_bytes())

    def on_piece(self, conn, msg):
        # handles what to do when neighbor sends a piece
        index = msg.piece_index
        data = msg.data

        # ensure index is valid and piece is correct size
        if index >= self.common.num_pieces:
            raise ValueError(f"peer {conn.remote_id} sent piece {index}, but there are only {self.common.num_pieces}")
        if len(data) != self.common.get_piece_size(index):
            raise ValueError(f"peer {conn.remote_id} sent {len(data)} bytes for piece {index}, expected {self.common.get_piece_size(index)}")

        # check whether self already has this piece
        with self.state_lock:
            is_new = not self.bitfield[index]

        # if this is a new piece, write piece into file outside lock since writes are slow and don't want to delay other connections
        if is_new:
            self.write_piece(index, data)

        with self.state_lock:
            state = self.neighbor(conn)

            # if this piece is what was requested, set requested_piece to None since received piece now
            if state.requested_piece == index:
                state.requested_piece = None

            # ensure piece is not logged/announced twice
            if is_new and self.bitfield[index]:
                is_new = False

            if is_new:
                self.bitfield[index] = True
                state.bytes_this_interval += len(data)

                # let neighbors know of this piece self received
                for s in self.active_neighbors():
                    s.conn.send(Have(index).to_bytes())

                # log that piece was downloaded/received
                self.log.downloaded_piece(index, conn.remote_id, sum(self.bitfield))
                if all(self.bitfield):
                    self.log.download_complete()

        # send 'not interested' to neighbors with nothing left for us and check if every peer is done
        if is_new:
            self.after_piece_downloaded()

        # request another piece from neighbor if its not choking self and has something self needs
        with self.state_lock:
            self.request_random_piece(state)

    def on_bitfield(self, conn, msg):
        # the neighbor told us every piece it has (only sent right after the handshake)
        with self.state_lock:
            state = self.neighbor(conn)
            state.bitfield = msg.bitfield
            # always answer bitfields with 'interested' or 'not_interested'
            self.update_interest(state, always_send=True)
            self.check_if_everyone_done()

    def on_have(self, conn, msg):
        # the neighbor just got one more piece
        index = msg.piece_index
        if index >= self.common.num_pieces:
            # bad index means the neighbor is broken. ValueError closes the connection
            raise ValueError(f"peer {conn.remote_id} sent 'have' for piece {index}, but there are only {self.common.num_pieces}")

        self.log.received_have(conn.remote_id, index)
        with self.state_lock:
            state = self.neighbor(conn)
            state.bitfield[index] = True
            # a new piece can only make us more interested, so this only ever
            # sends 'interested' (and only if we weren't already)
            self.update_interest(state)
            # if this neighbor is already unchoking self but self was idle (it had nothing self needed before), it won't send another unchoke, so ask it for a piece now
            self.request_random_piece(state)
            # this might have been the last piece anyone was missing
            self.check_if_everyone_done()

    def on_interested(self, conn, msg):
        # the neighbor wants pieces from us. used when picking who to unchoke
        self.log.received_interested(conn.remote_id)
        with self.state_lock:
            self.neighbor(conn).they_are_interested = True

    def on_not_interested(self, conn, msg):
        # the neighbor doesn't need anything from us (right now)
        self.log.received_not_interested(conn.remote_id)
        with self.state_lock:
            self.neighbor(conn).they_are_interested = False

    # ---------------------------------------------------------------------
    # interest and completion helpers
    # ---------------------------------------------------------------------

    def wants_something_from(self, state):
        # True if the neighbor has at least one piece we don't.
        # caller should hold state_lock
        for we_have, they_have in zip(self.bitfield, state.bitfield):
            if they_have and not we_have:
                return True
        return False

    def update_interest(self, state, always_send=False):
        # Work out if we're interested in this neighbor and tell it when that changes.
        # Don't repeat the same message every time, except after a bitfield.
        # caller should hold state_lock
        interested = self.wants_something_from(state)
        if interested == state.we_are_interested and not always_send:
            return

        state.we_are_interested = interested
        if interested:
            state.conn.send(Interested().to_bytes())
        else:
            state.conn.send(NotInterested().to_bytes())

    def request_random_piece(self, state):
        # caller should hold state_lock
        # if neighbor chokes self or requested piece was already requested to this same neighbor, return
        if state.they_choke_us or state.requested_piece is not None:
            return

        # get set of pieces already requested
        already_requested = set()
        for s in self.neighbors.values():
            if s.requested_piece is not None:
                already_requested.add(s.requested_piece)

        # get possible pieces to request that neighbor has, self doesn't have yet, and haven't been requested yet
        candidates = []
        for i in range(self.common.num_pieces):
            if state.bitfield[i] and not self.bitfield[i] and i not in already_requested:
                candidates.append(i)

        if not candidates:
            return

        # from candidates, choose piece randomly (as specified in specs)
        index = random.choice(candidates)
        state.requested_piece = index
        state.conn.send(Request(index).to_bytes())

    def request_from_idle_neighbors(self):
        # after a piece is freed (choke/disconnect), let idle unchoking neighbors request it
        for s in self.active_neighbors():
            self.request_random_piece(s)

    def after_piece_downloaded(self):
        # Call this after saving a new piece, updating self.bitfield, and sending 'have' to everyone (from on_piece).
        # Now that we have one more piece, some neighbors might not have anything we need anymore, so send them 'not interested'.
        with self.state_lock:
            for state in self.neighbors.values():
                if state.we_are_interested:
                    self.update_interest(state)
            self.check_if_everyone_done()

    def check_if_everyone_done(self):
        # We stop once every peer in PeerInfo.cfg has the whole file (not just this peer).
        # Must have met every othe peer to know what they 'have'.
        # Neighbors are never removed from self.neighbors (even when conn closes) so a peer that finished and left still counts.
        with self.state_lock:
            if self.done.is_set():
                return
            if not all(self.bitfield):
                return
            if len(self.neighbors) < len(self.peers) - 1:
                return  # some peers haven't connected yet
            for state in self.neighbors.values():
                if not state.has_whole_file():
                    return

            # Only set the flag here. This usually runs on a reader thread,
            # and stop() waits for reader threads to finish, so stop() has
            # to be called from the main thread (run() notices the flag).
            print(f"Peer {self.peer_id}: every peer has the whole file, shutting down")
            self.done.set()
