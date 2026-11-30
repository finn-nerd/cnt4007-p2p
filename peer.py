# The Peer class, which is responsible for:
# - setting up server socket
# - connecting to and tracking all peer connections
# - tracking which pieces we have so far
# - tracking what we know about each neighbor

import os
import socket
import threading
import time
import struct

from connection import PeerConnection
from messages import (parse_message, Handshake, HANDSHAKE_LENGTH,
                      CHOKE, UNCHOKE, INTERESTED, NOT_INTERESTED,
                      HAVE, BITFIELD, REQUEST, PIECE)
from neighbor import NeighborState
from peer_log import PeerLog

RETRIES = 10       # how many times to try connecting to a peer
RETRY_DELAY = 1    # seconds between tries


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
        self.connect_to_peers()

    def setup_folder(self):
        os.makedirs(self.folder, exist_ok=True)

        if self.info.has_file:
            # make sure the file is actually there before we start
            path = os.path.join(self.folder, self.common.file_name)
            if not os.path.exists(path):
                raise ValueError(f"peer {self.peer_id} should have the file but {path} doesn't exist")
            size = os.path.getsize(path)
            if size != self.common.file_size:
                raise ValueError(f"{path} is {size} bytes but Common.cfg says {self.common.file_size}")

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
        # main thread just waits here until we're told to stop
        try:
            while not self.done.is_set():
                self.done.wait(1)
        except KeyboardInterrupt:
            print(f"\nPeer {self.peer_id} interrupted")
        finally:
            self.stop()

    def stop(self):
        if self.done.is_set() and self.server is None:
            return  # already stopped
        self.done.set()

        if self.server:
            try:
                self.server.close()
            except OSError:
                pass
            self.server = None

        with self.conn_lock:
            all_conns = list(self.connections.values()) + self.pending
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
        # both sides have handshaked, so start tracking this neighbor
        with self.state_lock:
            self.neighbors[conn.remote_id] = NeighborState(
                conn.remote_id, conn, self.common.num_pieces)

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

    # ---------------------------------------------------------------------
    # message handlers, one per type. each runs on that connection's reader thread.
    # ---------------------------------------------------------------------

    def on_choke(self, conn, msg):
        # TODO: log choked_by, set they_choke_us, give back requested_piece
        # so another neighbor can be asked for it
        pass

    def on_unchoke(self, conn, msg):
        # TODO: log unchoked_by, clear they_choke_us, request a random piece
        pass

    def on_request(self, conn, msg):
        # TODO: send the piece if we aren't choking this neighbor
        pass

    def on_piece(self, conn, msg):
        # TODO: save the piece, update bitfield + bytes_this_interval,
        # send 'have' to every neighbor, log it, request the next piece
        pass

    def on_bitfield(self, conn, msg):
        # TODO
        pass

    def on_have(self, conn, msg):
        # TODO
        pass

    def on_interested(self, conn, msg):
        # TODO
        pass

    def on_not_interested(self, conn, msg):
        # TODO
        pass
