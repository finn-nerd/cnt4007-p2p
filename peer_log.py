# Provides all required logging methods, use instead of logger.

import logging


def make_logger(peer_id):
    logger = logging.getLogger(f"peer_{peer_id}")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    if not logger.handlers:
        handler = logging.FileHandler(f"log_peer_{peer_id}.log", mode="w") # write to log_peer_[peerID].log in the working directory
        handler.setFormatter(logging.Formatter("[%(asctime)s]: %(message)s", "%Y-%m-%d %H:%M:%S")) # prepend [Time]:
        logger.addHandler(handler)
    return logger


class PeerLog:
    def __init__(self, peer_id):
        self.peer_id = peer_id
        self.logger = make_logger(peer_id)

    def write(self, text):
        self.logger.info(text)

    # --- TCP connection ---

    def makes_connection(self, other_id):
        self.write(f"Peer {self.peer_id} makes a connection to Peer {other_id}.")

    def connected_from(self, other_id):
        self.write(f"Peer {self.peer_id} is connected from Peer {other_id}.")

    # --- choosing neighbors ---

    def preferred_neighbors(self, ids):
        if not ids:
            return  # nobody is interested, so there's no list to log
        id_list = ", ".join(str(i) for i in ids)
        self.write(f"Peer {self.peer_id} has the preferred neighbors {id_list}.")

    def optimistic_neighbor(self, other_id):
        self.write(f"Peer {self.peer_id} has the optimistically unchoked neighbor {other_id}.")

    # --- choke / unchoke received ---

    def unchoked_by(self, other_id):
        self.write(f"Peer {self.peer_id} is unchoked by {other_id}.")

    def choked_by(self, other_id):
        self.write(f"Peer {self.peer_id} is choked by {other_id}.")

    # --- have / interested / not interested received ---

    def received_have(self, other_id, piece_index):
        self.write(f"Peer {self.peer_id} received the 'have' message from {other_id} for the piece {piece_index}.")

    def received_interested(self, other_id):
        self.write(f"Peer {self.peer_id} received the 'interested' message from {other_id}.")

    def received_not_interested(self, other_id):
        self.write(f"Peer {self.peer_id} received the 'not interested' message from {other_id}.")

    # --- downloading ---

    def downloaded_piece(self, piece_index, other_id, num_pieces):
        self.write(f"Peer {self.peer_id} has downloaded the piece {piece_index} from {other_id}. Now the number of pieces it has is {num_pieces}.")

    def download_complete(self):
        self.write(f"Peer {self.peer_id} has downloaded the complete file.")
