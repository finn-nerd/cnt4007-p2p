# CNT4007 P2P File Sharing

A BitTorrent-like P2P file sharing program written in Python 3.

## Team
- Sivan Pushpagiri
- Sara Lin
- Finn Walker

## Running

1. Edit `Common.cfg` and `PeerInfo.cfg`. Peers are started in the order listed in
   `PeerInfo.cfg`; each peer connects to every peer listed before it.
2. For each peer with `hasFile = 1`, place the file named in `Common.cfg` at
   `peer_<peerID>/<FileName>`.
3. Start each peer in its own terminal (or on its own machine):

```
python3 peerProcess.py 1001
python3 peerProcess.py 1002
...
```

Each peer writes its log to `log_peer_<peerID>.log`.

### Running with Docker (6 isolated peers)

Each peer runs in its own `python:3.11-slim` container with its own hostname,
IP and files, using `docker/Common.cfg` (20 MB file, 16384-byte pieces) and
`docker/PeerInfo.cfg` (peer 1001 starts with the file).

1. Optional: put the file to share at `docker/data/<FileName>` and set
   `FileName`/`FileSize` in `docker/Common.cfg` to match. If it's missing, a
   random file of `FileSize` bytes is created there.
2. Run `docker compose up`. Peers start in `PeerInfo.cfg` order, and each
   container exits once every peer has the whole file.
3. Each peer's log and `peer_<ID>/` folder are in `docker/out/<ID>/`.
4. Clean up with `docker compose down`.

## Layout

| File | Purpose |
| --- | --- |
| `peerProcess.py` | Entry point; parses the peer ID and starts the peer |
| `config.py` | Parses and validates `Common.cfg` and `PeerInfo.cfg` |
| `peer.py` | Peer process: server socket, outgoing connections, shared state |
| `connection.py` | One TCP connection to a neighbor (reader + writer threads) |
| `messages.py` | Message types and parsing to/from bytes |
| `neighbor.py` | What a peer knows about one neighbor (bitfield, interest, choking) |
| `peer_log.py` | Every log line the spec requires, in one place |
| `choking.py` | Preferred and optimistic neighbor timers (sends choke/unchoke) |
| `test_choking.py` | Tests for choking, run with `python3 -m unittest test_choking` |

## Implementation Conventions

- All protocol state (`Peer.bitfield` and everything in `Peer.neighbors`) is
  guarded by the single `Peer.state_lock`.
- Each message type has one handler, `Peer.on_<type>(conn, msg)`.
- Write log lines through `self.log.<method>()` (see `peer_log.py`) to ensure correct wording.
- Send protocol messages through `self.neighbors[...]`, not `self.connections`.
- Neighbors stay in `Peer.neighbors` after they disconnect. When choosing who
  to unchoke or request from, use `Peer.active_neighbors()`.
- Don't do file reads/writes while holding `state_lock`; it blocks every
  connection. Do the I/O first, then take the lock to update state.
- Call `Peer.after_piece_downloaded()` from `on_piece` after saving a piece,
  updating `self.bitfield`, and sending `have` to everyone.
