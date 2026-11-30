#!/bin/sh
# Runs inside each container. Usage: run_peer.sh <peerID>
# /src     = the project folder (read only)
# /project = this peer's working directory (docker/out/<peerID> on the host)
# /data    = shared folder holding the file to distribute (docker/data on the host)
set -eu
id="$1"

cd /project
cp /src/*.py .
cp /src/docker/Common.cfg /src/docker/PeerInfo.cfg .

file=$(awk '$1 == "FileName" { print $2 }' Common.cfg)
size=$(awk '$1 == "FileSize" { print $2 }' Common.cfg)
has_file=$(awk -v id="$id" '$1 == id { print $4 }' PeerInfo.cfg)

# start from an empty peer folder so files from an earlier run don't count
rm -rf "/project/peer_$id"
mkdir "/project/peer_$id"

# peers that start with the file need it in their folder before starting
if [ "$has_file" = "1" ]; then
    if [ ! -f "/data/$file" ]; then
        echo "no /data/$file, making a random $size byte file"
        head -c "$size" /dev/urandom > "/data/$file"
    fi
    cp "/data/$file" "/project/peer_$id/$file"
fi

exec python3 peerProcess.py "$id"
