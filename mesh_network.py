"""UDP device discovery for Offline Mesh Messenger."""

import json
import socket
import threading
import time
import uuid

APP_ID = "OFFLINE_MESH_MESSENGER_V1"

DISCOVERY_PORT = 37020
BROADCAST_INTERVAL = 4
PEER_TIMEOUT = 18

NODE_ID = str(uuid.uuid4())

_peers = {}
_peers_lock = threading.Lock()

_started = False
_start_lock = threading.Lock()


def _get_usernames():

    from database import get_connection

    connection = get_connection()

    try:
        rows = connection.execute("""
            SELECT username
            FROM users
            ORDER BY username COLLATE NOCASE
        """).fetchall()

        names = {row["username"] for row in rows}

        # Share usernames known by directly connected peers. This lets a
        # neighboring laptop act as a relay for users on another laptop.
        with _peers_lock:
            for peer in _peers.values():
                for name in peer.get("usernames", []):
                    if isinstance(name, str) and name.strip():
                        names.add(name.strip())

        return sorted(names, key=str.casefold)

    except Exception as exc:
        print("[Mesh] Database error:", exc)
        return []

    finally:
        connection.close()


def _local_ip():

    probe = socket.socket(
        socket.AF_INET,
        socket.SOCK_DGRAM
    )

    try:
        probe.connect(("192.0.2.1", 80))
        return probe.getsockname()[0]

    except OSError:
        return "127.0.0.1"

    finally:
        probe.close()


def _broadcast_loop(http_port):

    beacon = socket.socket(
        socket.AF_INET,
        socket.SOCK_DGRAM
    )

    beacon.setsockopt(
        socket.SOL_SOCKET,
        socket.SO_BROADCAST,
        1
    )

    try:

        while True:

            packet = {
                "app": APP_ID,
                "node_id": NODE_ID,
                "host": _local_ip(),
                "port": int(http_port),
                "usernames": _get_usernames(),
                "sent_at": time.time()
            }

            try:

                beacon.sendto(
                    json.dumps(packet).encode("utf-8"),
                    ("255.255.255.255", DISCOVERY_PORT)
                )

            except OSError as exc:
                print("[Mesh] Broadcast error:", exc)

            time.sleep(BROADCAST_INTERVAL)

    finally:
        beacon.close()


def _listen_loop():

    listener = socket.socket(
        socket.AF_INET,
        socket.SOCK_DGRAM
    )

    listener.setsockopt(
        socket.SOL_SOCKET,
        socket.SO_REUSEADDR,
        1
    )

    try:

        listener.bind(("", DISCOVERY_PORT))

    except OSError as exc:

        print("[Mesh] UDP listener error:", exc)
        listener.close()
        return

    while True:

        try:

            raw, address = listener.recvfrom(8192)

            packet = json.loads(
                raw.decode("utf-8")
            )

            if not isinstance(packet, dict):
                continue

            if packet.get("app") != APP_ID:
                continue

            node_id = packet.get("node_id")

            if not isinstance(node_id, str):
                continue

            if not node_id or node_id == NODE_ID:
                continue

            host = packet.get("host") or address[0]

            port = int(packet.get("port", 5000))

            names = packet.get("usernames", [])

            if not isinstance(host, str) or not host:
                continue

            if not (1 <= port <= 65535):
                continue

            if not isinstance(names, list):
                names = []

            names = [
                name.strip()[:30]
                for name in names
                if isinstance(name, str) and name.strip()
            ]

            with _peers_lock:

                _peers[node_id] = {
                    "node_id": node_id,
                    "host": host,
                    "port": port,
                    "usernames": names,
                    "last_seen": time.time()
                }

        except (
            OSError,
            ValueError,
            TypeError,
            json.JSONDecodeError
        ):
            continue


def start_peer_discovery(port=5000):

    global _started

    with _start_lock:

        if _started:
            return

        _started = True

        threading.Thread(
            target=_listen_loop,
            daemon=True,
            name="mesh-udp-listener"
        ).start()

        threading.Thread(
            target=_broadcast_loop,
            args=(port,),
            daemon=True,
            name="mesh-udp-broadcaster"
        ).start()

        print("[Mesh] Device discovery started.")


def get_peers():

    now = time.time()

    with _peers_lock:

        expired = [
            node_id
            for node_id, peer in _peers.items()
            if now - peer["last_seen"] > PEER_TIMEOUT
        ]

        for node_id in expired:
            del _peers[node_id]

        return sorted(
            [
                {
                    "node_id": peer["node_id"],
                    "host": peer["host"],
                    "port": peer["port"],
                    "usernames": list(peer["usernames"]),
                    "last_seen_seconds": max(
                        0,
                        int(now - peer["last_seen"])
                    )
                }
                for peer in _peers.values()
            ],
            key=lambda peer: peer["host"]
        )