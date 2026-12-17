"""Reliable store-carry-forward relay worker for Offline-First Mesh Messenger.

Messages are retained locally until TTL expires or an end-to-end receipt
returns to the origin. Per-peer attempts let a node forward to newly discovered
neighbors even after it has already forwarded to another neighbor.
"""
import json
import os
import threading
import time
import urllib.request
import urllib.error

from database import get_connection
from mesh_network import NODE_ID, get_peers

MESH_SECRET = os.environ.get("MESH_SHARED_SECRET", "offline-mesh-demo-change-me")
RELAY_INTERVAL = 3
REQUEST_TIMEOUT = 4
RETRY_AFTER = 12
MAX_HOPS = 8

_relay_thread = None
_relay_running = False


def _post(peer, endpoint, payload):
    host, port = peer.get("host"), peer.get("port")
    if not host or not port:
        return False
    request = urllib.request.Request(
        f"http://{host}:{port}{endpoint}",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json", "X-Mesh-Secret": MESH_SECRET},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=REQUEST_TIMEOUT) as response:
            result = json.loads(response.read().decode("utf-8"))
            return response.status == 200 and result.get("success") is True
    except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, OSError, ValueError):
        return False


def send_to_peer(peer, payload):
    return _post(peer, "/api/mesh/receive", payload)


def _attempt_allowed(connection, table, item_id, peer_id, now):
    row = connection.execute(
        f"SELECT last_attempt FROM {table} WHERE message_id=? AND peer_node_id=?",
        (item_id, peer_id)
    ).fetchone()
    return row is None or now - float(row["last_attempt"]) >= RETRY_AFTER


def _record_attempt(connection, table, item_id, peer_id, now):
    connection.execute(
        f"""INSERT INTO {table}(message_id, peer_node_id, last_attempt)
            VALUES (?, ?, ?)
            ON CONFLICT(message_id, peer_node_id)
            DO UPDATE SET last_attempt=excluded.last_attempt""",
        (item_id, peer_id, now)
    )


def _decode_path(raw):
    try:
        value = json.loads(raw or "[]")
        return [str(node)[:80] for node in value if isinstance(node, str)][:17] if isinstance(value, list) else []
    except (TypeError, ValueError):
        return []


def _relay_messages(peers):
    connection = get_connection()
    try:
        # Expire messages that have no remaining forwarding budget.
        connection.execute("""
            UPDATE messages SET status='expired'
            WHERE status IN ('pending','stored','forwarded')
              AND COALESCE(ttl,0) <= 0
        """)
        rows = connection.execute("""
            SELECT message_id, sender, receiver, message, created_at,
                   ttl, hop_count, origin_node, last_hop_node, route_path
            FROM messages
            WHERE status IN ('pending','stored','forwarded')
              AND COALESCE(ttl,0) > 0
            ORDER BY id ASC LIMIT 200
        """).fetchall()
        messages = [dict(row) for row in rows]
    finally:
        connection.close()

    for item in messages:
        previous_hop = item.get("last_hop_node")
        visited_nodes = set(_decode_path(item.get("route_path")))
        visited_nodes.add(NODE_ID)
        for peer in peers:
            peer_id = peer.get("node_id")
            # Never send a message back to a node already on its route.
            if not peer_id or peer_id in visited_nodes or peer_id == previous_hop:
                continue
            now = time.time()
            connection = get_connection()
            try:
                if not _attempt_allowed(connection, "message_forward_attempts",
                                        item["message_id"], peer_id, now):
                    continue
                _record_attempt(connection, "message_forward_attempts",
                                item["message_id"], peer_id, now)
                connection.commit()
            finally:
                connection.close()

            payload = {
                "message_id": item["message_id"],
                "sender": item["sender"],
                "receiver": item["receiver"],
                "message": item["message"],
                "created_at": item.get("created_at"),
                "ttl": max(0, int(item.get("ttl") or 0) - 1),
                "hop_count": int(item.get("hop_count") or 0) + 1,
                "origin_node": item.get("origin_node") or NODE_ID,
                "route_path": _decode_path(item.get("route_path")),
                "sender_node_id": NODE_ID,
            }
            if send_to_peer(peer, payload):
                connection = get_connection()
                try:
                    connection.execute("""
                        UPDATE messages
                        SET status=CASE WHEN status='delivered' THEN status ELSE 'forwarded' END,
                            forwarded=1
                        WHERE message_id=?
                    """, (item["message_id"],))
                    connection.commit()
                finally:
                    connection.close()


def _relay_receipts(peers):
    connection = get_connection()
    try:
        rows = connection.execute("""
            SELECT message_id, origin_node, ttl, hop_count, last_hop_node, route_path
            FROM delivery_receipts WHERE ttl > 0
            ORDER BY created_at ASC LIMIT 200
        """).fetchall()
        receipts = [dict(row) for row in rows]
    finally:
        connection.close()

    for receipt in receipts:
        # The origin has already consumed this receipt.
        if receipt["origin_node"] == NODE_ID:
            continue
        visited_nodes = set(_decode_path(receipt.get("route_path")))
        visited_nodes.add(NODE_ID)
        for peer in peers:
            peer_id = peer.get("node_id")
            if not peer_id or peer_id in visited_nodes or peer_id == receipt.get("last_hop_node"):
                continue
            now = time.time()
            connection = get_connection()
            try:
                if not _attempt_allowed(connection, "receipt_forward_attempts",
                                        receipt["message_id"], peer_id, now):
                    continue
                _record_attempt(connection, "receipt_forward_attempts",
                                receipt["message_id"], peer_id, now)
                connection.commit()
            finally:
                connection.close()
            payload = {
                "message_id": receipt["message_id"],
                "origin_node": receipt["origin_node"],
                "ttl": max(0, int(receipt["ttl"]) - 1),
                "hop_count": int(receipt["hop_count"]) + 1,
                "sender_node_id": NODE_ID,
                "route_path": _decode_path(receipt.get("route_path")) + [NODE_ID],
            }
            _post(peer, "/api/mesh/receipt", payload)


def relay_once():
    peers = get_peers()
    # Run expiration even when no peers are currently visible.
    _relay_messages(peers)
    _relay_receipts(peers)


def relay_loop():
    global _relay_running
    while _relay_running:
        try:
            relay_once()
        except Exception as error:
            print("[Mesh relay]", error)
        time.sleep(RELAY_INTERVAL)


def start_relay_worker():
    global _relay_thread, _relay_running
    if _relay_thread and _relay_thread.is_alive():
        return
    _relay_running = True
    _relay_thread = threading.Thread(
        target=relay_loop, daemon=True, name="MeshRelayWorker"
    )
    _relay_thread.start()
    print("[Mesh] Store-carry-forward relay worker started.")


def stop_relay_worker():
    global _relay_running
    _relay_running = False
