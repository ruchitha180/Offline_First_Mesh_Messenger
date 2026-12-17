"""Store-carry-forward relay for nearby emergency alerts."""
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
_running = False
_thread = None


def _send_alert(peer, payload):
    host, port = peer.get("host"), peer.get("port")
    if not host or not port:
        return False
    request = urllib.request.Request(
        f"http://{host}:{port}/api/mesh/alerts/receive",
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


def relay_once():
    peers = get_peers()
    conn = get_connection()
    try:
        conn.execute("UPDATE alerts SET ttl=0 WHERE ttl<0")
        rows = conn.execute("""
            SELECT alert_id, sender, title, message, created_at, ttl,
                   hop_count, origin_node, last_hop_node, route_path
            FROM alerts WHERE COALESCE(ttl,0)>0
            ORDER BY id ASC LIMIT 100
        """).fetchall()
        alerts = [dict(row) for row in rows]
    finally:
        conn.close()

    for alert in alerts:
        try:
            visited = set(json.loads(alert.get("route_path") or "[]"))
        except (TypeError, ValueError):
            visited = set()
        visited.add(NODE_ID)
        for peer in peers:
            peer_id = peer.get("node_id")
            if not peer_id or peer_id in visited or peer_id == alert.get("last_hop_node"):
                continue
            now = time.time()
            conn = get_connection()
            try:
                previous = conn.execute("""
                    SELECT last_attempt FROM alert_forward_attempts
                    WHERE alert_id=? AND peer_node_id=?
                """, (alert["alert_id"], peer_id)).fetchone()
                if previous and now - float(previous["last_attempt"]) < RETRY_AFTER:
                    continue
                conn.execute("""
                    INSERT INTO alert_forward_attempts(alert_id,peer_node_id,last_attempt)
                    VALUES(?,?,?)
                    ON CONFLICT(alert_id,peer_node_id)
                    DO UPDATE SET last_attempt=excluded.last_attempt
                """, (alert["alert_id"], peer_id, now))
                conn.commit()
            finally:
                conn.close()

            payload = {
                "alert_id": alert["alert_id"],
                "sender": alert["sender"],
                "title": alert["title"],
                "message": alert["message"],
                "created_at": alert["created_at"],
                "ttl": max(0, int(alert["ttl"]) - 1),
                "hop_count": int(alert["hop_count"] or 0) + 1,
                "origin_node": alert.get("origin_node") or NODE_ID,
                "sender_node_id": NODE_ID,
                "route_path": (
                    json.loads(alert.get("route_path") or "[]")
                    if NODE_ID in json.loads(alert.get("route_path") or "[]")
                    else json.loads(alert.get("route_path") or "[]") + [NODE_ID]
                ),
            }
            if _send_alert(peer, payload):
                conn = get_connection()
                try:
                    conn.execute("UPDATE alerts SET forwarded=1 WHERE alert_id=?",
                                 (alert["alert_id"],))
                    conn.commit()
                finally:
                    conn.close()


def _loop():
    while _running:
        try:
            relay_once()
        except Exception as exc:
            print("[Alert relay]", exc)
        time.sleep(RELAY_INTERVAL)


def start_alert_relay_worker():
    global _running, _thread
    if _thread and _thread.is_alive():
        return
    _running = True
    _thread = threading.Thread(target=_loop, daemon=True, name="MeshAlertRelay")
    _thread.start()
    print("[Mesh] Emergency alert relay worker started.")
