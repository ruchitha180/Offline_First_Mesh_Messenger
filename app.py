import json
import os
import threading
import urllib.error
import urllib.request
import uuid
import webbrowser

from functools import wraps

from flask import (
    Flask, abort, jsonify, redirect,
    render_template, render_template_string, request, session, url_for
)

from database import create_table, get_connection
from mesh_network import NODE_ID, get_peers, start_peer_discovery
import mesh_relay
from mesh_relay import start_relay_worker
from alert_relay import start_alert_relay_worker


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

APP_HOST = "0.0.0.0"
APP_PORT = int(os.environ.get("PORT", "5000"))

MESH_SECRET = os.environ.get(
    "MESH_SHARED_SECRET",
    "offline-mesh-demo-change-me"
)

app = Flask(__name__)

app.secret_key = os.environ.get(
    "FLASK_SECRET_KEY",
    "change-this-secret-for-your-project"
)

app.config["MAX_CONTENT_LENGTH"] = 32 * 1024


# --------------------------------------------------
# DATABASE INITIALIZATION
# --------------------------------------------------

create_table()

# Emergency alert storage. Kept separate from ordinary chat messages.
def create_alert_table():
    connection = get_connection()
    try:
        connection.execute("""
            CREATE TABLE IF NOT EXISTS alerts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                alert_id TEXT NOT NULL UNIQUE,
                sender TEXT NOT NULL,
                title TEXT NOT NULL,
                message TEXT NOT NULL,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                ttl INTEGER NOT NULL DEFAULT 8,
                hop_count INTEGER NOT NULL DEFAULT 0,
                forwarded INTEGER NOT NULL DEFAULT 0,
                origin_node TEXT,
                last_hop_node TEXT,
                route_path TEXT NOT NULL DEFAULT '[]'
            )
        """)
        alert_columns = {row[1] for row in connection.execute("PRAGMA table_info(alerts)").fetchall()}
        if "route_path" not in alert_columns:
            connection.execute("ALTER TABLE alerts ADD COLUMN route_path TEXT NOT NULL DEFAULT '[]'")
        connection.execute("""
            CREATE INDEX IF NOT EXISTS idx_alerts_relay
            ON alerts(forwarded, ttl, id)
        """)
        connection.execute("""
            CREATE TABLE IF NOT EXISTS alert_forward_attempts (
                alert_id TEXT NOT NULL,
                peer_node_id TEXT NOT NULL,
                last_attempt REAL NOT NULL,
                PRIMARY KEY (alert_id, peer_node_id)
            )
        """)
        connection.commit()
    finally:
        connection.close()

create_alert_table()


# --------------------------------------------------
# LOGIN SECURITY
# --------------------------------------------------

def login_required(view_function):

    @wraps(view_function)
    def wrapped_view(*args, **kwargs):

        if "username" not in session:
            return redirect(url_for("login"))

        return view_function(*args, **kwargs)

    return wrapped_view


# --------------------------------------------------
# USER MANAGEMENT
# --------------------------------------------------

def get_all_users():

    connection = get_connection()

    try:
        rows = connection.execute("""
            SELECT username
            FROM users
            ORDER BY username COLLATE NOCASE
        """).fetchall()

        return [row["username"] for row in rows]

    finally:
        connection.close()


def find_peer_for_user(username):

    wanted = username.casefold()

    for peer in get_peers():

        names = peer.get("usernames", [])

        for name in names:
            if isinstance(name, str) and name.casefold() == wanted:
                return peer

    return None


def get_available_users(current_user):

    names = {}

    # Local users
    for name in get_all_users():

        if name.casefold() != current_user.casefold():
            names[name.casefold()] = name

    # Users announced by nearby devices
    for peer in get_peers():

        for name in peer.get("usernames", []):

            if (
                isinstance(name, str)
                and name.strip()
                and name.casefold() != current_user.casefold()
            ):
                names[name.casefold()] = name.strip()

    # IMPORTANT:
    # Return dictionaries, not strings.
    # Supports both person.username and person['username'].
    return [
        {"username": name}
        for name in sorted(names.values(), key=str.casefold)
    ]


# --------------------------------------------------
# SEND MESSAGE TO ANOTHER LAPTOP
# --------------------------------------------------

def send_to_peer(peer, payload):

    url = (
        f"http://{peer['host']}:"
        f"{peer['port']}/api/mesh/receive"
    )

    request_data = json.dumps(payload).encode("utf-8")

    outgoing = urllib.request.Request(
        url,
        data=request_data,
        headers={
            "Content-Type": "application/json",
            "X-Mesh-Secret": MESH_SECRET
        },
        method="POST"
    )

    try:

        with urllib.request.urlopen(outgoing, timeout=4) as response:

            if response.status != 200:
                return False

            result = json.loads(
                response.read().decode("utf-8")
            )

            return result.get("success") is True

    except (
        urllib.error.URLError,
        TimeoutError,
        OSError,
        ValueError
    ):
        return False


# --------------------------------------------------
# PENDING MESSAGE DELIVERY
# --------------------------------------------------

def deliver_pending(username):
    """Compatibility hook; the background relay worker handles remote delivery."""
    return 0


# --------------------------------------------------
# CONVERSATION HISTORY
# --------------------------------------------------

def get_conversation(current_user, other_user, limit=200):

    connection = get_connection()

    try:

        rows = connection.execute("""
            SELECT
                sender,
                receiver,
                message,
                created_at,
                status,
                message_id,
                ttl,
                hop_count,
                origin_node,
                route_path
            FROM (
                SELECT
                    id,
                    sender,
                    receiver,
                    message,
                    created_at,
                    status,
                    message_id,
                    ttl,
                    hop_count,
                    origin_node,
                    route_path
                FROM messages
                WHERE
                    (sender = ? AND receiver = ?)
                    OR
                    (sender = ? AND receiver = ?)
                ORDER BY id DESC
                LIMIT ?
            )
            ORDER BY id ASC
        """, (
            current_user,
            other_user,
            other_user,
            current_user,
            limit
        )).fetchall()

        items = []
        for row in rows:
            item = dict(row)
            try:
                path_nodes = json.loads(item.get("route_path") or "[]")
                if not isinstance(path_nodes, list):
                    path_nodes = []
            except (TypeError, ValueError):
                path_nodes = []
            item["route_nodes"] = [
                str(node)[:8] for node in path_nodes if isinstance(node, str)
            ]
            items.append(item)
        return items

    finally:
        connection.close()


# --------------------------------------------------
# HOME / REGISTRATION
# --------------------------------------------------

@app.route("/", methods=["GET", "POST"])
def home():

    if "username" in session:
        return redirect(url_for("chat"))

    message = None

    if request.method == "POST":

        username = request.form.get(
            "username", ""
        ).strip()

        if not username:
            message = "Please enter a username."

        elif len(username) > 30:
            message = "Username must be 30 characters or fewer."

        else:

            connection = get_connection()

            try:

                connection.execute("""
                    INSERT INTO users (username)
                    VALUES (?)
                """, (username,))

                connection.commit()

                session.clear()
                session["username"] = username

                return redirect(url_for("chat"))

            except Exception as exc:

                if "UNIQUE constraint failed" in str(exc):
                    message = "That username already exists. Please log in."
                else:
                    app.logger.exception("Registration failed")
                    message = "Registration failed. Please try again."

            finally:
                connection.close()

    return render_template(
        "index.html",
        message=message,
        message_type="error"
    )


# Compatibility route:
# templates/login.html links to url_for('index').
# The registration page is handled by home(), so expose the same
# view under the endpoint "index" as well.
app.add_url_rule(
    "/register",
    endpoint="index",
    view_func=home,
    methods=["GET", "POST"]
)


# --------------------------------------------------
# LOGIN
# --------------------------------------------------

@app.route("/login", methods=["GET", "POST"])
def login():

    if "username" in session:
        return redirect(url_for("chat"))

    message = None

    if request.method == "POST":

        username = request.form.get(
            "username", ""
        ).strip()

        connection = get_connection()

        try:

            user = connection.execute("""
                SELECT username
                FROM users
                WHERE username = ? COLLATE NOCASE
            """, (username,)).fetchone()

        finally:
            connection.close()

        if user:

            session.clear()
            session["username"] = user["username"]

            return redirect(url_for("chat"))

        message = "Username not found. Please register first."

    return render_template(
        "login.html",
        message=message
    )


# --------------------------------------------------
# CHAT PAGE
# --------------------------------------------------

@app.route("/chat", methods=["GET", "POST"])
@login_required
def chat():

    current_user = session["username"]

    if request.method == "POST":

        receiver_input = request.form.get(
            "receiver", ""
        ).strip()

        message_text = request.form.get(
            "message", ""
        ).strip()

        if not receiver_input or not message_text:
            return redirect(url_for("chat"))

        if len(message_text) > 2000:
            return redirect(url_for(
                "chat",
                user=receiver_input,
                error="long"
            ))

        if receiver_input.casefold() == current_user.casefold():
            return redirect(url_for("chat", error="self"))

        peer = find_peer_for_user(receiver_input)

        connection = get_connection()

        try:

            local_user = connection.execute("""
                SELECT username
                FROM users
                WHERE username = ? COLLATE NOCASE
            """, (receiver_input,)).fetchone()

        finally:
            connection.close()

        if peer:

            receiver = next(
                (
                    name for name in peer["usernames"]
                    if name.casefold() == receiver_input.casefold()
                ),
                receiver_input
            )

            initial_status = "pending"

        elif local_user:

            receiver = local_user["username"]
            initial_status = "delivered"

        else:

            return redirect(url_for("chat", error="unknown"))

        message_id = str(uuid.uuid4())

        connection = get_connection()

        try:

            connection.execute("""
                INSERT INTO messages (
                    message_id,
                    sender,
                    receiver,
                    message,
                    created_at,
                    status,
                    ttl,
                    hop_count,
                    forwarded,
                    origin_node,
                    last_hop_node,
                    route_path
                )
                VALUES (
                    ?, ?, ?, ?, CURRENT_TIMESTAMP, ?, 8, 0, 0, ?, NULL, ?
                )
            """, (
                message_id,
                current_user,
                receiver,
                message_text,
                initial_status,
                NODE_ID,
                json.dumps([NODE_ID])
            ))

            connection.commit()

        finally:
            connection.close()

        if initial_status == "pending":
            deliver_pending(current_user)

        return redirect(url_for("chat", user=receiver))

    # Attempt delivery whenever chat is opened
    deliver_pending(current_user)

    users = get_available_users(current_user)

    requested_user = request.args.get(
        "user", ""
    ).strip()

    # Extract username strings for selection
    user_names = [
        item["username"] for item in users
    ]

    selected_user = next(
        (
            name for name in user_names
            if name.casefold() == requested_user.casefold()
        ),
        user_names[0] if user_names else ""
    )

    messages = (
        get_conversation(current_user, selected_user)
        if selected_user else []
    )

    error_message = {
        "long": "Please keep messages under 2,000 characters.",
        "self": "You cannot send messages to yourself.",
        "unknown": (
            "This user is not currently available. "
            "Wait for their device to appear under Nearby mesh devices."
        )
    }.get(request.args.get("error"))

    return render_template(
        "chat.html",
        username=current_user,
        users=users,
        selected_user=selected_user,
        messages=messages,
        error_message=error_message
    )


# --------------------------------------------------
# NETWORK STATUS API
# --------------------------------------------------

@app.route("/api/mesh/status")
@login_required
def api_mesh_status():
    connection = get_connection()
    try:
        counts = connection.execute("""
            SELECT status, COUNT(*) AS total
            FROM messages GROUP BY status
        """).fetchall()
        total = connection.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
    finally:
        connection.close()
    peers = get_peers()
    relay_thread = getattr(mesh_relay, "_relay_thread", None)
    return jsonify({
        "node_id": NODE_ID,
        "username": session["username"],
        "peer_count": len(peers),
        "relay_running": bool(relay_thread and relay_thread.is_alive()),
        "total_messages": total,
        "status_counts": {row["status"]: row["total"] for row in counts},
        "peers": peers
    })


# --------------------------------------------------
# LOCAL RELAY QUEUE API
# --------------------------------------------------

@app.route("/api/mesh/queue")
@login_required
def api_mesh_queue():
    connection = get_connection()
    try:
        rows = connection.execute("""
            SELECT message_id, sender, receiver, status, ttl, hop_count,
                   route_path, created_at
            FROM messages
            WHERE sender != ? AND receiver != ?
            ORDER BY id DESC LIMIT 30
        """, (session["username"], session["username"])).fetchall()
        items = []
        for row in rows:
            item = dict(row)
            try:
                route = json.loads(item.get("route_path") or "[]")
                if not isinstance(route, list):
                    route = []
            except (TypeError, ValueError):
                route = []
            item["route_nodes"] = [str(node)[:8] for node in route if isinstance(node, str)]
            items.append(item)
        return jsonify({"messages": items})
    finally:
        connection.close()


# --------------------------------------------------
# EMERGENCY ALERT APIs
# --------------------------------------------------

@app.route("/api/alerts/latest")
@login_required
def api_alerts_latest():
    connection = get_connection()
    try:
        row = connection.execute("SELECT COALESCE(MAX(id), 0) AS latest_id FROM alerts").fetchone()
        return jsonify({"latest_id": row["latest_id"]})
    finally:
        connection.close()


@app.route("/api/alerts")
@login_required
def api_alerts():
    try:
        after_id = max(0, int(request.args.get("after", "0")))
    except ValueError:
        return jsonify({"alerts": []}), 400

    connection = get_connection()
    try:
        rows = connection.execute("""
            SELECT id, alert_id, sender, title, message, created_at
            FROM alerts
            WHERE id > ? AND sender != ?
            ORDER BY id ASC LIMIT 50
        """, (after_id, session["username"])).fetchall()
        return jsonify({"alerts": [dict(row) for row in rows]})
    finally:
        connection.close()

# --------------------------------------------------
# EMERGENCY ALERT HISTORY API
# --------------------------------------------------

@app.route("/api/alerts/history")
@login_required
def api_alerts_history():

    connection = get_connection()

    try:
        rows = connection.execute("""
            SELECT
                id,
                alert_id,
                sender,
                title,
                message,
                created_at,
                hop_count
            FROM alerts
            ORDER BY id DESC
            LIMIT 100
        """).fetchall()

        alert_history = []

        for row in rows:
            item = dict(row)

            if item["sender"].casefold() == session["username"].casefold():
                item["direction"] = "Sent"
            else:
                item["direction"] = "Received"

            alert_history.append(item)

        return jsonify({
            "success": True,
            "alerts": alert_history
        })

    except Exception as error:
        app.logger.exception("Alert history error")

        return jsonify({
            "success": False,
            "error": "Unable to load alert history"
        }), 500

    finally:
        connection.close()



@app.route("/api/alerts/send", methods=["POST"])
@login_required
def send_emergency_alert():
    data = request.get_json(silent=True) or {}
    title = str(data.get("title", "EMERGENCY ALERT")).strip()[:80]
    message_text = str(data.get("message", "")).strip()[:300]
    if not message_text:
        return jsonify({"success": False, "error": "Please enter an alert message."}), 400

    alert_id = str(uuid.uuid4())
    connection = get_connection()
    try:
        connection.execute("""
            INSERT INTO alerts (
                alert_id, sender, title, message, created_at,
                ttl, hop_count, forwarded, origin_node, last_hop_node, route_path
            ) VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP, 8, 0, 0, ?, ?, ?)
        """, (alert_id, session["username"], title, message_text, NODE_ID, NODE_ID, json.dumps([NODE_ID])))
        connection.commit()
    finally:
        connection.close()

    return jsonify({"success": True, "alert_id": alert_id})


@app.route("/api/mesh/alerts/receive", methods=["POST"])
def receive_mesh_alert():
    if request.headers.get("X-Mesh-Secret") != MESH_SECRET:
        abort(403)

    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify({"success": False, "error": "Invalid JSON alert"}), 400

    alert_id = data.get("alert_id")
    sender = data.get("sender")
    title = data.get("title")
    message_text = data.get("message")
    sender_node_id = data.get("sender_node_id")
    if not all(isinstance(v, str) and v.strip() for v in (alert_id, sender, title, message_text, sender_node_id)):
        return jsonify({"success": False, "error": "Required alert fields are missing"}), 400
    if len(alert_id) > 100 or len(sender) > 30 or len(title) > 80 or len(message_text) > 300:
        return jsonify({"success": False, "error": "Alert is too long"}), 400
    try:
        ttl = max(0, min(int(data.get("ttl", 8)), 8))
        hop_count = max(0, min(int(data.get("hop_count", 1)), 8))
    except (TypeError, ValueError):
        return jsonify({"success": False, "error": "Invalid relay metadata"}), 400

    incoming_path = data.get("route_path", [])
    if not isinstance(incoming_path, list):
        incoming_path = []
    incoming_path = [str(node)[:80] for node in incoming_path if isinstance(node, str)][:16]
    if NODE_ID not in incoming_path:
        incoming_path.append(NODE_ID)

    connection = get_connection()
    try:
        connection.execute("""
            INSERT OR IGNORE INTO alerts (
                alert_id, sender, title, message, created_at,
                ttl, hop_count, forwarded, origin_node, last_hop_node, route_path
            ) VALUES (?, ?, ?, ?, COALESCE(?, CURRENT_TIMESTAMP), ?, ?, 0, ?, ?, ?)
        """, (
            alert_id, sender, title, message_text, data.get("created_at"),
            ttl, hop_count, data.get("origin_node") or sender_node_id, sender_node_id,
            json.dumps(incoming_path[:17])
        ))
        connection.commit()
        return jsonify({"success": True})
    finally:
        connection.close()


# --------------------------------------------------
# RECEIVE MESSAGE FROM ANOTHER LAPTOP
# --------------------------------------------------

@app.route("/api/mesh/receive", methods=["POST"])
def receive_mesh_message():

    if request.headers.get("X-Mesh-Secret") != MESH_SECRET:
        abort(403)

    data = request.get_json(silent=True)

    if not isinstance(data, dict):
        return jsonify({
            "success": False,
            "error": "Invalid JSON message"
        }), 400

    message_id = data.get("message_id")
    sender = data.get("sender")
    receiver = data.get("receiver")
    message_text = data.get("message")
    created_at = data.get("created_at") or None
    sender_node_id = data.get("sender_node_id")

    values = (message_id, sender, receiver, message_text)
    if not all(isinstance(value, str) and value.strip() for value in values):
        return jsonify({"success": False, "error": "Required fields are missing"}), 400

    if len(message_id) > 100 or len(sender) > 30 or len(receiver) > 30 or len(message_text) > 2000:
        return jsonify({"success": False, "error": "Invalid message length"}), 400

    try:
        ttl = max(0, min(int(data.get("ttl", 8)), 8))
        hop_count = max(0, min(int(data.get("hop_count", 1)), 8))
    except (TypeError, ValueError):
        return jsonify({"success": False, "error": "Invalid relay metadata"}), 400

    incoming_path = data.get("route_path", [])
    if not isinstance(incoming_path, list):
        incoming_path = []
    incoming_path = [str(node)[:80] for node in incoming_path[:16] if isinstance(node, str)]
    if not incoming_path or incoming_path[-1] != NODE_ID:
        incoming_path.append(NODE_ID)
    route_path_json = json.dumps(incoming_path[:17])

    connection = get_connection()
    try:
        existing = connection.execute(
            "SELECT status FROM messages WHERE message_id = ?",
            (message_id,)
        ).fetchone()

        recipient = connection.execute("""
            SELECT username FROM users
            WHERE username = ? COLLATE NOCASE
        """, (receiver,)).fetchone()

        # If a message was previously stored on this relay and the final
        # recipient has since registered on this node, promote it to delivered
        # and create the end-to-end receipt instead of discarding the duplicate.
        if existing:
            if recipient is not None:
                connection.execute("""
                    UPDATE messages SET status='delivered', forwarded=1
                    WHERE message_id=?
                """, (message_id,))
                connection.execute("""
                    INSERT OR IGNORE INTO delivery_receipts
                    (message_id, origin_node, ttl, hop_count, last_hop_node, route_path)
                    VALUES (?, ?, 8, 0, ?, ?)
                """, (message_id, data.get("origin_node") or sender_node_id, NODE_ID, json.dumps([NODE_ID])))
                connection.commit()
                return jsonify({
                    "success": True, "message_id": message_id,
                    "status": "delivered", "duplicate": True
                }), 200
            return jsonify({
                "success": True,
                "message_id": message_id,
                "status": existing["status"],
                "duplicate": True
            }), 200

        # A node that is not the final recipient stores the message and
        # lets its relay worker carry it toward another neighboring node.
        if recipient is not None:
            stored_receiver = recipient["username"]
            local_status = "delivered"
            forwarded = 1
        else:
            stored_receiver = receiver
            local_status = "stored"
            forwarded = 0

        connection.execute("""
            INSERT OR IGNORE INTO messages (
                message_id, sender, receiver, message, created_at, status,
                ttl, hop_count, forwarded, origin_node, last_hop_node, route_path
            ) VALUES (?, ?, ?, ?, COALESCE(?, CURRENT_TIMESTAMP), ?, ?, ?, ?, ?, ?, ?)
        """, (
            message_id, sender, stored_receiver, message_text, created_at,
            local_status, ttl, hop_count, forwarded,
            data.get("origin_node") or sender_node_id, sender_node_id, route_path_json
        ))
        # A destination creates an end-to-end delivery receipt. Intermediate
        # nodes only store and relay the message.
        if recipient is not None:
            connection.execute("""
                INSERT OR IGNORE INTO delivery_receipts
                (message_id, origin_node, ttl, hop_count, last_hop_node, route_path)
                VALUES (?, ?, 8, 0, ?, ?)
            """, (message_id, data.get("origin_node") or sender_node_id, NODE_ID, json.dumps([NODE_ID])))
        connection.commit()

        return jsonify({
            "success": True,
            "message_id": message_id,
            "status": local_status
        }), 200
    finally:
        connection.close()



# --------------------------------------------------
# DELIVERY RECEIPT RELAY
# --------------------------------------------------

@app.route("/api/mesh/receipt", methods=["POST"])
def receive_delivery_receipt():
    if request.headers.get("X-Mesh-Secret") != MESH_SECRET:
        abort(403)
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify({"success": False, "error": "Invalid receipt"}), 400
    message_id = data.get("message_id")
    origin_node = data.get("origin_node")
    sender_node_id = data.get("sender_node_id")
    if not all(isinstance(v, str) and v.strip() for v in (message_id, origin_node, sender_node_id)):
        return jsonify({"success": False, "error": "Missing receipt fields"}), 400
    try:
        ttl = max(0, min(int(data.get("ttl", 8)), 8))
        hops = max(0, min(int(data.get("hop_count", 1)), 8))
    except (TypeError, ValueError):
        return jsonify({"success": False, "error": "Invalid receipt metadata"}), 400

    incoming_path = data.get("route_path", [])
    if not isinstance(incoming_path, list):
        incoming_path = []
    incoming_path = [str(node)[:80] for node in incoming_path if isinstance(node, str)][:16]
    if NODE_ID not in incoming_path:
        incoming_path.append(NODE_ID)
    route_path_json = json.dumps(incoming_path[:17])

    connection = get_connection()
    try:
        if origin_node == NODE_ID:
            connection.execute("""
                UPDATE messages SET status='delivered'
                WHERE message_id=?
            """, (message_id,))
            connection.execute("DELETE FROM delivery_receipts WHERE message_id=?", (message_id,))
        else:
            connection.execute("""
                INSERT INTO delivery_receipts
                (message_id, origin_node, ttl, hop_count, last_hop_node, route_path)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(message_id) DO UPDATE SET
                    ttl=MAX(delivery_receipts.ttl, excluded.ttl),
                    hop_count=MIN(delivery_receipts.hop_count, excluded.hop_count),
                    last_hop_node=excluded.last_hop_node,
                    route_path=excluded.route_path
            """, (message_id, origin_node, ttl, hops, sender_node_id, route_path_json))
        connection.commit()
    finally:
        connection.close()
    return jsonify({"success": True})


# --------------------------------------------------
# GLOBAL INCOMING MESSAGE NOTIFICATIONS
# --------------------------------------------------

@app.route("/api/messages/latest")
@login_required
def api_messages_latest():
    connection = get_connection()
    try:
        row = connection.execute(
            "SELECT COALESCE(MAX(id),0) AS latest_id FROM messages WHERE receiver=?",
            (session["username"],)
        ).fetchone()
        return jsonify({"latest_id": row["latest_id"]})
    finally:
        connection.close()


@app.route("/api/messages/incoming")
@login_required
def api_messages_incoming():
    try:
        after_id = max(0, int(request.args.get("after", "0")))
    except ValueError:
        return jsonify({"messages": []}), 400
    connection = get_connection()
    try:
        rows = connection.execute("""
            SELECT id, message_id, sender, message, created_at
            FROM messages
            WHERE id > ? AND receiver = ? AND sender != ?
            ORDER BY id ASC LIMIT 50
        """, (after_id, session["username"], session["username"])).fetchall()
        return jsonify({"messages": [dict(row) for row in rows]})
    finally:
        connection.close()


# --------------------------------------------------
# MESSAGE REFRESH API
# --------------------------------------------------

@app.route("/api/messages")
@login_required
def api_messages():

    current_user = session["username"]

    other_user = request.args.get(
        "user", ""
    ).strip()

    if not other_user or len(other_user) > 30:
        return jsonify([])

    deliver_pending(current_user)

    return jsonify(
        get_conversation(current_user, other_user)
    )


# --------------------------------------------------
# NEARBY DEVICES API
# --------------------------------------------------

@app.route("/api/mesh/peers")
@login_required
def api_mesh_peers():

    deliver_pending(session["username"])

    return jsonify({
        "peers": get_peers()
    })



# --------------------------------------------------
# LOCAL NETWORK / RELAY DIAGNOSTICS
# --------------------------------------------------

@app.route("/diagnostics")
@login_required
def diagnostics():
    """Show local node, peer discovery, relay worker and message queue status."""
    connection = get_connection()
    try:
        status_rows = connection.execute(
            "SELECT COALESCE(status, 'unknown') AS status, COUNT(*) AS total FROM messages GROUP BY COALESCE(status, 'unknown') ORDER BY status"
        ).fetchall()
        recent_rows = connection.execute(
            "SELECT sender, receiver, status, ttl, hop_count, forwarded, created_at FROM messages ORDER BY id DESC LIMIT 20"
        ).fetchall()
        total_messages = connection.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
    finally:
        connection.close()

    peers = get_peers()
    relay_thread = getattr(mesh_relay, "_relay_thread", None)
    relay_alive = bool(relay_thread and relay_thread.is_alive())

    page = r'''<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Messenger Diagnostics</title>
<style>
body{font-family:Arial,sans-serif;background:#f3f6f8;color:#17212b;margin:0;padding:22px}
main{max-width:1000px;margin:auto}.card{background:white;border-radius:12px;padding:18px;margin:14px 0;box-shadow:0 2px 10px #0001}
h1{margin-bottom:5px}.muted{color:#667085;font-size:14px}.pill{display:inline-block;padding:5px 9px;border-radius:20px;background:#e8f5ee;color:#176b3a;font-size:13px}
.warn{background:#fff3df;color:#875400}table{width:100%;border-collapse:collapse;font-size:14px}th,td{text-align:left;padding:9px;border-bottom:1px solid #e8edf1;overflow-wrap:anywhere}code{overflow-wrap:anywhere}
a{color:#0874bd}.scroll{overflow-x:auto}
</style></head><body><main>
<h1>Network &amp; Relay Diagnostics</h1><p class="muted">Local diagnostics only. This page does not prove end-to-end delivery to another device.</p>
<div class="card"><h2>Local device</h2><p><b>Node ID:</b> <code>{{ node_id }}</code></p><p><b>Logged in as:</b> {{ username }}</p><p><b>Flask server:</b> <span class="pill">Running</span></p><p><b>Relay worker:</b> {% if relay_alive %}<span class="pill">Running</span>{% else %}<span class="pill warn">Not running</span>{% endif %}</p></div>
<div class="card"><h2>Nearby devices</h2><p><b>Discovered peers:</b> {{ peers|length }}</p>{% if peers %}<div class="scroll"><table><tr><th>Device address</th><th>Port</th><th>Announced users</th><th>Last seen (seconds)</th></tr>{% for peer in peers %}<tr><td>{{ peer.host }}</td><td>{{ peer.port }}</td><td>{{ peer.usernames|join(', ') }}</td><td>{{ peer.last_seen_seconds }}</td></tr>{% endfor %}</table></div>{% else %}<p class="muted">No other mesh devices have been discovered. This is normal when only one laptop is running.</p>{% endif %}</div>
<div class="card"><h2>Local message database</h2><p><b>Total messages stored:</b> {{ total_messages }}</p><div class="scroll"><table><tr><th>Status</th><th>Count</th></tr>{% for row in statuses %}<tr><td>{{ row.status }}</td><td>{{ row.total }}</td></tr>{% endfor %}</table></div></div>
<div class="card"><h2>Latest message records</h2><div class="scroll"><table><tr><th>Sender</th><th>Receiver</th><th>Status</th><th>TTL</th><th>Hops</th><th>Forwarded</th><th>Created</th></tr>{% for row in recent %}<tr><td>{{ row.sender }}</td><td>{{ row.receiver }}</td><td>{{ row.status }}</td><td>{{ row.ttl }}</td><td>{{ row.hop_count }}</td><td>{{ row.forwarded }}</td><td>{{ row.created_at }}</td></tr>{% endfor %}</table></div></div>
<p><a href="{{ url_for('chat') }}">Return to chat</a> · <a href="{{ url_for('logout') }}">Logout</a> · <a href="/diagnostics">Refresh diagnostics</a></p>
</main></body></html>'''
    return render_template_string(page, node_id=NODE_ID, username=session["username"], relay_alive=relay_alive, peers=peers, statuses=[dict(row) for row in status_rows], recent=[dict(row) for row in recent_rows], total_messages=total_messages)


# --------------------------------------------------
# LOGOUT
# --------------------------------------------------

@app.route("/logout")
def logout():

    session.clear()

    return redirect(url_for("login"))


# --------------------------------------------------
# AUTOMATIC BROWSER OPENING
# --------------------------------------------------

def _open_browser():

    try:
        webbrowser.open_new(
            f"http://127.0.0.1:{APP_PORT}"
        )

    except Exception as exc:
        print("[Browser] Open manually:", exc)


# --------------------------------------------------
# START APPLICATION
# --------------------------------------------------

if __name__ == "__main__":

    start_peer_discovery(port=APP_PORT)
    start_relay_worker()
    start_alert_relay_worker()

    threading.Timer(
        1.2,
        _open_browser
    ).start()

    print("\n======================================")
    print("OFFLINE MESH MESSENGER")
    print("======================================")
    print(f"Local URL: http://127.0.0.1:{APP_PORT}")
    print(f"LAN URL: http://<laptop-ip>:{APP_PORT}")
    print("UDP discovery port: 37020")
    print("Keep this terminal open while using the app.")
    print("======================================\n")

    app.run(
        host=APP_HOST,
        port=APP_PORT,
        debug=False,
        use_reloader=False,
        threaded=True
    )