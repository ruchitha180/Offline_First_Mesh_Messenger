"""SQLite storage and safe schema migration for Offline-First Mesh Messenger."""

import os
import sqlite3

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATABASE_PATH = os.path.join(BASE_DIR, "messenger.db")


def get_connection():
    connection = sqlite3.connect(DATABASE_PATH, timeout=15)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA busy_timeout = 15000")
    connection.execute("PRAGMA foreign_keys = ON")
    return connection


def get_columns(connection, table_name):
    rows = connection.execute(
        f"PRAGMA table_info({table_name})"
    ).fetchall()
    return {row["name"] for row in rows}


def create_table():
    """Create tables and safely add new columns without deleting existing data."""

    connection = get_connection()

    try:
        connection.execute("PRAGMA journal_mode = WAL")

        # Users table
        connection.execute("""
            CREATE TABLE IF NOT EXISTS users (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                username TEXT NOT NULL UNIQUE
            )
        """)

        # Messages table
        connection.execute("""
            CREATE TABLE IF NOT EXISTS messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                sender TEXT NOT NULL,
                receiver TEXT NOT NULL,
                message TEXT NOT NULL,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
        """)

        columns = get_columns(connection, "messages")

        # Add columns used by earlier project versions when missing.
        migrations = {
            "created_at": "TEXT",
            "message_id": "TEXT",
            "status": "TEXT DEFAULT 'delivered'",
            "ttl": "INTEGER NOT NULL DEFAULT 8",
            "hop_count": "INTEGER NOT NULL DEFAULT 0",
            "forwarded": "INTEGER NOT NULL DEFAULT 0",
            "origin_node": "TEXT",
            "last_hop_node": "TEXT",
            "route_path": "TEXT DEFAULT '[]'",
        }

        for column_name, column_definition in migrations.items():
            if column_name not in columns:
                connection.execute(
                    f"ALTER TABLE messages ADD COLUMN "
                    f"{column_name} {column_definition}"
                )

        columns = get_columns(connection, "messages")

        # Preserve old timestamps where possible.
        if "timestamp" in columns:
            connection.execute("""
                UPDATE messages
                SET created_at = COALESCE(
                    NULLIF(created_at, ''),
                    CAST(timestamp AS TEXT),
                    CURRENT_TIMESTAMP
                )
                WHERE created_at IS NULL OR created_at = ''
            """)
        else:
            connection.execute("""
                UPDATE messages
                SET created_at = CURRENT_TIMESTAMP
                WHERE created_at IS NULL OR created_at = ''
            """)

        # Repair missing status values.
        connection.execute("""
            UPDATE messages
            SET status = 'delivered'
            WHERE status IS NULL OR TRIM(status) = ''
        """)

        # Give older messages a unique ID.
        rows = connection.execute("""
            SELECT id
            FROM messages
            WHERE message_id IS NULL OR TRIM(message_id) = ''
        """).fetchall()

        for row in rows:
            connection.execute(
                "UPDATE messages SET message_id = ? WHERE id = ?",
                (f"legacy-{row['id']}", row["id"])
            )

        # Repair missing relay values.
        connection.execute("""
            UPDATE messages
            SET ttl = 8
            WHERE ttl IS NULL OR ttl < 0
        """)

        connection.execute("""
            UPDATE messages
            SET hop_count = 0
            WHERE hop_count IS NULL OR hop_count < 0
        """)

        connection.execute("""
            UPDATE messages
            SET forwarded = 0
            WHERE forwarded IS NULL
        """)

        # Indexes for faster conversation and relay searches.
        connection.execute("""
            CREATE INDEX IF NOT EXISTS idx_messages_conversation
            ON messages(sender, receiver, id)
        """)

        connection.execute("""
            CREATE INDEX IF NOT EXISTS idx_messages_pending
            ON messages(status, forwarded, ttl)
        """)

        # Prevent the same message from being stored twice.
        connection.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS idx_messages_message_id
            ON messages(message_id)
            WHERE message_id IS NOT NULL
        """)


        # Per-peer forwarding attempts allow a node to forward to peers
        # discovered later, instead of permanently stopping after one relay.
        connection.execute("""
            CREATE TABLE IF NOT EXISTS message_forward_attempts (
                message_id TEXT NOT NULL,
                peer_node_id TEXT NOT NULL,
                last_attempt REAL NOT NULL,
                PRIMARY KEY (message_id, peer_node_id)
            )
        """)
        connection.execute("""
            CREATE TABLE IF NOT EXISTS delivery_receipts (
                message_id TEXT PRIMARY KEY,
                origin_node TEXT NOT NULL,
                ttl INTEGER NOT NULL DEFAULT 8,
                hop_count INTEGER NOT NULL DEFAULT 0,
                last_hop_node TEXT,
                route_path TEXT NOT NULL DEFAULT '[]',
                created_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
        """)
        receipt_columns = get_columns(connection, "delivery_receipts")
        if "route_path" not in receipt_columns:
            connection.execute(
                "ALTER TABLE delivery_receipts ADD COLUMN route_path TEXT NOT NULL DEFAULT '[]'"
            )
        connection.execute("""
            CREATE TABLE IF NOT EXISTS receipt_forward_attempts (
                message_id TEXT NOT NULL,
                peer_node_id TEXT NOT NULL,
                last_attempt REAL NOT NULL,
                PRIMARY KEY (message_id, peer_node_id)
            )
        """)

        connection.commit()

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()