"""Local, non-network checks for the Offline-First Mesh Messenger.

Run from the project folder with:
    python verify_project.py
This script uses a temporary SQLite database and does not modify messenger.db.
It does not replace real multi-laptop testing.
"""
import os
import sqlite3
import tempfile

import database
from mesh_relay import _decode_path


def main():
    original_path = database.DATABASE_PATH
    fd, temp_path = tempfile.mkstemp(prefix="mesh_verify_", suffix=".db")
    os.close(fd)
    try:
        database.DATABASE_PATH = temp_path
        database.create_table()
        database.create_table()  # migration must be safe to run more than once

        conn = database.get_connection()
        try:
            tables = {
                row[0] for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
            required = {
                "users", "messages", "message_forward_attempts",
                "delivery_receipts", "receipt_forward_attempts"
            }
            missing = required - tables
            assert not missing, f"Missing database tables: {sorted(missing)}"

            receipt_columns = {
                row[1] for row in conn.execute(
                    "PRAGMA table_info(delivery_receipts)"
                ).fetchall()
            }
            assert "route_path" in receipt_columns, "Receipt route_path migration missing"

            conn.execute(
                "INSERT INTO messages(message_id,sender,receiver,message,status,ttl,route_path) "
                "VALUES('verify-1','A','B','test','pending',8,'[\"node-A\"]')"
            )
            conn.commit()
            try:
                conn.execute(
                    "INSERT INTO messages(message_id,sender,receiver,message) "
                    "VALUES('verify-1','A','B','duplicate')"
                )
                raise AssertionError("Duplicate message ID was accepted")
            except sqlite3.IntegrityError:
                pass

            assert _decode_path('["node-A", "node-B"]') == ["node-A", "node-B"]
            assert _decode_path("not-json") == []
            print("PASS: database creation and repeat migration")
            print("PASS: required relay and receipt tables")
            print("PASS: delivery receipt route-path migration")
            print("PASS: duplicate message ID protection")
            print("PASS: route-path parsing")
            print("NOTE: real UDP discovery, TCP relay, browser alerts and multi-hop delivery")
            print("      must still be tested on the actual laptops.")
        finally:
            conn.close()
    finally:
        database.DATABASE_PATH = original_path
        try:
            os.remove(temp_path)
        except OSError:
            pass


if __name__ == "__main__":
    main()
