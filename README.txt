OFFLINE-FIRST MESH MESSENGER
Computer Networks Mini Project
Disaster Zones using Store-Carry-Forward

PROJECT IDEA
Communicate -> Store -> Carry -> Forward

This Python/Flask prototype lets participating laptops exchange messages and
emergency alerts over a local wireless network. A device can act as sender,
receiver and relay. When the final recipient is not reachable, a neighboring
node stores the message and forwards it when another peer becomes available.

SYNOPSIS FEATURES IMPLEMENTED
- Python-based messaging application and web dashboard.
- UDP broadcast peer discovery.
- HTTP/TCP message exchange between discovered peers.
- Sender, receiver and relay-node roles.
- SQLite persistent message and alert storage.
- Store-carry-forward relay queue.
- Multi-hop forwarding with hop count, TTL and a visible route path.
- Duplicate-message protection using unique message IDs.
- End-to-end delivery receipts relayed back toward the origin.
- Emergency SOS broadcast and alert history.
- In-app incoming-message and emergency-alert pop-ups.
- Optional browser desktop notifications (browser permission required).
- Dashboard showing node state, nearby peers, topology, local relay queue,
  message status, message ID, destination, route path, TTL and hop count.
- Network diagnostics page.

REQUIREMENTS
- Windows 10/11 or another OS that supports Python.
- Python 3.10 or newer recommended.
- Wi-Fi/LAN connectivity between participating laptops.
- Internet is NOT required after Python and Flask are installed.
- For the current prototype, all laptops must be connected to the same local
  Wi-Fi/LAN segment. The Wi-Fi router/access point may have no Internet access.

RUN ON WINDOWS
1. Extract this ZIP to a normal folder (not inside another ZIP).
2. Open the folder.
3. Keep the included messenger.db file. It contains your existing project data.
4. Double-click run_app.bat.
5. Wait for Flask to start. The browser should open automatically.
6. If it does not open, visit http://127.0.0.1:5000.
7. Register or log in with a username.

TWO-LAPTOP TEST
1. Connect both laptops to the same Wi-Fi network.
2. Start the application on both laptops.
3. Allow Python through Windows Defender Firewall on Private networks.
4. Wait up to 10-20 seconds for UDP discovery.
5. Register different usernames on each laptop.
6. Select the other discovered user and send a message.
7. Reply from the second laptop.
8. Open Network diagnostics to inspect peers and message records.

THREE- / FOUR-LAPTOP STORE-CARRY-FORWARD DEMONSTRATION
1. Start the app on laptops A, B and C (and optionally D).
2. Make sure A can discover B. Make sure B can discover C.
3. Register the destination user on C.
4. Send a message from A to the user on C while C is temporarily not reachable
   or while A has no direct route to C.
5. B should accept and store the message, then forward it when C is discovered.
6. C stores the message and creates a delivery receipt.
7. The receipt travels back through available peers; A changes to Delivered
   when the receipt reaches the origin node.
8. Inspect TTL, hop count, status and the diagnostics page.

MESSAGE STATUS MEANINGS
- Pending: created locally and waiting for a usable relay opportunity.
- Stored: accepted and saved by an intermediate relay node.
- Forwarded: accepted by at least one neighboring node; not proof of final
  delivery.
- Delivered: the destination accepted the message and an end-to-end receipt
  returned to the origin.
- Expired: the forwarding TTL was exhausted before delivery.

NETWORK PORTS
- TCP 5000: Flask application and peer-to-peer message/alert exchange.
- UDP 37020: automatic peer discovery broadcasts.

If devices do not discover one another, check that they are on the same
subnet, allow Python through the Private network firewall, and ensure UDP
37020 and TCP 5000 are not blocked. Some guest Wi-Fi networks enable client
isolation and prevent device-to-device communication.

DATA SAFETY AND PER-LAPTOP DATABASES
- The ZIP includes the messenger.db file from your uploaded project, copied
  byte-for-byte. Your original users and message history are retained.
- Keep a separate backup of this database before first launch; startup adds
  the new route/receipt/relay tables and route-path column without deleting
  existing users or messages.
- Each laptop must have its OWN local messenger.db. Do not use the same
  populated database on every laptop for a store-carry-forward demonstration.
  A relay laptop must not already contain the destination user's account,
  otherwise it will treat that user as local and mark the message delivered
  instead of storing/relaying it.
- For a clean A -> B -> C demonstration, keep only A's account in A's local
  database, only B's account in B's database, and only C's account in C's
  database. Back up the included database first. On additional laptops, move
  the copied messenger.db to a safe backup name before first launch; the app
  will create a new local database and you can register that laptop's user.
- Keep the terminal open while the application is running.

IMPORTANT SCOPE / HONEST LIMITATIONS
- This is a local Wi-Fi/LAN prototype. It does not yet implement Wi-Fi Direct,
  Bluetooth mesh, ad-hoc radio networking, or Android device-to-device links.
- A local Wi-Fi router can continue to provide LAN connectivity even when its
  Internet/WAN connection is down. That is the offline demonstration scenario.
- A browser page must remain open for in-app pop-ups and polling. Desktop
  notifications depend on browser permission and browser security rules.
- Username-only login and the demonstration shared secret are not production
  security. Do not use this prototype for real emergency response or sensitive
  personal information.
- The synopsis lists encryption/authentication, mobile app, location sharing,
  map visualization and rescue-team integration as future enhancements.
- Test on the actual laptops and network before claiming a successful
  multi-hop demonstration. Firewall rules and Wi-Fi client isolation vary.

PROJECT FLOW
User -> Message Interface -> Message Engine -> Peer Discovery / Local Link
     -> Store-Carry-Forward Queue -> Relay Nodes -> Destination
     -> Delivery Receipt -> Origin

FINAL VALIDATION UPDATE
- Message, delivery-receipt and SOS forwarding now track visited node IDs in
  their route path and avoid forwarding back to nodes already visited. This
  reduces unnecessary loops in a multi-peer LAN topology.
- Delivery receipts have a route_path database column. Existing databases are
  migrated automatically without deleting messages or users.
- Run `python verify_project.py` for local SQLite/migration/duplicate-ID checks.
  This check uses a temporary database and does not alter messenger.db.
- A passing local check is not proof of real multi-hop networking. Complete
  the physical A -> B -> C -> D test and the no-Internet test before claiming
  the project is fully validated.
