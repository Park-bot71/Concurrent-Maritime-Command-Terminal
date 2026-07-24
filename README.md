# Concurrent Maritime Command Terminal

A Linux/POSIX Operating Systems lab project that simulates a Port Authority dispatch terminal. The system uses a multithreaded TCP server and interactive clients so Admins, Ship Captains, and Guests can manage or view docking activity in real time.

The project is intentionally built with low-level OS interfaces instead of external libraries. It demonstrates sockets, pthreads, mutexes, semaphores, POSIX file locking, SysV message queues, and signals.

## Features

- Local TCP networking on `127.0.0.1:5050`
- One server handling many concurrent client connections with pthreads
- Three role-based login types: Admin, Ship Captain, and Guest
- Ten shared docking bays protected by a mutex
- Waiting queue capacity controlled by a semaphore
- Strict audit logging with `fcntl(F_SETLKW)` blocking write locks
- Admin global broadcasts delivered asynchronously to connected clients
- Graceful server shutdown with signal handling

## Project Structure

```text
.
├── Makefile
├── common.h
├── server.c
├── client.c
├── logger.c
└── logger.h
```

## Build

Requires a Linux environment with `gcc`, `make`, and POSIX headers.

```bash
make clean
make
```

This builds:

- `server`
- `client`

## Run

Start the server first:

```bash
./server
```

Then open one or more separate terminals and start clients:

```bash
./client
```

The server only accepts local connections on:

```text
127.0.0.1:5050
```

To stop the server gracefully, press `Ctrl+C` in the server terminal.

## Login Roles

The server assigns a role based on the login name prefix.

```text
admin_harbor      -> Admin / Harbormaster
ship_atlantic     -> Ship Captain
guest_guard       -> Guest / Coast Guard
```

Any login without one of these prefixes is rejected.

## Admin Commands

Admins manage the port.

```text
1. View Docking Bay Status
2. Approve Docking
3. Assign Specific Ship To Bay
4. Kick Ship Out Of Port
5. Broadcast Global Message
6. Logout
```

Command meanings:

- `View Docking Bay Status`: Shows all 10 bays and whether each bay is open or occupied.
- `Approve Docking`: Records an admin approval note in the audit log. This does not assign a bay by itself.
- `Assign Specific Ship To Bay`: Places a connected ship into a specific bay, if the bay is free.
- `Kick Ship Out Of Port`: Removes a connected ship from any occupied bay and disconnects that ship.
- `Broadcast Global Message`: Sends an announcement to all connected clients using the server message queue.
- `Logout`: Ends the admin session.

## Ship Captain Commands

Ship Captains request docking and send telemetry.

```text
1. View Docking Bay Status
2. Request Docking Bay
3. Update Ship Status
4. Logout
```

Command meanings:

- `View Docking Bay Status`: Shows the current state of all 10 docking bays.
- `Request Docking Bay`: Attempts to reserve a specific bay. The server locks the bay array before checking and updating it.
- `Update Ship Status`: Sends a text status update such as `fuel low`, `awaiting cargo`, or `departing soon`. The update is written to the audit log.
- `Logout`: Ends the ship session. Any bay held by that ship is released.

## Guest Commands

Guests have read-only access.

```text
1. View Docking Bay Status
2. Logout
```

Command meanings:

- `View Docking Bay Status`: Shows all docking bays without allowing changes.
- `Logout`: Ends the guest session.

## OS Concepts Demonstrated

Networking:

- `socket()`, `bind()`, `listen()`, `accept()`, `connect()`
- Server binds strictly to `127.0.0.1`

Multithreading:

- Server creates a pthread for each connected client
- Client creates a receiver pthread so broadcasts can print while the main thread waits for menu input

Concurrency control:

- `pthread_mutex_t` protects the shared `docking_bays[10]` state
- `sem_t` limits the active waiting queue

File locking:

- `dispatch_audit.log` is written through `logger.c`
- `fcntl(F_SETLKW)` is used for blocking write locks before each audit append

IPC:

- SysV message queue sends admin broadcast messages internally
- A broadcaster thread receives queued messages and forwards them to connected sockets

Signals:

- Server handles shutdown signals and cleans up sockets, threads, message queues, and synchronization resources

## Audit Log

The server writes important activity to:

```text
dispatch_audit.log
```

Logged events include logins, docking requests, admin assignments, kicks, broadcasts, ship status updates, disconnects, and shutdown events.

The server state is stored in memory while the server is running. The audit log is the persistent record of what happened.

## Example Test Flow

Start the server:

```bash
./server
```

Start a ship client:

```bash
./client
```

Log in as:

```text
ship_test1
```

Request Bay 3 from the ship menu.

Start an admin client:

```bash
./client
```

Log in as:

```text
admin_harbor
```

Try these admin actions:

- View bay status to confirm the ship is docked
- Broadcast a global message and watch it appear in the ship client
- Kick `ship_test1` out of the port
- View bay status again to confirm the bay was released

## Clean Build Files

```bash
make clean
```

