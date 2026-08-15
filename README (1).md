# Concurrent Chat System (Terminal UI)

A single-process concurrent chat system written in Go, using goroutines,
channels, `select`, and `sync.Mutex`. There is no networking — all
"clients" are simulated inside one terminal program.

## How it's built

- **`server.go`** — `Server` owns all shared state (the map of connected
  clients) and runs a single event loop (`Run`) that uses `select` to
  wait on four channels: join requests, leave requests, outgoing
  messages, and list requests. Because only this one goroutine ever
  mutates the client map from inside the loop, and every other part of
  the program talks to it only through channels, there's no data race
  on the core chat state. `sync.Mutex` additionally protects the map
  itself, since it's read from `broadcastExcept` and `snapshotUsers`
  too.
- **`client.go`** — `Client` represents one connected user. Each client
  has its own buffered `Inbox` channel and runs its own `Listen`
  goroutine that blocks on `select` between `Inbox` (a new message to
  print) and `quit` (told to disconnect). This satisfies "each
  connected user ... runs in its own goroutine ... listens for
  incoming messages independently."
- **`main.go`** — the terminal menu (create user, list users, select
  active user, send message, remove user, exit) plus `os/signal`
  handling so Ctrl+C triggers the same clean-shutdown path as choosing
  "Exit": every user is disconnected, `quit` channels are closed, and
  the code waits (`sync.WaitGroup`) for every `Listen` goroutine to
  actually return before the process exits.

## Behavior

- Joining broadcasts `User <name> joined the chat.` to everyone except
  the joiner.
- Sending a message broadcasts `<name>: <text>` to everyone except the
  sender.
- Removing a user broadcasts `User <name> left the chat.` to everyone
  remaining.
- Duplicate usernames are rejected with a clear error and don't create
  a second client.
- Because each user has their own goroutine printing from its own
  `Inbox`, messages from other users show up in the terminal as soon as
  they're sent, not only when you next interact with the menu (this is
  easiest to see by creating two users and sending a message as one —
  the notification appears immediately in the shared terminal output).

## Build & run

```bash
go build -o chatsystem .
./chatsystem
```

or simply:

```bash
go run .
```

## Notes for the demo video

A good demo: create 2–3 users, show the duplicate-username rejection,
switch the active user with option 3, send a message and point out the
`name: text` line appearing (not typed by you — printed by that user's
own goroutine), remove a user and show the "left the chat" broadcast,
then hit Ctrl+C and show the process exits cleanly instead of hanging
or printing panics.
