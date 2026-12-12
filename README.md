# Romio

A small virtual-actor runtime in Go, built from first principles to learn how systems like [Rivet](https://rivet.dev), Cloudflare Durable Objects and Microsoft Orleans work.

An **actor** is a named piece of state (`room/general`, `user/42`) with its own mailbox, handled one message at a time. You never create or destroy actors yourself: you call one by name, and the host wakes it if needed and puts it to sleep when it goes idle.

## How it works

```mermaid
flowchart LR
    C[Client] -->|"Call room/1"| H[Host]
    H --> Q{In live actors?}
    Q -- yes --> M[Mailbox]
    Q -- no --> S["Spawn from behavior registry<br/>open SQLite · Setup · OnWake"]
    S --> L[Add to live actors]
    L --> M
    M --> A["Actor loop<br/>one message at a time"]
    A -->|handler result| C
    A -.->|"idle 15s and no calls in flight"| Z["Sleep<br/>close state · remove from live actors"]
```

The host keeps two tables:

| Table | Maps | Changes |
|---|---|---|
| Behavior registry | actor type → behavior (`room` → its handlers and hooks) | Filled once, before `Start` |
| Live actors | actor ID → live instance (`room/general` → its mailbox, loop and state) | Constantly, as actors wake and sleep |

Each actor has:

- **An ID**: type plus name, the only way to reach it.
- **A behavior**: the handlers and lifecycle hooks shared by every actor of that type.
- **State**: its own SQLite database.
- **A mailbox**: a queue of incoming calls.
- **Its own loop**: a goroutine that takes one call at a time, runs the handler and replies.

Because one goroutine owns each actor's state, handlers need no locks. A per-actor count of in-flight calls stops the sleep sweeper from closing an actor that a caller is about to use.

## Example

```go
host := actor.NewHost()
host.Register("room", actor.Behavior{
	Setup:  createMessagesTable,
	OnWake: func(*sql.DB) error { return nil },
	Handlers: map[string]actor.Handler{
		"sendMessage": sendMessage,
		"getHistory":  getHistory,
	},
})
host.Start(ctx)

general := actor.ActorID{Type: "room", Name: "general"}
host.Call(ctx, general, "sendMessage", []byte("hello"))
history, _ := host.Call(ctx, general, "getHistory", nil)
```

The full chat-room example is in [examples/chat/main.go](examples/chat/main.go). Five goroutines send to the same room at once, and the room stores them one at a time:

```
$ go run ./examples/chat
room/general: stored message 2
room/general: stored message 1
room/general: stored message 3
room/general: stored message 4
room/general: stored message 5
room/general history: ["hello #4","hello #1","hello #2","hello #3","hello #0"]
room/random history:  ["a different room, its own state"]
```

## Running

Needs Go 1.25+ and a C compiler (the SQLite driver uses cgo).

```bash
go run ./examples/chat
go test -race ./actor
```

## Status

Working:

- Get-or-spawn actors from a behavior registry
- One message at a time per actor, verified with 1,000 concurrent callers under `-race`
- Idle sleep, and waking on the next call
- Callers that time out don't block the actor

Known gaps:

- State is in-memory SQLite, so it's lost when an actor sleeps
- `OnSleep` is never called

## Roadmap

1. One SQLite file per actor, so state survives sleep and restarts
2. HTTP API in front of the host
3. Go engine plus a TypeScript runner SDK: actors written in TypeScript, routed by the Go engine
4. Multiple runners: placement, leases and failover

## Further reading

- [Orleans: Distributed Virtual Actors for Programmability and Scalability](https://www.microsoft.com/en-us/research/publication/orleans-distributed-virtual-actors-for-programmability-and-scalability/)
- [Rivet docs](https://rivet.dev/docs)
- Martin Kleppmann, [How to do distributed locking](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html)
