package actor

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"
)

type request struct {
	ctx     context.Context
	handler string
	input   []byte
	reply   chan response
}

type response struct {
	out []byte
	err error
}

type ActorID struct {
	Type string
	Name string
}

type actor struct {
	id       ActorID
	state    *sql.DB
	behavior Behavior
	mailbox  chan request
	lastSeen atomic.Int64 //when actor was last seen
	counter  atomic.Int64
}

// Each part becomes a path segment, so reject anything that could escape the data dir.
func validPathPart(s string) bool {
	return s != "" && s != "." && s != ".." && s == filepath.Base(s)
}

func newActor(id ActorID, behavior Behavior, dataDir string) (*actor, error) {
	if !validPathPart(id.Type) || !validPathPart(id.Name) {
		return nil, fmt.Errorf("invalid actor id %s/%s", id.Type, id.Name)
	}

	dir := filepath.Join(dataDir, id.Type)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}

	state, err := sql.Open("sqlite3", filepath.Join(dir, id.Name+".db"))
	if err != nil {
		return nil, err
	}
	// Only the actor's loop uses the database, one message at a time.
	state.SetMaxOpenConns(1)

	if _, err := state.Exec(`PRAGMA journal_mode=WAL`); err != nil {
		state.Close()
		return nil, err
	}

	if err := behavior.Setup(state); err != nil {
		state.Close()
		return nil, err
	}

	if err := behavior.OnWake(state); err != nil {
		state.Close()
		return nil, err
	}

	a := &actor{
		id:       id,
		state:    state,
		behavior: behavior,
		mailbox:  make(chan request),
	}

	a.touch()
	go a.loop()
	return a, nil
}

func (a *actor) incCounter() {
	a.counter.Add(1)
}

func (a *actor) decCounter() {
	a.counter.Add(-1)
}

func (a *actor) getCounter() int64 {
	return a.counter.Load()
}

func (a *actor) touch() {
	a.lastSeen.Store(time.Now().Unix())
}

func (a *actor) lastActive() time.Time {
	return time.Unix(a.lastSeen.Load(), 0)
}

func (a *actor) loop() {
	for req := range a.mailbox {
		a.touch()
		h, ok := a.behavior.Handlers[req.handler]
		if !ok {
			req.reply <- response{
				out: nil,
				err: fmt.Errorf("handler not found: %s", req.handler),
			}
			continue
		}
		if err := req.ctx.Err(); err != nil {
			req.reply <- response{
				err: err,
			}
			continue
		}
		out, err := h(a.state, req.input)
		req.reply <- response{
			out: out,
			err: err,
		}
		a.touch()
	}
}

func (a *actor) call(ctx context.Context, handler string, input []byte) ([]byte, error) {
	req := request{ctx: ctx, handler: handler, input: input, reply: make(chan response, 1)}
	select {
	case a.mailbox <- req:
	case <-ctx.Done():
		a.decCounter()
		return nil, ctx.Err()
	}
	select {
	case resp := <-req.reply:
		a.decCounter()
		return resp.out, resp.err
	case <-ctx.Done():
		a.decCounter()
		return nil, ctx.Err()
	}
}
