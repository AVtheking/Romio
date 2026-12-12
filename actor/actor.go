package actor

import (
	"context"
	"database/sql"
	"fmt"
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

func newActor(id ActorID, behavior Behavior) *actor {
	state, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		panic(err)
	}

	if err := behavior.Setup(state); err != nil {
		panic(err)
	}

	if err := behavior.OnWake(state); err != nil {
		panic(err)
	}

	a := &actor{
		id:       id,
		state:    state,
		behavior: behavior,
		mailbox:  make(chan request),
	}

	a.touch()
	go a.loop()
	return a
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
