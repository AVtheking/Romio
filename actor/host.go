package actor

import (
	"context"
	"fmt"
	"sync"
	"time"
)

type Host struct {
	mu sync.Mutex
	// regsitory table to hold, actory type to behavior of actor mapping
	registry map[string]Behavior
	// liveActors hold live instances of the actors that are currently running
	liveActors map[ActorID]*actor
	started    bool
	// dataDir holds one SQLite file per actor: <dataDir>/<type>/<name>.db
	dataDir string
}

func NewHost(dataDir string) *Host {
	return &Host{
		registry:   make(map[string]Behavior),
		liveActors: make(map[ActorID]*actor),
		dataDir:    dataDir,
	}
}

func (h *Host) Register(id string, behavior Behavior) {
	h.registry[id] = behavior
}

func (h *Host) removeSleepingActor(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			h.mu.Lock()
			for id, a := range h.liveActors {
				actorInflightRequestsCount := a.getCounter()
				if actorInflightRequestsCount > 0 {
					continue
				}
				// if actor is last seen 15 seconds ago, remove it
				if a.lastActive().Before(time.Now().Add(-15 * time.Second)) {
					delete(h.liveActors, id)
					//close actor's state
					a.state.Close()
					close(a.mailbox)
				}
			}
			h.mu.Unlock()
		}
	}
}

func (h *Host) Start(ctx context.Context) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.started {
		return
	}
	h.started = true
	go h.removeSleepingActor(ctx)
}

// First check if the actor is already running and in memory, if not create the
// instance of the actor using the behaviour registory and add it to the liveActors map
func (h *Host) getOrSpawnActor(id ActorID) (*actor, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	a, ok := h.liveActors[id]
	if ok {
		a.incCounter()
		return a, nil
	}

	behavior, ok := h.registry[id.Type]
	if !ok {
		return nil, fmt.Errorf("behavior not found: %s", id.Type)
	}

	a, err := newActor(id, behavior, h.dataDir)
	if err != nil {
		return nil, err
	}
	h.liveActors[id] = a
	a.incCounter()
	return a, nil

}

func (h *Host) Call(ctx context.Context, id ActorID, handler string, input []byte) ([]byte, error) {
	a, err := h.getOrSpawnActor(id)
	if err != nil {
		return nil, err
	}
	return a.call(ctx, handler, input)
}
