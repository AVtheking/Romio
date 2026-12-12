package actor

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

func counterBehavior() Behavior {
	return Behavior{
		Setup: func(db *sql.DB) error {
			_, err := db.Exec(`CREATE TABLE IF NOT EXISTS counter (id INTEGER PRIMARY KEY, n INTEGER NOT NULL);
				INSERT OR IGNORE INTO counter (id, n) VALUES (1, 0);`)
			return err
		},
		OnWake: func(*sql.DB) error { return nil },
		Handlers: map[string]Handler{
			// Read, then write in a separate statement: only correct if calls run one at a time.
			"increment": func(db *sql.DB, _ []byte) ([]byte, error) {
				var n int
				if err := db.QueryRow(`SELECT n FROM counter WHERE id = 1`).Scan(&n); err != nil {
					return nil, err
				}
				if _, err := db.Exec(`UPDATE counter SET n = ? WHERE id = 1`, n+1); err != nil {
					return nil, err
				}
				return []byte(strconv.Itoa(n + 1)), nil
			},
			"get": func(db *sql.DB, _ []byte) ([]byte, error) {
				var n int
				err := db.QueryRow(`SELECT n FROM counter WHERE id = 1`).Scan(&n)
				return []byte(strconv.Itoa(n)), err
			},
			"slow": func(*sql.DB, []byte) ([]byte, error) {
				time.Sleep(200 * time.Millisecond)
				return []byte("done"), nil
			},
		},
	}
}

func newTestHost(t *testing.T, dataDir string) *Host {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	h := NewHost(dataDir)
	h.Register("counter", counterBehavior())
	h.Start(ctx)
	return h
}

func TestConcurrentCallsRunOneAtATime(t *testing.T) {
	h := newTestHost(t, t.TempDir())
	id := ActorID{Type: "counter", Name: "1"}
	const callers = 1000

	var wg sync.WaitGroup
	errs := make(chan error, callers)
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if _, err := h.Call(ctx, id, "increment", nil); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("increment failed: %v", err)
	}

	out, err := h.Call(context.Background(), id, "get", nil)
	if err != nil {
		t.Fatalf("get failed: %v", err)
	}
	if string(out) != strconv.Itoa(callers) {
		t.Fatalf("count = %s, want %d", out, callers)
	}
}

func TestSeparateActorsKeepSeparateState(t *testing.T) {
	h := newTestHost(t, t.TempDir())
	ctx := context.Background()
	a := ActorID{Type: "counter", Name: "a"}
	b := ActorID{Type: "counter", Name: "b"}

	for range 3 {
		if _, err := h.Call(ctx, a, "increment", nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := h.Call(ctx, b, "increment", nil); err != nil {
		t.Fatal(err)
	}

	outA, _ := h.Call(ctx, a, "get", nil)
	outB, _ := h.Call(ctx, b, "get", nil)
	if string(outA) != "3" || string(outB) != "1" {
		t.Fatalf("a = %s, b = %s, want 3 and 1", outA, outB)
	}
}

func TestUnknownActorType(t *testing.T) {
	h := newTestHost(t, t.TempDir())
	_, err := h.Call(context.Background(), ActorID{Type: "nope", Name: "1"}, "get", nil)
	if err == nil {
		t.Fatal("expected an error for an unregistered actor type")
	}
}

func TestUnknownHandler(t *testing.T) {
	h := newTestHost(t, t.TempDir())
	_, err := h.Call(context.Background(), ActorID{Type: "counter", Name: "1"}, "nope", nil)
	if err == nil {
		t.Fatal("expected an error for an unknown handler")
	}
}

// A caller that gives up must not leave the actor stuck.
func TestCallerTimeoutDoesNotStickActor(t *testing.T) {
	h := newTestHost(t, t.TempDir())
	id := ActorID{Type: "counter", Name: "1"}

	short, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := h.Call(short, id, "slow", nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("slow call err = %v, want deadline exceeded", err)
	}

	next, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	if _, err := h.Call(next, id, "get", nil); err != nil {
		t.Fatalf("call after a timed-out caller failed: %v", err)
	}
}

// Slow: waits for the 15 s idle timeout. Skipped with -short.
func TestIdleActorSleepsAndWakes(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the idle timeout")
	}
	h := newTestHost(t, t.TempDir())
	id := ActorID{Type: "counter", Name: "1"}
	ctx := context.Background()

	if _, err := h.Call(ctx, id, "increment", nil); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(20 * time.Second)
	for {
		h.mu.Lock()
		_, live := h.liveActors[id]
		h.mu.Unlock()
		if !live {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("actor still live after the idle timeout")
		}
		time.Sleep(200 * time.Millisecond)
	}

	out, err := h.Call(ctx, id, "get", nil)
	if err != nil {
		t.Fatalf("call after sleep failed: %v", err)
	}
	if string(out) != "1" {
		t.Fatalf("count after waking = %s, want 1", out)
	}
}

func TestStateSurvivesNewHost(t *testing.T) {
	dir := t.TempDir()
	id := ActorID{Type: "counter", Name: "1"}
	ctx := context.Background()

	first := newTestHost(t, dir)
	for range 3 {
		if _, err := first.Call(ctx, id, "increment", nil); err != nil {
			t.Fatal(err)
		}
	}

	second := newTestHost(t, dir)
	out, err := second.Call(ctx, id, "get", nil)
	if err != nil {
		t.Fatal(err)
	}
	if string(out) != "3" {
		t.Fatalf("count in new host = %s, want 3", out)
	}
}

func TestRejectsActorNamesThatEscapeDataDir(t *testing.T) {
	h := newTestHost(t, t.TempDir())
	for _, name := range []string{"", ".", "..", "../x", "a/b"} {
		if _, err := h.Call(context.Background(), ActorID{Type: "counter", Name: name}, "get", nil); err == nil {
			t.Errorf("name %q: expected an error", name)
		}
	}
}
