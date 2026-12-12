package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"strconv"
	"sync"
	"time"

	"github.com/AVtheking/Romio/actor"
	_ "github.com/mattn/go-sqlite3"
)

func roomBehavior() actor.Behavior {
	return actor.Behavior{
		Setup: func(db *sql.DB) error {
			_, err := db.Exec(`CREATE TABLE IF NOT EXISTS messages (
				id   INTEGER PRIMARY KEY AUTOINCREMENT,
				text TEXT NOT NULL
			)`)
			return err
		},
		OnWake:  func(*sql.DB) error { return nil },
		OnSleep: func(*sql.DB) error { return nil },
		Handlers: map[string]actor.Handler{
			"sendMessage": func(db *sql.DB, input []byte) ([]byte, error) {
				res, err := db.Exec(`INSERT INTO messages (text) VALUES (?)`, string(input))
				if err != nil {
					return nil, err
				}
				id, err := res.LastInsertId()
				return []byte(strconv.FormatInt(id, 10)), err
			},
			"getHistory": func(db *sql.DB, _ []byte) ([]byte, error) {
				rows, err := db.Query(`SELECT text FROM messages ORDER BY id`)
				if err != nil {
					return nil, err
				}
				defer rows.Close()
				var history []string
				for rows.Next() {
					var text string
					if err := rows.Scan(&text); err != nil {
						return nil, err
					}
					history = append(history, text)
				}
				if err := rows.Err(); err != nil {
					return nil, err
				}
				return json.Marshal(history)
			},
		},
	}
}

func call(host *actor.Host, id actor.ActorID, handler string, input string) []byte {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	out, err := host.Call(ctx, id, handler, []byte(input))
	if err != nil {
		log.Fatalf("%s/%s %s: %v", id.Type, id.Name, handler, err)
	}
	return out
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	host := actor.NewHost("data")
	host.Register("room", roomBehavior())
	host.Start(ctx)

	general := actor.ActorID{Type: "room", Name: "general"}
	random := actor.ActorID{Type: "room", Name: "random"}

	// Five senders at once; room/general handles them one at a time.
	var wg sync.WaitGroup
	for i := range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			n := call(host, general, "sendMessage", fmt.Sprintf("hello #%d", i))
			fmt.Printf("room/general: stored message %s\n", n)
		}()
	}
	wg.Wait()

	call(host, random, "sendMessage", "a different room, its own state")

	fmt.Printf("room/general history: %s\n", call(host, general, "getHistory", ""))
	fmt.Printf("room/random history:  %s\n", call(host, random, "getHistory", ""))
}
