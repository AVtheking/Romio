package actor

import "database/sql"

type Handler func(state *sql.DB, input []byte) ([]byte, error)

type Behavior struct {
	Setup    func(state *sql.DB) error
	Handlers map[string]Handler
	OnWake   func(state *sql.DB) error
	OnSleep  func(state *sql.DB) error
}
