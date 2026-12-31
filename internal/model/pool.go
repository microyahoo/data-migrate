package model

import "time"

// DefaultPool is the built-in pool every worker and user belongs to unless an
// operator assigns them to a dedicated pool. It is never persisted.
const DefaultPool = "default"

// Pool is an operator-managed dedicated worker pool. Members (usernames) use
// its workers first and overflow to DefaultPool when it cannot take a shard.
type Pool struct {
	ID        string    `json:"id"`
	Code      string    `json:"code"`
	Name      string    `json:"name"`
	Members   []string  `json:"members"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// WorkerPoolOf returns the worker's pool, treating an unset value as default.
func WorkerPoolOf(w *Worker) string {
	if w == nil || w.Pool == "" {
		return DefaultPool
	}
	return w.Pool
}
