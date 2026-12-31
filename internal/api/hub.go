package api

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

// SSE event names shared with web/src/api/events.ts.
const (
	EventConnected             = "connected"
	EventTaskUpdated           = "task_updated"
	EventTaskDeleted           = "task_deleted"
	EventTaskVisibilityChanged = "task_visibility_changed"
	EventTaskProgress          = "task_progress"
	EventWorkerUpdated         = "worker_updated"
	EventWorkerDeleted         = "worker_deleted"
)

// Event is the payload pushed to all SSE subscribers.
type Event struct {
	Type    string `json:"type"`
	Payload any    `json:"payload,omitempty"`
}

// EventHub is a fan-out pub/sub hub for Server-Sent Events.
// When a Redis client is configured, events are broadcast through
// Redis Pub/Sub so events survive primary generations and reach local
// SSE subscribers without coupling publishers to one HTTP connection.
// Without Redis the hub falls back to a single-process in-memory fan-out.
// It is safe for concurrent use.
type EventHub struct {
	invalidateTasks func()
	mu              sync.Mutex
	clients         map[chan []byte]struct{}

	rdb     *redis.Client
	channel string
	// lg is the injected logger; nil falls back to a no-op.
	lg *zap.Logger
}

// log returns the injected logger, falling back to a no-op logger.
func (h *EventHub) log() *zap.Logger {
	if h.lg == nil {
		return zap.NewNop()
	}
	return h.lg
}

// logCtx returns the injected logger with ctx's request fields attached.
func (h *EventHub) logCtx(ctx context.Context) *zap.Logger {
	return logging.FromContextOf(ctx, h.log())
}

// NewEventHub creates a hub. When rdb is non-nil events are broadcast
// via Redis Pub/Sub on the given channel; pass nil for single-instance
// (in-process only) mode.
func NewEventHub(rdb *redis.Client, channel string) *EventHub {
	if channel == "" {
		channel = "dataflux:events"
	}
	return &EventHub{
		clients: make(map[chan []byte]struct{}),
		rdb:     rdb,
		channel: channel,
	}
}

func (h *EventHub) subscriberCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.clients)
}

// Subscribe returns a channel that receives JSON-encoded event payloads.
func (h *EventHub) Subscribe() chan []byte {
	ch := make(chan []byte, 32)
	h.mu.Lock()
	h.clients[ch] = struct{}{}
	h.mu.Unlock()
	return ch
}

// Unsubscribe removes the channel and closes it.
func (h *EventHub) Unsubscribe(ch chan []byte) {
	h.mu.Lock()
	delete(h.clients, ch)
	h.mu.Unlock()
	close(ch)
}

// Publish broadcasts an event to all SSE subscribers.
// With Redis the event is published to the Redis channel; every server
// instance (including this one) receives it via its subscriber goroutine
// started by Start and fans it out to local clients.
// Without Redis the event is fanned out in-process.
// Slow subscribers are skipped (non-blocking send).
func (h *EventHub) Publish(eventType string, payload any) {
	h.invalidateForEvent(eventType)
	data, err := json.Marshal(Event{Type: eventType, Payload: payload})
	if err != nil {
		return
	}
	if h.rdb != nil {
		if err := h.rdb.Publish(context.Background(), h.channel, data).Err(); err != nil {
			h.log().Warn("eventhub: redis publish failed",
				zap.String("event_type", eventType),
				logging.Err(err),
			)
		}
		return
	}
	h.publishLocal(data)
}

// TryLockPeriodic guards periodic background jobs in multi-replica
// deployments: it takes a short Redis lease so only one instance runs the
// job per tick. Without it, every replica broadcasts its own progress
// snapshot and interleaved snapshots taken at different instants make live
// progress visibly jitter (e.g. 98%↔99%). Key is namespaced under the hub
// channel. Returns true when there is no Redis (single-instance mode) or on
// Redis errors — better to duplicate work than to skip it.
func (h *EventHub) TryLockPeriodic(ctx context.Context, name string, ttl time.Duration) bool {
	if h.rdb == nil {
		return true
	}
	ok, err := h.rdb.SetNX(ctx, h.channel+":"+name, "1", ttl).Result()
	if err != nil {
		return true
	}
	return ok
}

func (h *EventHub) invalidateForEvent(kind string) {
	switch kind {
	case EventTaskUpdated, EventTaskDeleted, EventTaskVisibilityChanged:
		if h.invalidateTasks != nil {
			h.invalidateTasks()
		}
	}
}

// publishLocal fans out raw JSON bytes to every local subscriber.
func (h *EventHub) publishLocal(data []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch := range h.clients {
		select {
		case ch <- data:
		default: // slow client: drop rather than block
		}
	}
}

// Start launches the Redis subscriber goroutine so that events published
// by other server instances are delivered to local SSE clients.
// Must be called after construction when Redis is configured.
// Without Redis this is a no-op.
func (h *EventHub) Start(ctx context.Context) {
	if h.rdb == nil {
		return
	}
	go h.subscribeRedis(ctx)
}

// subscribeRedis subscribes to the Redis Pub/Sub channel and re-broadcasts
// every received message to local subscribers.
func (h *EventHub) subscribeRedis(ctx context.Context) {
	pubsub := h.rdb.Subscribe(ctx, h.channel)
	defer pubsub.Close()

	ch := pubsub.Channel()
	h.logCtx(ctx).Info("eventhub: subscribed to Redis channel", zap.String("channel", h.channel))

	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			data := []byte(msg.Payload)
			var event struct {
				Type string `json:"type"`
			}
			if json.Unmarshal(data, &event) == nil {
				h.invalidateForEvent(event.Type)
			}
			h.publishLocal(data)
		}
	}
}
