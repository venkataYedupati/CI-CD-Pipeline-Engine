package logs

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type Event struct {
	RunID     string    `json:"runId"`
	StepID    string    `json:"stepId"`
	Stream    string    `json:"stream"`
	Line      string    `json:"line"`
	Timestamp time.Time `json:"timestamp"`
}

type Hub struct {
	mu          sync.RWMutex
	subscribers map[string]map[chan Event]struct{}
}

func NewHub() *Hub {
	return &Hub{subscribers: map[string]map[chan Event]struct{}{}}
}

func (h *Hub) Publish(event Event) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	for subscriber := range h.subscribers[event.RunID] {
		select {
		case subscriber <- event:
		default:
		}
	}
}

func (h *Hub) Subscribe(ctx context.Context, runID string) <-chan Event {
	ch := make(chan Event, 256)
	h.mu.Lock()
	if h.subscribers[runID] == nil {
		h.subscribers[runID] = map[chan Event]struct{}{}
	}
	h.subscribers[runID][ch] = struct{}{}
	h.mu.Unlock()

	go func() {
		<-ctx.Done()
		h.mu.Lock()
		delete(h.subscribers[runID], ch)
		if len(h.subscribers[runID]) == 0 {
			delete(h.subscribers, runID)
		}
		h.mu.Unlock()
		close(ch)
	}()

	return ch
}

type WebSocketHandler struct {
	Hub      *Hub
	Upgrader websocket.Upgrader
}

func NewWebSocketHandler(hub *Hub) WebSocketHandler {
	return WebSocketHandler{
		Hub: hub,
		Upgrader: websocket.Upgrader{
			CheckOrigin: func(*http.Request) bool { return true },
		},
	}
}

func (h WebSocketHandler) ServeHTTP(w http.ResponseWriter, r *http.Request, runID string, replay []Event) {
	conn, err := h.Upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()

	for _, event := range replay {
		if err := conn.WriteJSON(event); err != nil {
			return
		}
	}

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	events := h.Hub.Subscribe(ctx, runID)
	for event := range events {
		if err := conn.WriteJSON(event); err != nil {
			return
		}
	}
}

func Encode(event Event) (string, error) {
	body, err := json.Marshal(event)
	if err != nil {
		return "", err
	}
	return string(body), nil
}

func Decode(value string) (Event, error) {
	var event Event
	err := json.Unmarshal([]byte(value), &event)
	return event, err
}
