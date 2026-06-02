package logs

import (
	"context"
	"sync"

	"github.com/redis/go-redis/v9"
)

type Buffer interface {
	Append(context.Context, Event) error
	ByRun(context.Context, string) ([]Event, error)
	ByStep(context.Context, string, string) ([]Event, error)
}

type MemoryBuffer struct {
	mu     sync.RWMutex
	byRun  map[string][]Event
	byStep map[string][]Event
}

func NewMemoryBuffer() *MemoryBuffer {
	return &MemoryBuffer{
		byRun:  map[string][]Event{},
		byStep: map[string][]Event{},
	}
}

func (b *MemoryBuffer) Append(_ context.Context, event Event) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.byRun[event.RunID] = append(b.byRun[event.RunID], event)
	b.byStep[stepKey(event.RunID, event.StepID)] = append(b.byStep[stepKey(event.RunID, event.StepID)], event)
	return nil
}

func (b *MemoryBuffer) ByRun(_ context.Context, runID string) ([]Event, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	return append([]Event(nil), b.byRun[runID]...), nil
}

func (b *MemoryBuffer) ByStep(_ context.Context, runID, stepID string) ([]Event, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	return append([]Event(nil), b.byStep[stepKey(runID, stepID)]...), nil
}

type RedisBuffer struct {
	client *redis.Client
}

func NewRedisBuffer(client *redis.Client) RedisBuffer {
	return RedisBuffer{client: client}
}

func (b RedisBuffer) Append(ctx context.Context, event Event) error {
	value, err := Encode(event)
	if err != nil {
		return err
	}

	pipe := b.client.Pipeline()
	pipe.RPush(ctx, runKey(event.RunID), value)
	pipe.RPush(ctx, stepKey(event.RunID, event.StepID), value)
	_, err = pipe.Exec(ctx)
	return err
}

func (b RedisBuffer) ByRun(ctx context.Context, runID string) ([]Event, error) {
	return b.read(ctx, runKey(runID))
}

func (b RedisBuffer) ByStep(ctx context.Context, runID, stepID string) ([]Event, error) {
	return b.read(ctx, stepKey(runID, stepID))
}

func (b RedisBuffer) read(ctx context.Context, key string) ([]Event, error) {
	values, err := b.client.LRange(ctx, key, 0, -1).Result()
	if err != nil {
		return nil, err
	}

	events := make([]Event, 0, len(values))
	for _, value := range values {
		event, err := Decode(value)
		if err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	return events, nil
}

func runKey(runID string) string {
	return "logs:run:" + runID
}

func stepKey(runID, stepID string) string {
	return "logs:step:" + runID + ":" + stepID
}
