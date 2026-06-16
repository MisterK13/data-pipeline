package processor

import (
	"context"
	"fmt"
	"sync"
	"time"

	"data-pipeline/internal/model"
	"data-pipeline/pkg/pool"
)

type AggregatorStage struct {
	mu            sync.RWMutex
	results       map[string]*model.AggregatedResult
	flushInterval time.Duration
	flushCount    int
	outputCh      chan interface{}
	windowSize    time.Duration
}

type AggregatorOption func(*AggregatorStage)

func WithFlushInterval(interval time.Duration) AggregatorOption {
	return func(a *AggregatorStage) {
		a.flushInterval = interval
	}
}

func WithFlushCount(count int) AggregatorOption {
	return func(a *AggregatorStage) {
		a.flushCount = count
	}
}

func WithWindowSize(size time.Duration) AggregatorOption {
	return func(a *AggregatorStage) {
		a.windowSize = size
	}
}

func NewAggregatorStage(opts ...AggregatorOption) *AggregatorStage {
	a := &AggregatorStage{
		results:       make(map[string]*model.AggregatedResult),
		flushInterval: 5 * time.Second,
		flushCount:    1000,
		outputCh:      make(chan interface{}, 100),
		windowSize:    0,
	}

	for _, opt := range opts {
		opt(a)
	}

	return a
}

func (a *AggregatorStage) Process(ctx context.Context, input <-chan interface{}) <-chan interface{} {
	output := make(chan interface{}, 100)

	if a.flushInterval > 0 {
		go a.autoFlush(ctx, output)
	}

	go func() {
		defer close(output)
		defer close(a.outputCh)

		for {
			select {
			case <-ctx.Done():
				a.flush(output)
				return

			case data, ok := <-input:
				if !ok {
					a.flush(output)
					return
				}

				enriched, ok := data.(*model.EnrichedLog)
				if !ok {
					continue
				}

				if !enriched.ValidatedLog.IsValid {
					pool.PutEnrichedLog(enriched)
					continue
				}

				a.aggregate(enriched)

				if a.flushCount > 0 && a.getResultCount() >= a.flushCount {
					a.flush(output)
				}

				pool.PutEnrichedLog(enriched)
			}
		}
	}()

	return output
}

func (a *AggregatorStage) aggregate(enriched *model.EnrichedLog) {
	a.mu.Lock()
	defer a.mu.Unlock()

	key := fmt.Sprintf("%s:%s", enriched.RawLog.UserID, enriched.RawLog.EventType)

	result, exists := a.results[key]
	if !exists {
		result = &model.AggregatedResult{
			UserID:     enriched.RawLog.UserID,
			EventType:  enriched.RawLog.EventType,
			TotalValue: 0,
			EventCount: 0,
			LastSeen:   enriched.RawLog.Timestamp,
		}
		a.results[key] = result
	}

	result.TotalValue += enriched.RawLog.Value
	result.EventCount++

	if enriched.RawLog.Timestamp.After(result.LastSeen) {
		result.LastSeen = enriched.RawLog.Timestamp
	}

	if a.windowSize > 0 {
		cutoff := time.Now().Add(-a.windowSize)
		a.cleanupOldResults(cutoff)
	}
}

func (a *AggregatorStage) cleanupOldResults(cutoff time.Time) {
	for key, result := range a.results {
		if result.LastSeen.Before(cutoff) {
			delete(a.results, key)
			select {
			case a.outputCh <- result:
			default:
			}
		}
	}
}

func (a *AggregatorStage) flush(output chan<- interface{}) {
	a.mu.Lock()
	results := make([]*model.AggregatedResult, 0, len(a.results))
	for _, result := range a.results {
		results = append(results, result)
	}
	a.results = make(map[string]*model.AggregatedResult)
	a.mu.Unlock()

	for _, result := range results {
		select {
		case output <- result:
		case <-time.After(1 * time.Second):
		}
	}
}

func (a *AggregatorStage) autoFlush(ctx context.Context, output chan<- interface{}) {
	ticker := time.NewTicker(a.flushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			a.flush(output)
		}
	}
}

func (a *AggregatorStage) getResultCount() int {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return len(a.results)
}

func (a *AggregatorStage) Name() string {
	return "Aggregator"
}

func (a *AggregatorStage) GetResults() []*model.AggregatedResult {
	a.mu.RLock()
	defer a.mu.RUnlock()

	results := make([]*model.AggregatedResult, 0, len(a.results))
	for _, result := range a.results {
		results = append(results, result)
	}
	return results
}
