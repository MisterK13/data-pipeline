package processor

import (
	"context"
	"testing"
	"time"

	"data-pipeline/internal/model"
	"data-pipeline/pkg/pool"
)

func TestAggregatorStage_Basic(t *testing.T) {
	aggregator := NewAggregatorStage(WithFlushCount(100))

	enriched := pool.GetEnrichedLog()
	enriched.ValidatedLog.RawLog.UserID = "user1"
	enriched.ValidatedLog.RawLog.EventType = "click"
	enriched.ValidatedLog.RawLog.Value = 10.5
	enriched.ValidatedLog.IsValid = true

	input := make(chan interface{}, 1)
	input <- enriched
	close(input)

	output := aggregator.Process(context.Background(), input)

	results := make([]interface{}, 0)
	for result := range output {
		results = append(results, result)
	}

	if len(results) != 1 {
		t.Errorf("Ожидается 1 результат, получено %d", len(results))
	}
}

func TestAggregatorStage_MultipleEvents(t *testing.T) {
	aggregator := NewAggregatorStage(WithFlushCount(10))

	events := []struct {
		userID    string
		eventType string
		value     float64
	}{
		{"user1", "click", 1.5},
		{"user1", "click", 2.5},
		{"user1", "purchase", 100.0},
		{"user2", "click", 3.0},
	}

	input := make(chan interface{}, len(events))

	for _, event := range events {
		enriched := pool.GetEnrichedLog()
		enriched.ValidatedLog.RawLog.UserID = event.userID
		enriched.ValidatedLog.RawLog.EventType = event.eventType
		enriched.ValidatedLog.RawLog.Value = event.value
		enriched.ValidatedLog.IsValid = true
		input <- enriched
	}
	close(input)

	output := aggregator.Process(context.Background(), input)

	results := make(map[string]*model.AggregatedResult)
	for result := range output {
		agg := result.(*model.AggregatedResult)
		key := agg.UserID + ":" + agg.EventType
		results[key] = agg
	}

	key1 := "user1:click"
	if agg, ok := results[key1]; ok {
		if agg.EventCount != 2 {
			t.Errorf("Ожидается 2 события, получено %d", agg.EventCount)
		}
		if agg.TotalValue != 4.0 {
			t.Errorf("Ожидается сумма 4.0, получена %.2f", agg.TotalValue)
		}
	} else {
		t.Error("Не найдена агрегация для user1:click")
	}

	key2 := "user1:purchase"
	if agg, ok := results[key2]; ok {
		if agg.EventCount != 1 {
			t.Errorf("Ожидается 1 событие, получено %d", agg.EventCount)
		}
		if agg.TotalValue != 100.0 {
			t.Errorf("Ожидается сумма 100.0, получена %.2f", agg.TotalValue)
		}
	} else {
		t.Error("Не найдена агрегация для user1:purchase")
	}

	key3 := "user2:click"
	if agg, ok := results[key3]; ok {
		if agg.EventCount != 1 {
			t.Errorf("Ожидается 1 событие, получено %d", agg.EventCount)
		}
		if agg.TotalValue != 3.0 {
			t.Errorf("Ожидается сумма 3.0, получена %.2f", agg.TotalValue)
		}
	} else {
		t.Error("Не найдена агрегация для user2:click")
	}
}

func TestAggregatorStage_AutoFlush(t *testing.T) {
	aggregator := NewAggregatorStage(
		WithFlushInterval(500*time.Millisecond),
		WithFlushCount(1000),
	)

	enriched := pool.GetEnrichedLog()
	enriched.ValidatedLog.RawLog.UserID = "user1"
	enriched.ValidatedLog.RawLog.EventType = "click"
	enriched.ValidatedLog.RawLog.Value = 10.0
	enriched.ValidatedLog.IsValid = true

	input := make(chan interface{}, 10)
	input <- enriched
	close(input)

	output := aggregator.Process(context.Background(), input)

	select {
	case <-output:
	case <-time.After(2 * time.Second):
		t.Error("Таймаут: результаты не были сброшены")
	}
}
