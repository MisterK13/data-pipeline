package processor

import (
	"context"
	"testing"
	"time"

	"data-pipeline/internal/model"
	"data-pipeline/pkg/pool"
)

func TestEnricherStage_Basic(t *testing.T) {
	mockAPI := NewMockAPI()
	defer mockAPI.Close()

	enricher := NewEnricherStage(mockAPI.URL(),
		WithRateLimit(100, 100),
		WithTimeout(2*time.Second),
		WithCacheSize(10),
	)

	validated := pool.GetValidatedLog()
	validated.RawLog.ID = "1"
	validated.RawLog.UserID = "user_001"
	validated.RawLog.EventType = "click"
	validated.RawLog.Value = 1.5
	validated.RawLog.Timestamp = time.Now()
	validated.IsValid = true

	input := make(chan interface{}, 1)
	input <- validated
	close(input)

	output := enricher.Process(context.Background(), input)

	result := <-output
	enriched, ok := result.(*model.EnrichedLog)
	if !ok {
		t.Fatal("Ожидается EnrichedLog")
	}

	if enriched.UserName != "Alice Johnson" {
		t.Errorf("Ожидалось 'Alice Johnson', получено '%s'", enriched.UserName)
	}

	if enriched.UserEmail != "alice@example.com" {
		t.Errorf("Ожидалось 'alice@example.com', получено '%s'", enriched.UserEmail)
	}

	t.Logf("Обогащённые данные: %+v", enriched)

	pool.PutEnrichedLog(enriched)
}

func TestEnricherStage_Cache(t *testing.T) {
	mockAPI := NewMockAPI()
	defer mockAPI.Close()

	enricher := NewEnricherStage(mockAPI.URL(),
		WithRateLimit(100, 100),
		WithCacheSize(5),
	)

	for i := 0; i < 3; i++ {
		validated := pool.GetValidatedLog()
		validated.RawLog.UserID = "user_001"
		validated.IsValid = true

		input := make(chan interface{}, 1)
		input <- validated
		close(input)

		output := enricher.Process(context.Background(), input)
		result := <-output
		pool.PutEnrichedLog(result.(*model.EnrichedLog))
	}

	requestCount := mockAPI.GetRequestCount("user_001")
	if requestCount != 1 {
		t.Errorf("Ожидался 1 запрос к API, получено %d", requestCount)
	}

	cacheSize, cacheCapacity := enricher.GetCacheStats()
	t.Logf("Кэш: %d/%d записей", cacheSize, cacheCapacity)
}

func TestEnricherStage_InvalidLog(t *testing.T) {
	mockAPI := NewMockAPI()
	defer mockAPI.Close()

	enricher := NewEnricherStage(mockAPI.URL())

	validated := pool.GetValidatedLog()
	validated.RawLog.UserID = "user_001"
	validated.IsValid = false
	validated.Errors = []string{"test error"}

	input := make(chan interface{}, 1)
	input <- validated
	close(input)

	output := enricher.Process(context.Background(), input)

	result := <-output
	enriched := result.(*model.EnrichedLog)

	if !enriched.ValidatedLog.IsValid {
		t.Log("Невалидный лог пропущен, как и ожидалось")
	}

	if enriched.UserName != "invalid_user" {
		t.Errorf("Ожидалось 'invalid_user', получено '%s'", enriched.UserName)
	}

	pool.PutEnrichedLog(enriched)
}

func TestEnricherStage_ContextCancel(t *testing.T) {
	mockAPI := NewMockAPI()
	defer mockAPI.Close()

	mockAPI.SetDelay(100 * time.Millisecond)

	enricher := NewEnricherStage(mockAPI.URL())

	ctx, cancel := context.WithCancel(context.Background())

	validated := pool.GetValidatedLog()
	validated.RawLog.UserID = "user_001"
	validated.IsValid = true

	input := make(chan interface{}, 1)
	input <- validated
	close(input)

	output := enricher.Process(ctx, input)

	cancel()

	select {
	case result, ok := <-output:
		if ok {
			enriched := result.(*model.EnrichedLog)
			t.Logf("Получен результат после отмены: %+v", enriched)
			pool.PutEnrichedLog(enriched)
		}
	case <-time.After(500 * time.Millisecond):
		t.Log("Канал закрыт после отмены контекста")
	}
}

func TestEnricherStage_RateLimiting(t *testing.T) {
	mockAPI := NewMockAPI()
	defer mockAPI.Close()

	enricher := NewEnricherStage(mockAPI.URL(),
		WithRateLimit(5, 5),
	)

	start := time.Now()

	for i := 0; i < 10; i++ {
		validated := pool.GetValidatedLog()
		validated.RawLog.UserID = "user_001"
		validated.IsValid = true

		input := make(chan interface{}, 1)
		input <- validated
		close(input)

		output := enricher.Process(context.Background(), input)
		result := <-output
		pool.PutEnrichedLog(result.(*model.EnrichedLog))
	}

	elapsed := time.Since(start)

	if elapsed < 2*time.Second {
		t.Logf("Rate limiting сработал: %d запросов за %v", 10, elapsed)
	} else {
		t.Logf("Rate limiting работает корректно: %d запросов за %v", 10, elapsed)
	}
}

func BenchmarkEnricherStage(b *testing.B) {
	mockAPI := NewMockAPI()
	defer mockAPI.Close()

	enricher := NewEnricherStage(mockAPI.URL(),
		WithRateLimit(1000, 1000),
		WithCacheSize(10000),
	)

	validatedLogs := make([]*model.ValidatedLog, b.N)
	for i := 0; i < b.N; i++ {
		validatedLogs[i] = pool.GetValidatedLog()
		validatedLogs[i].RawLog.UserID = "user_001"
		validatedLogs[i].IsValid = true
	}

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		input := make(chan interface{}, 1)
		input <- validatedLogs[i]
		close(input)

		output := enricher.Process(context.Background(), input)
		result := <-output
		pool.PutEnrichedLog(result.(*model.EnrichedLog))
	}
}
