package processor

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"data-pipeline/internal/model"
	"data-pipeline/pkg/pool"

	"golang.org/x/time/rate"
)

type EnricherStage struct {
	client      *http.Client
	apiURL      string
	apiKey      string
	rateLimiter *rate.Limiter
	cache       *EnricherCache
	batchSize   int
	mu          sync.RWMutex
}

type EnricherOption func(*EnricherStage)

func WithAPIKey(key string) EnricherOption {
	return func(e *EnricherStage) {
		e.apiKey = key
	}
}

func WithRateLimit(requestsPerSecond float64, burst int) EnricherOption {
	return func(e *EnricherStage) {
		e.rateLimiter = rate.NewLimiter(rate.Limit(requestsPerSecond), burst)
	}
}

func WithCacheSize(size int) EnricherOption {
	return func(e *EnricherStage) {
		e.cache = NewEnricherCache(size)
	}
}

func WithTimeout(timeout time.Duration) EnricherOption {
	return func(e *EnricherStage) {
		e.client.Timeout = timeout
	}
}

func NewEnricherStage(apiURL string, opts ...EnricherOption) *EnricherStage {
	e := &EnricherStage{
		client: &http.Client{
			Timeout: 5 * time.Second,
		},
		apiURL:      strings.TrimSuffix(apiURL, "/"),
		rateLimiter: rate.NewLimiter(rate.Limit(10), 10),
		cache:       NewEnricherCache(1000),
		batchSize:   100,
	}

	for _, opt := range opts {
		opt(e)
	}

	return e
}

type EnrichResponse struct {
	UserID    string `json:"user_id"`
	UserName  string `json:"user_name"`
	UserEmail string `json:"user_email"`
	UserCity  string `json:"user_city"`
	UserAge   int    `json:"user_age"`
}

type EnricherCache struct {
	cache map[string]*EnrichResponse
	mu    sync.RWMutex
	size  int
	lru   []string
}

func NewEnricherCache(size int) *EnricherCache {
	return &EnricherCache{
		cache: make(map[string]*EnrichResponse),
		size:  size,
		lru:   make([]string, 0, size),
	}
}

func (c *EnricherCache) Get(userID string) (*EnrichResponse, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	data, exists := c.cache[userID]
	if exists {
		c.updateLRU(userID)
	}
	return data, exists
}

func (c *EnricherCache) Set(userID string, data *EnrichResponse) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if len(c.cache) >= c.size {
		if len(c.lru) > 0 {
			oldest := c.lru[0]
			delete(c.cache, oldest)
			c.lru = c.lru[1:]
		}
	}

	c.cache[userID] = data
	c.updateLRU(userID)
}

func (c *EnricherCache) updateLRU(userID string) {
	for i, id := range c.lru {
		if id == userID {
			c.lru = append(c.lru[:i], c.lru[i+1:]...)
			break
		}
	}
	c.lru = append(c.lru, userID)
}

func (c *EnricherCache) Stats() (size, capacity int) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.cache), c.size
}

func (e *EnricherStage) Process(ctx context.Context, input <-chan interface{}) <-chan interface{} {
	output := make(chan interface{}, e.batchSize)

	workerCount := 10
	workerPool := make(chan struct{}, workerCount)
	var wg sync.WaitGroup

	go func() {
		defer close(output)

		for {
			select {
			case <-ctx.Done():
				wg.Wait()
				return
			case data, ok := <-input:
				if !ok {
					wg.Wait()
					return
				}

				select {
				case workerPool <- struct{}{}:
				case <-ctx.Done():
					return
				}

				wg.Add(1)

				go func(data interface{}) {
					defer func() {
						<-workerPool
						wg.Done()
					}()

					validated, ok := data.(*model.ValidatedLog)
					if !ok {
						enriched := &model.EnrichedLog{
							ValidatedLog: model.ValidatedLog{
								IsValid: false,
								Errors:  []string{"неверный тип данных"},
							},
							UserName:   "unknown",
							UserEmail:  "unknown@example.com",
							EnrichedAt: time.Now(),
						}

						select {
						case output <- enriched:
						case <-ctx.Done():
						}
						return
					}

					if !validated.IsValid {
						enriched := &model.EnrichedLog{
							ValidatedLog: *validated,
							UserName:     "invalid_user",
							UserEmail:    "invalid@example.com",
							EnrichedAt:   time.Now(),
						}

						select {
						case output <- enriched:
						case <-ctx.Done():
						}
						return
					}

					enriched := e.enrich(ctx, validated)

					select {
					case output <- enriched:
					case <-ctx.Done():
					}

					pool.PutValidatedLog(validated)
				}(data)
			}
		}
	}()

	return output
}

func (e *EnricherStage) enrich(ctx context.Context, validated *model.ValidatedLog) *model.EnrichedLog {
	enriched := pool.GetEnrichedLog()
	enriched.ValidatedLog = *validated
	enriched.EnrichedAt = time.Now()

	if cachedData, ok := e.cache.Get(validated.RawLog.UserID); ok {
		enriched.UserName = cachedData.UserName
		enriched.UserEmail = cachedData.UserEmail
		return enriched
	}

	if err := e.rateLimiter.Wait(ctx); err != nil {
		enriched.UserName = "rate_limited"
		enriched.UserEmail = "rate_limited@example.com"
		return enriched
	}

	userData, err := e.fetchUserData(ctx, validated.RawLog.UserID)
	if err != nil {
		enriched.UserName = "unknown"
		enriched.UserEmail = "unknown@example.com"
		return enriched
	}

	e.cache.Set(validated.RawLog.UserID, userData)

	enriched.UserName = userData.UserName
	enriched.UserEmail = userData.UserEmail

	return enriched
}

func (e *EnricherStage) fetchUserData(ctx context.Context, userID string) (*EnrichResponse, error) {
	url := fmt.Sprintf("%s/users/%s", e.apiURL, userID)
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, fmt.Errorf("ошибка создания запроса: %w", err)
	}

	if e.apiKey != "" {
		req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", e.apiKey))
		req.Header.Set("X-API-Key", e.apiKey)
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := e.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("ошибка запроса к API: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("API вернул статус %d: %s", resp.StatusCode, string(body))
	}

	var userData EnrichResponse
	if err := json.NewDecoder(resp.Body).Decode(&userData); err != nil {
		return nil, fmt.Errorf("ошибка декодирования ответа: %w", err)
	}

	return &userData, nil
}

func (e *EnricherStage) Name() string {
	return "Enricher"
}

func (e *EnricherStage) GetCacheStats() (size, capacity int) {
	return e.cache.Stats()
}
