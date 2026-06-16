package processor

import (
	"context"
	"testing"
	"time"

	"data-pipeline/pkg/pool"
)

type TestStage struct {
	name      string
	delay     time.Duration
	shouldErr bool
}

func (t *TestStage) Name() string {
	return t.name
}

func (t *TestStage) Process(ctx context.Context, input <-chan interface{}) <-chan interface{} {
	output := make(chan interface{})

	go func() {
		defer close(output)

		for {
			select {
			case <-ctx.Done():
				return
			case data, ok := <-input:
				if !ok {
					return
				}

				if t.delay > 0 {
					time.Sleep(t.delay)
				}

				if t.shouldErr {
					continue
				}

				select {
				case output <- data:
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	return output
}

func TestPipeline_Basic(t *testing.T) {
	stage1 := &TestStage{name: "Stage1"}
	stage2 := &TestStage{name: "Stage2", delay: 10 * time.Millisecond}

	pipeline := NewPipeline("Test Pipeline", stage1, stage2)

	input := make(chan interface{}, 3)
	input <- 1
	input <- 2
	input <- 3
	close(input)

	output := pipeline.Run(context.Background(), input)

	results := make([]interface{}, 0)
	for data := range output {
		results = append(results, data)
	}

	if len(results) != 3 {
		t.Errorf("Ожидается 3 результата, получено %d", len(results))
	}

	metrics := pipeline.GetMetrics()
	if len(metrics.StageStats) != 2 {
		t.Errorf("Ожидается 2 стадии, получено %d", len(metrics.StageStats))
	}
}

func TestPipeline_ContextCancel(t *testing.T) {
	stage1 := &TestStage{name: "Stage1", delay: 100 * time.Millisecond}

	pipeline := NewPipeline("Test Pipeline", stage1)

	ctx, cancel := context.WithCancel(context.Background())

	input := make(chan interface{})
	go func() {
		defer close(input)
		for i := 0; i < 10; i++ {
			input <- i
		}
	}()

	output := pipeline.Run(ctx, input)

	time.Sleep(50 * time.Millisecond)
	cancel()

	count := 0
	for range output {
		count++
	}

	if count >= 10 {
		t.Errorf("Ожидается менее 10 обработанных, получено %d", count)
	}
}

func TestPipeline_AddStage(t *testing.T) {
	pipeline := NewPipeline("Test Pipeline")

	stage1 := &TestStage{name: "Stage1"}
	pipeline.AddStage(stage1)

	stage2 := &TestStage{name: "Stage2"}
	pipeline.AddStage(stage2)

	if len(pipeline.stages) != 2 {
		t.Errorf("Ожидается 2 стадии, получено %d", len(pipeline.stages))
	}
}

func BenchmarkPipeline(b *testing.B) {
	validator := NewValidatorStage()
	mockAPI := NewMockAPI()
	defer mockAPI.Close()

	enricher := NewEnricherStage(mockAPI.URL(),
		WithRateLimit(1000, 1000),
		WithCacheSize(100),
	)

	aggregator := NewAggregatorStage(WithFlushCount(1000))

	pipeline := NewPipeline("Bench Pipeline",
		validator,
		enricher,
		aggregator,
	)

	input := make(chan interface{}, b.N)
	for i := 0; i < b.N; i++ {
		rawLog := pool.GetRawLog()
		rawLog.ID = "123"
		rawLog.UserID = "user_001"
		rawLog.EventType = "click"
		rawLog.Value = 1.5
		rawLog.Timestamp = time.Now()
		input <- rawLog
	}
	close(input)

	b.ResetTimer()

	output := pipeline.Run(context.Background(), input)

	count := 0
	for range output {
		count++
	}

	b.StopTimer()

	if count != b.N {
		b.Errorf("Ожидается %d результатов, получено %d", b.N, count)
	}
}
