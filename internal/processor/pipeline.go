package processor

import (
	"context"
	"fmt"
	"sync"
	"time"

	"data-pipeline/internal/model"
)

type PipelineStage interface {
	Process(ctx context.Context, input <-chan interface{}) <-chan interface{}
	Name() string
}

type Pipeline struct {
	stages  []PipelineStage
	metrics *PipelineMetrics
	mu      sync.RWMutex
	name    string
}

type PipelineMetrics struct {
	mu             sync.RWMutex
	StageStats     map[string]*StageStats
	StartTime      time.Time
	EndTime        time.Time
	TotalProcessed int64
}

type StageStats struct {
	Name         string
	InputCount   int64
	OutputCount  int64
	ErrorCount   int64
	StartTime    time.Time
	EndTime      time.Time
	AvgLatency   time.Duration
	TotalLatency time.Duration
}

func NewPipeline(name string, stages ...PipelineStage) *Pipeline {
	p := &Pipeline{
		stages: stages,
		metrics: &PipelineMetrics{
			StageStats: make(map[string]*StageStats),
			StartTime:  time.Now(),
		},
		name: name,
	}

	for _, stage := range stages {
		p.metrics.StageStats[stage.Name()] = &StageStats{
			Name:      stage.Name(),
			StartTime: time.Now(),
		}
	}

	return p
}

func (p *Pipeline) AddStage(stage PipelineStage) *Pipeline {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.stages = append(p.stages, stage)
	p.metrics.StageStats[stage.Name()] = &StageStats{
		Name:      stage.Name(),
		StartTime: time.Now(),
	}

	return p
}

func (p *Pipeline) Run(ctx context.Context, input <-chan interface{}) <-chan interface{} {
	var currentInput <-chan interface{} = input

	for _, stage := range p.stages {
		stageName := stage.Name()
		startTime := time.Now()

		monitoredInput := p.monitorInput(ctx, currentInput, stageName)

		currentInput = stage.Process(ctx, monitoredInput)

		go p.updateStats(stageName, startTime)
	}

	return currentInput
}

func (p *Pipeline) monitorInput(ctx context.Context, input <-chan interface{}, stageName string) <-chan interface{} {
	output := make(chan interface{})

	go func() {
		defer close(output)

		stats := p.getStageStats(stageName)
		if stats == nil {
			return
		}

		for {
			select {
			case <-ctx.Done():
				return
			case data, ok := <-input:
				if !ok {
					p.updateStageStats(stageName, func(s *StageStats) {
						s.EndTime = time.Now()
					})
					return
				}

				p.updateStageStats(stageName, func(s *StageStats) {
					s.InputCount++
				})

				select {
				case output <- data:
					p.updateStageStats(stageName, func(s *StageStats) {
						s.OutputCount++
					})
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	return output
}

func (p *Pipeline) updateStats(stageName string, startTime time.Time) {
	p.updateStageStats(stageName, func(s *StageStats) {
		s.TotalLatency += time.Since(startTime)
		if s.OutputCount > 0 {
			s.AvgLatency = s.TotalLatency / time.Duration(s.OutputCount)
		}
		s.EndTime = time.Now()
	})
}

func (p *Pipeline) getStageStats(name string) *StageStats {
	p.metrics.mu.RLock()
	defer p.metrics.mu.RUnlock()
	return p.metrics.StageStats[name]
}

func (p *Pipeline) updateStageStats(name string, updateFn func(*StageStats)) {
	p.metrics.mu.Lock()
	defer p.metrics.mu.Unlock()

	if stats, ok := p.metrics.StageStats[name]; ok {
		updateFn(stats)
	}
}

func (p *Pipeline) GetMetrics() *PipelineMetrics {
	p.metrics.mu.RLock()
	defer p.metrics.mu.RUnlock()

	p.metrics.EndTime = time.Now()
	return p.metrics
}

func (p *Pipeline) PrintStats() {
	metrics := p.GetMetrics()

	fmt.Printf("\n Статистика пайплайна '%s':\n", p.name)
	fmt.Printf("   Время выполнения: %v\n", metrics.EndTime.Sub(metrics.StartTime))
	fmt.Printf("   Всего обработано: %d\n\n", metrics.TotalProcessed)

	fmt.Println("   По стадиям:")
	for name, stats := range metrics.StageStats {
		fmt.Printf("   ─── %s ───\n", name)
		fmt.Printf("       Входных: %d\n", stats.InputCount)
		fmt.Printf("       Выходных: %d\n", stats.OutputCount)
		fmt.Printf("       Ошибок: %d\n", stats.ErrorCount)
		if stats.OutputCount > 0 {
			fmt.Printf("       Средняя задержка: %v\n", stats.AvgLatency)
		}
		if !stats.EndTime.IsZero() {
			fmt.Printf("       Время выполнения: %v\n", stats.EndTime.Sub(stats.StartTime))
		}
		fmt.Println()
	}
}

type ProcessMetrics struct {
	mu             sync.RWMutex
	processedCount int64
	errorCount     int64
	totalValue     float64
	eventsByType   map[string]int64
}

func NewProcessMetrics() *ProcessMetrics {
	return &ProcessMetrics{
		eventsByType: make(map[string]int64),
	}
}

func (pm *ProcessMetrics) Record(result *model.AggregatedResult) {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	pm.processedCount += int64(result.EventCount)
	pm.totalValue += result.TotalValue
	pm.eventsByType[result.EventType] += int64(result.EventCount)
}

func (pm *ProcessMetrics) GetStats() (count int64, value float64, events map[string]int64) {
	pm.mu.RLock()
	defer pm.mu.RUnlock()

	eventsCopy := make(map[string]int64)
	for k, v := range pm.eventsByType {
		eventsCopy[k] = v
	}

	return pm.processedCount, pm.totalValue, eventsCopy
}
