package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	"data-pipeline/internal/model"
	"data-pipeline/internal/processor"
	"data-pipeline/internal/reader"
	"data-pipeline/internal/writer"
)

func main() {
	filename := flag.String("file", "", "путь к входному файлу (JSON или CSV)")
	outputFile := flag.String("output", "result.json", "путь к выходному файлу")
	outputFormat := flag.String("format", "json", "формат вывода (json, csv, console)")
	batchSize := flag.Int("batch", 100, "размер батча")
	skipInvalid := flag.Bool("skip-invalid", true, "пропускать невалидные записи")
	apiURL := flag.String("api", "http://localhost:8080", "URL API для обогащения")
	cacheSize := flag.Int("cache", 1000, "размер кэша обогащения")
	rateLimit := flag.Float64("rate", 10.0, "лимит запросов в секунду к API")
	verbose := flag.Bool("verbose", false, "подробный вывод в консоль")
	flushInterval := flag.Duration("flush-interval", 5*time.Second, "интервал сброса агрегатора")
	flushCount := flag.Int("flush-count", 1000, "количество записей для сброса агрегатора")
	flag.Parse()

	if *filename == "" {
		log.Fatal("Укажите путь к файлу через -file")
	}

	if _, err := os.Stat(*filename); os.IsNotExist(err) {
		log.Fatalf("Файл не найден: %s", *filename)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	fmt.Println("Запуск пайплайна обработки данных")
	fmt.Printf("   Входной файл: %s\n", *filename)
	fmt.Printf("   Формат вывода: %s\n", *outputFormat)
	fmt.Printf("   Размер батча: %d\n\n", *batchSize)

	startTime := time.Now()

	// Стадии
	// 1. Чтение
	fmt.Println("Создание стадии чтения...")
	reader, err := reader.NewReader(*filename, *batchSize)
	if err != nil {
		log.Fatalf("Ошибка создания читалки: %v", err)
	}

	rawLogs, errCh := reader.Read(ctx)

	rawInterface := make(chan interface{})
	go func() {
		defer close(rawInterface)
		for raw := range rawLogs {
			select {
			case rawInterface <- raw:
			case <-ctx.Done():
				return
			}
		}
	}()

	// 2. Валидация
	fmt.Println("Создание стадии валидации...")
	validator := processor.NewValidatorStage(processor.WithSkipInvalid(*skipInvalid))

	idPattern, _ := processor.NewRegexPatternRule("id", `^[A-Za-z0-9_-]+$`)
	validator.AddRule(idPattern)

	allowedEvents := processor.NewValidEventTypeRule("click", "view", "purchase", "login", "logout")
	validator.AddRule(allowedEvents)

	// 3. Обогащение
	fmt.Println("Создание стадии обогащения...")
	enricher := processor.NewEnricherStage(*apiURL,
		processor.WithRateLimit(*rateLimit, int(*rateLimit)),
		processor.WithCacheSize(*cacheSize),
		processor.WithTimeout(3*time.Second),
	)

	// 4. Агрегация
	fmt.Println("Создание стадии агрегации...")
	aggregator := processor.NewAggregatorStage(
		processor.WithFlushInterval(*flushInterval),
		processor.WithFlushCount(*flushCount),
	)

	// 5. Запись
	fmt.Println("Создание стадии записи...")
	var outputWriter writer.Writer

	switch *outputFormat {
	case "json":
		outputWriter = writer.NewJSONWriter(*outputFile, *batchSize,
			writer.WithPrettyPrint(true),
		)
	case "csv":
		if *outputFile == "result.json" {
			*outputFile = "result.csv"
		}
		outputWriter = writer.NewCSVWriter(*outputFile, *batchSize,
			writer.WithCSVSeparator(','),
		)
	case "console":
		outputWriter = writer.NewConsoleWriter(*batchSize,
			writer.WithVerbose(*verbose),
		)
	default:
		log.Fatalf("Неподдерживаемый формат вывода: %s", *outputFormat)
	}

	// Пайплайн

	fmt.Println("\n Сборка и запуск пайплайна...")

	pipeline := processor.NewPipeline("Data Processing Pipeline",
		validator,
		enricher,
		aggregator,
	)

	aggregatedCh := pipeline.Run(ctx, rawInterface)

	allResults := make(chan interface{}, 100)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for result := range aggregatedCh {
			allResults <- result
		}
		close(allResults)
	}()

	writeErrCh := outputWriter.Write(ctx, allResults)

	select {
	case err := <-writeErrCh:
		if err != nil {
			log.Printf("Ошибка при записи: %v", err)
		}
	case <-ctx.Done():
		log.Println("Пайплайн остановлен пользователем")
	}

	wg.Wait()

	fmt.Println("\n Финальная статистика:")
	pipeline.PrintStats()

	// Мониторинг

	go func() {
		if err := <-errCh; err != nil {
			log.Printf("Ошибка при чтении: %v", err)
		}
	}()

	processMetrics := processor.NewProcessMetrics()

	go func() {
		for result := range aggregatedCh {
			if agg, ok := result.(*model.AggregatedResult); ok {
				processMetrics.Record(agg)
			}
		}
	}()

	select {
	case err := <-writeErrCh:
		if err != nil {
			log.Printf("Ошибка при записи: %v", err)
		}
	case <-ctx.Done():
		log.Println("Пайплайн остановлен пользователем")
	}

	elapsed := time.Since(startTime)

	// Статистика

	pipeline.PrintStats()
	count, value, eventsByType := processMetrics.GetStats()

	fmt.Printf("\n Итоговая статистика обработки:\n")
	fmt.Printf("   Всего событий: %d\n", count)
	fmt.Printf("   Общая сумма: %.2f\n", value)
	fmt.Printf("   Распределение по типам:\n")
	for eventType, cnt := range eventsByType {
		fmt.Printf("      %s: %d (%.1f%%)\n", eventType, cnt, float64(cnt)*100/float64(count))
	}

	cacheUsed, cacheCapacity := enricher.GetCacheStats()
	fmt.Printf("\n Статистика кэша обогащения:\n")
	fmt.Printf("   Записей в кэше: %d/%d\n", cacheUsed, cacheCapacity)
	if cacheCapacity > 0 {
		cacheEfficiency := float64(cacheUsed) / float64(cacheCapacity) * 100
		fmt.Printf("   Эффективность: %.1f%%\n", cacheEfficiency)
	}

	fmt.Printf("\n Общее время выполнения: %v\n", elapsed)

	if *outputFormat != "console" && *outputFile != "" {
		fmt.Printf("Результат сохранён в: %s\n", *outputFile)
	}
}
