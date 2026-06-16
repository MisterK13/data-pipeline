package writer

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"data-pipeline/internal/model"
)

type Writer interface {
	Write(ctx context.Context, results <-chan interface{}) <-chan error
	Name() string
}

type BaseWriter struct {
	filename  string
	batchSize int
	buffer    []interface{}
	mu        sync.Mutex
}

type JSONWriter struct {
	BaseWriter
	prettyPrint bool
}

type CSVWriter struct {
	BaseWriter
	separator rune
}

type ConsoleWriter struct {
	BaseWriter
	verbose bool
}

type WriterOption func(interface{})

func WithPrettyPrint(pretty bool) WriterOption {
	return func(w interface{}) {
		if jw, ok := w.(*JSONWriter); ok {
			jw.prettyPrint = pretty
		}
	}
}

func WithCSVSeparator(sep rune) WriterOption {
	return func(w interface{}) {
		if cw, ok := w.(*CSVWriter); ok {
			cw.separator = sep
		}
	}
}

func WithVerbose(verbose bool) WriterOption {
	return func(w interface{}) {
		if cw, ok := w.(*ConsoleWriter); ok {
			cw.verbose = verbose
		}
	}
}

func NewJSONWriter(filename string, batchSize int, opts ...WriterOption) *JSONWriter {
	w := &JSONWriter{
		BaseWriter: BaseWriter{
			filename:  filename,
			batchSize: batchSize,
			buffer:    make([]interface{}, 0, batchSize),
		},
		prettyPrint: false,
	}

	for _, opt := range opts {
		opt(w)
	}

	return w
}

func NewCSVWriter(filename string, batchSize int, opts ...WriterOption) *CSVWriter {
	w := &CSVWriter{
		BaseWriter: BaseWriter{
			filename:  filename,
			batchSize: batchSize,
			buffer:    make([]interface{}, 0, batchSize),
		},
		separator: ',',
	}

	for _, opt := range opts {
		opt(w)
	}

	return w
}

func NewConsoleWriter(batchSize int, opts ...WriterOption) *ConsoleWriter {
	w := &ConsoleWriter{
		BaseWriter: BaseWriter{
			filename:  "console",
			batchSize: batchSize,
			buffer:    make([]interface{}, 0, batchSize),
		},
		verbose: true,
	}

	for _, opt := range opts {
		opt(w)
	}

	return w
}

func (w *JSONWriter) Write(ctx context.Context, results <-chan interface{}) <-chan error {
	errCh := make(chan error, 1)

	go func() {
		defer close(errCh)

		dir := filepath.Dir(w.filename)
		if dir != "." && dir != "" {
			if err := os.MkdirAll(dir, 0755); err != nil {
				errCh <- fmt.Errorf("ошибка создания директории: %w", err)
				return
			}
		}

		file, err := os.Create(w.filename)
		if err != nil {
			errCh <- fmt.Errorf("ошибка создания файла: %w", err)
			return
		}
		defer file.Close()

		if _, err := file.WriteString("[\n"); err != nil {
			errCh <- err
			return
		}

		first := true
		encoder := json.NewEncoder(file)
		if w.prettyPrint {
			encoder.SetIndent("  ", "  ")
		}

		var buffer []interface{}

		for {
			select {
			case <-ctx.Done():
				w.writeBuffer(file, encoder, buffer, &first)
				return
			case result, ok := <-results:
				if !ok {
					w.writeBuffer(file, encoder, buffer, &first)
					if _, err := file.WriteString("\n]"); err != nil {
						errCh <- err
					}
					return
				}
				buffer = append(buffer, result)

				if len(buffer) >= w.batchSize {
					w.writeBuffer(file, encoder, buffer, &first)
					buffer = make([]interface{}, 0, w.batchSize)
				}
			}
		}
	}()

	return errCh
}

func (w *JSONWriter) writeBuffer(file *os.File, encoder *json.Encoder, buffer []interface{}, first *bool) {
	for _, item := range buffer {
		if !*first {
			if _, err := file.WriteString(",\n"); err != nil {
				return
			}
		}
		*first = false

		if err := encoder.Encode(item); err != nil {
			return
		}
	}
}

func (w *CSVWriter) Write(ctx context.Context, results <-chan interface{}) <-chan error {
	errCh := make(chan error, 1)

	go func() {
		defer close(errCh)

		dir := filepath.Dir(w.filename)
		if dir != "." && dir != "" {
			if err := os.MkdirAll(dir, 0755); err != nil {
				errCh <- fmt.Errorf("ошибка создания директории: %w", err)
				return
			}
		}

		file, err := os.Create(w.filename)
		if err != nil {
			errCh <- fmt.Errorf("ошибка создания файла: %w", err)
			return
		}
		defer file.Close()

		writer := csv.NewWriter(file)
		writer.Comma = w.separator
		defer writer.Flush()

		header := []string{"user_id", "event_type", "total_value", "event_count", "last_seen"}
		if err := writer.Write(header); err != nil {
			errCh <- fmt.Errorf("ошибка записи заголовка CSV: %w", err)
			return
		}

		for {
			select {
			case <-ctx.Done():
				return
			case result, ok := <-results:
				if !ok {
					return
				}

				aggResult, ok := result.(*model.AggregatedResult)
				if !ok {
					continue
				}

				record := []string{
					aggResult.UserID,
					aggResult.EventType,
					fmt.Sprintf("%.2f", aggResult.TotalValue),
					fmt.Sprintf("%d", aggResult.EventCount),
					aggResult.LastSeen.Format(time.RFC3339),
				}

				if err := writer.Write(record); err != nil {
					errCh <- fmt.Errorf("ошибка записи CSV строки: %w", err)
					return
				}
			}
		}
	}()

	return errCh
}

func (w *ConsoleWriter) Write(ctx context.Context, results <-chan interface{}) <-chan error {
	errCh := make(chan error, 1)

	go func() {
		defer close(errCh)

		var totalEvents int
		var totalValue float64
		var resultCount int

		for {
			select {
			case <-ctx.Done():
				log.Printf(" ConsoleWriter: получен сигнал отмены")
				fmt.Printf("\n Итоговая статистика:\n")
				fmt.Printf("   Всего событий: %d\n", totalEvents)
				fmt.Printf("   Общая сумма: %.2f\n", totalValue)
				fmt.Printf("   Получено результатов: %d\n", resultCount)
				return
			case result, ok := <-results:
				if !ok {
					log.Printf(" ConsoleWriter: канал результатов закрыт")
					fmt.Printf("\n Итоговая статистика:\n")
					fmt.Printf("   Всего событий: %d\n", totalEvents)
					fmt.Printf("   Общая сумма: %.2f\n", totalValue)
					fmt.Printf("   Получено результатов: %d\n", resultCount)
					return
				}

				resultCount++
				aggResult, ok := result.(*model.AggregatedResult)
				if !ok {
					log.Printf(" ConsoleWriter: получены данные неверного типа")
					continue
				}

				totalEvents += aggResult.EventCount
				totalValue += aggResult.TotalValue

				if w.verbose {
					fmt.Printf(" [%s] Result #%d: User: %s | Type: %s | Count: %d | Total: %.2f | Last: %s\n",
						time.Now().Format("15:04:05"),
						resultCount,
						aggResult.UserID,
						aggResult.EventType,
						aggResult.EventCount,
						aggResult.TotalValue,
						aggResult.LastSeen.Format("15:04:05"),
					)
				}
			}
		}
	}()

	return errCh
}

func (w *JSONWriter) Name() string {
	return fmt.Sprintf("JSONWriter(%s)", w.filename)
}

func (w *CSVWriter) Name() string {
	return fmt.Sprintf("CSVWriter(%s)", w.filename)
}

func (w *ConsoleWriter) Name() string {
	return "ConsoleWriter"
}

type MultiWriter struct {
	writers []Writer
}

func NewMultiWriter(writers ...Writer) *MultiWriter {
	return &MultiWriter{writers: writers}
}

func (m *MultiWriter) Write(ctx context.Context, results <-chan interface{}) <-chan error {
	errCh := make(chan error, len(m.writers))
	var wg sync.WaitGroup

	for _, writer := range m.writers {
		wg.Add(1)

		resultsCopy := make(chan interface{})

		go func(w Writer, rc chan interface{}) {
			defer wg.Done()
			defer close(rc)

			for result := range results {
				select {
				case rc <- result:
				case <-ctx.Done():
					return
				}
			}
		}(writer, resultsCopy)

		go func(w Writer, rc chan interface{}) {
			errs := w.Write(ctx, rc)
			for err := range errs {
				errCh <- fmt.Errorf("%s: %w", w.Name(), err)
			}
		}(writer, resultsCopy)
	}

	go func() {
		wg.Wait()
		close(errCh)
	}()

	return errCh
}
