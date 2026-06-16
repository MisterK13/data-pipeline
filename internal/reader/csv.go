package reader

import (
	"context"
	"data-pipeline/internal/model"
	"data-pipeline/pkg/pool"
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"
)

type CSVReader struct {
	filename  string
	batchSize int
	hasHeader bool
	separator rune
	columns   map[string]int
}

type CSVReaderOption func(*CSVReader)

func WithHeader(hasHeader bool) CSVReaderOption {
	return func(r *CSVReader) {
		r.hasHeader = hasHeader
	}
}

func WithSeparator(sep rune) CSVReaderOption {
	return func(r *CSVReader) {
		r.separator = sep
	}
}
func NewCSVReader(filename string, batchSize int, opts ...CSVReaderOption) *CSVReader {
	if batchSize <= 0 {
		batchSize = 100
	}

	r := &CSVReader{
		filename:  filename,
		batchSize: batchSize,
		hasHeader: true,
		separator: ',',
		columns:   make(map[string]int),
	}

	for _, opt := range opts {
		opt(r)
	}

	return r
}

func (r *CSVReader) Read(ctx context.Context) (<-chan *model.RawLog, <-chan error) {
	out := make(chan *model.RawLog, r.batchSize)
	errCh := make(chan error, 1)

	go func() {
		defer close(out)
		defer close(errCh)

		file, err := os.Open(r.filename)
		if err != nil {
			errCh <- fmt.Errorf("не удалось открыть CSV файл: %w", err)
			return
		}
		defer file.Close()

		csvReader := csv.NewReader(file)
		csvReader.Comma = r.separator
		csvReader.FieldsPerRecord = -1
		csvReader.TrimLeadingSpace = true

		if err := r.processHeader(csvReader); err != nil {
			errCh <- err
			return
		}

		lineNum := 1
		if r.hasHeader {
			lineNum = 2
		}

		for {
			select {
			case <-ctx.Done():
				errCh <- ctx.Err()
				return
			default:
			}

			record, err := csvReader.Read()
			if err == io.EOF {
				return
			}
			if err != nil {
				errCh <- fmt.Errorf("ошибка чтения CSV строки %d: %w", lineNum, err)
				return
			}

			rawLog, err := r.parseRecord(record, lineNum)
			if err != nil {
				errCh <- fmt.Errorf("ошибка парсинга строки %d: %w", lineNum, err)
				return
			}

			select {
			case out <- rawLog:
			case <-ctx.Done():
				pool.PutRawLog(rawLog)
				errCh <- ctx.Err()
				return
			}

			lineNum++
		}
	}()

	return out, errCh
}

func (r *CSVReader) processHeader(csvReader *csv.Reader) error {
	if !r.hasHeader {
		r.columns = map[string]int{
			"id":         0,
			"user_id":    1,
			"event_type": 2,
			"value":      3,
			"timestamp":  4,
		}
		return nil
	}

	header, err := csvReader.Read()
	if err != nil {
		if err == io.EOF {
			return fmt.Errorf("CSV файл пуст или не содержит заголовка")
		}
		return fmt.Errorf("ошибка чтения заголовка CSV: %w", err)
	}

	requiredColumns := []string{"id", "user_id", "event_type", "value", "timestamp"}
	for i, col := range header {
		col = strings.TrimSpace(strings.ToLower(col))
		r.columns[col] = i
	}

	for _, required := range requiredColumns {
		if _, ok := r.columns[required]; !ok {
			return fmt.Errorf("обязательная колонка '%s' не найдена в CSV заголовке", required)
		}
	}

	return nil
}

func (r *CSVReader) parseRecord(record []string, lineNum int) (*model.RawLog, error) {
	rawLog := pool.GetRawLog()

	getField := func(colName string) string {
		idx, ok := r.columns[colName]
		if !ok || idx >= len(record) {
			return ""
		}
		return strings.TrimSpace(record[idx])
	}

	rawLog.ID = getField("id")
	if rawLog.ID == "" {
		pool.PutRawLog(rawLog)
		return nil, fmt.Errorf("ID не может быть пустым")
	}

	rawLog.UserID = getField("user_id")
	if rawLog.UserID == "" {
		pool.PutRawLog(rawLog)
		return nil, fmt.Errorf("user_id не может быть пустым")
	}

	rawLog.EventType = getField("event_type")
	if rawLog.EventType == "" {
		pool.PutRawLog(rawLog)
		return nil, fmt.Errorf("event_type не может быть пустым")
	}

	valueStr := getField("value")
	if valueStr == "" {
		pool.PutRawLog(rawLog)
		return nil, fmt.Errorf("value не может быть пустым")
	}

	value, err := strconv.ParseFloat(valueStr, 64)
	if err != nil {
		pool.PutRawLog(rawLog)
		return nil, fmt.Errorf("некорректное значение value: %w", err)
	}
	rawLog.Value = value

	timestampStr := getField("timestamp")
	if timestampStr == "" {
		pool.PutRawLog(rawLog)
		return nil, fmt.Errorf("timestamp не может быть пустым")
	}

	var timestamp time.Time
	formats := []string{
		time.RFC3339,
		"2006-01-02 15:04:05",
		"2006-01-02T15:04:05",
		"2006-01-02",
	}

	parsed := false
	for _, format := range formats {
		timestamp, err = time.Parse(format, timestampStr)
		if err == nil {
			parsed = true
			break
		}
	}

	if !parsed {
		pool.PutRawLog(rawLog)
		return nil, fmt.Errorf("некорректный формат timestamp: %s", timestampStr)
	}
	rawLog.Timestamp = timestamp

	return rawLog, nil
}
