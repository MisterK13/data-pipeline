package reader

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"

	"data-pipeline/internal/model"
	"data-pipeline/pkg/pool"
)

type JSONReader struct {
	filename  string
	batchSize int
}

func NewJSONReader(filename string, batchSize int) *JSONReader {
	if batchSize <= 0 {
		batchSize = 100
	}
	return &JSONReader{
		filename:  filename,
		batchSize: batchSize,
	}
}

func (r *JSONReader) Read(ctx context.Context) (<-chan *model.RawLog, <-chan error) {
	out := make(chan *model.RawLog, r.batchSize)
	errCh := make(chan error, 1)

	go func() {
		defer close(out)
		defer close(errCh)

		file, err := os.Open(r.filename)
		if err != nil {
			errCh <- fmt.Errorf("не удалось открыть файл: %w", err)
			return
		}
		defer file.Close()

		if err := r.readAsArray(ctx, file, out); err == nil {
			return
		}

		if _, err := file.Seek(0, 0); err != nil {
			errCh <- fmt.Errorf("не удалось вернуться в начало файла: %w", err)
			return
		}

		if err := r.readAsNDJSON(ctx, file, out); err != nil {
			errCh <- err
		}
	}()

	return out, errCh
}

func (r *JSONReader) readAsArray(ctx context.Context, file io.ReadSeeker, out chan<- *model.RawLog) error {
	decoder := json.NewDecoder(file)

	t, err := decoder.Token()
	if err != nil {
		return err
	}

	delim, ok := t.(json.Delim)
	if !ok || delim != '[' {
		return fmt.Errorf("ожидался массив, получен %v", t)
	}

	for decoder.More() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		rawLog := pool.GetRawLog()
		if err := decoder.Decode(rawLog); err != nil {
			pool.PutRawLog(rawLog)
			return fmt.Errorf("ошибка декодирования: %w", err)
		}

		select {
		case out <- rawLog:
		case <-ctx.Done():
			pool.PutRawLog(rawLog)
			return ctx.Err()
		}
	}

	t, err = decoder.Token()
	if err != nil {
		return err
	}

	if _, ok := t.(json.Delim); !ok {
		return fmt.Errorf("ожидалась закрывающая скобка массива, получен %v", t)
	}

	return nil
}

func (r *JSONReader) readAsNDJSON(ctx context.Context, file io.ReadSeeker, out chan<- *model.RawLog) error {
	decoder := json.NewDecoder(file)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		rawLog := pool.GetRawLog()
		if err := decoder.Decode(rawLog); err != nil {
			pool.PutRawLog(rawLog)
			if err == io.EOF {
				return nil
			}
			return fmt.Errorf("ошибка декодирования NDJSON: %w", err)
		}

		select {
		case out <- rawLog:
		case <-ctx.Done():
			pool.PutRawLog(rawLog)
			return ctx.Err()
		}
	}
}
