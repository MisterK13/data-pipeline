package reader

import (
	"context"
	"data-pipeline/internal/model"
	"fmt"
	"path/filepath"
	"strings"
)

type ReaderOption func(*readerConfig)

type readerConfig struct {
	csvHasHeader bool
	csvSeparator rune
}

func WithCSVHeader(hasHeader bool) ReaderOption {
	return func(cfg *readerConfig) {
		cfg.csvHasHeader = hasHeader
	}
}

func WithCSVSeparator(sep rune) ReaderOption {
	return func(cfg *readerConfig) {
		cfg.csvSeparator = sep
	}
}

type Reader interface {
	Read(ctx context.Context) (<-chan *model.RawLog, <-chan error)
}

func NewReader(filename string, batchSize int, opts ...ReaderOption) (Reader, error) {
	cfg := &readerConfig{
		csvHasHeader: true,
		csvSeparator: ',',
	}

	for _, opt := range opts {
		opt(cfg)
	}

	if cfg.csvSeparator == 0 {
		return nil, fmt.Errorf("разделитель CSV не может быть пустым")
	}

	ext := strings.ToLower(filepath.Ext(filename))

	switch ext {
	case ".json":
		return NewJSONReader(filename, batchSize), nil
	case ".csv":
		return NewCSVReader(filename, batchSize,
			WithHeader(cfg.csvHasHeader),
			WithSeparator(cfg.csvSeparator),
		), nil
	default:
		return nil, fmt.Errorf("неподдерживаемый формат файла: %s", ext)
	}
}
