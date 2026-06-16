package reader

import (
	"context"
	"data-pipeline/internal/model"
	"data-pipeline/pkg/pool"
	"fmt"
	"os"
	"testing"
)

func TestCSVReader_WithHeader(t *testing.T) {
	content := `id,user_id,event_type,value,timestamp
1,user_001,click,1.5,2026-05-20T10:00:00Z
2,user_002,purchase,99.99,2026-05-20T10:05:00Z
3,user_003,view,0.5,2026-05-20T10:10:00Z`

	tmpFile := createTempFileCSV(t, content, "*.csv")
	defer os.Remove(tmpFile)

	reader := NewCSVReader(tmpFile, 10, WithHeader(true), WithSeparator(','))
	ctx := context.Background()

	logs, errCh := reader.Read(ctx)

	var results []*model.RawLog
	for log := range logs {
		results = append(results, log)
		defer pool.PutRawLog(log)
	}

	if err := <-errCh; err != nil {
		t.Fatalf("Ошибка чтения: %v", err)
	}

	if len(results) != 3 {
		t.Errorf("Ожидалось 3 объекта, получено %d", len(results))
	}

	if results[0].ID != "1" || results[0].UserID != "user_001" {
		t.Errorf("Некорректные данные первого объекта: %+v", results[0])
	}

	expectedValue := 99.99
	if results[1].Value != expectedValue {
		t.Errorf("Ожидалось значение %f, получено %f", expectedValue, results[1].Value)
	}
}

func TestCSVReader_WithoutHeader(t *testing.T) {
	content := `1,user_001,click,1.5,2026-05-20T10:00:00Z
2,user_002,purchase,99.99,2026-05-20T10:05:00Z`

	tmpFile := createTempFileCSV(t, content, "*.csv")
	defer os.Remove(tmpFile)

	reader := NewCSVReader(tmpFile, 10, WithHeader(false), WithSeparator(','))
	ctx := context.Background()

	logs, errCh := reader.Read(ctx)

	var results []*model.RawLog
	for log := range logs {
		results = append(results, log)
		defer pool.PutRawLog(log)
	}

	if err := <-errCh; err != nil {
		t.Fatalf("Ошибка чтения: %v", err)
	}

	if len(results) != 2 {
		t.Errorf("Ожидалось 2 объекта, получено %d", len(results))
	}
}

func TestCSVReader_WrongSeparator(t *testing.T) {
	content := `id;user_id;event_type;value;timestamp
1;user_001;click;1.5;2026-05-20T10:00:00Z`

	tmpFile := createTempFileCSV(t, content, "*.csv")
	defer os.Remove(tmpFile)

	reader := NewCSVReader(tmpFile, 10, WithHeader(true), WithSeparator(';'))
	ctx := context.Background()

	logs, errCh := reader.Read(ctx)

	var results []*model.RawLog
	for log := range logs {
		results = append(results, log)
		defer pool.PutRawLog(log)
	}

	if err := <-errCh; err != nil {
		t.Fatalf("Ошибка чтения с разделителем ';': %v", err)
	}

	if len(results) != 1 {
		t.Errorf("Ожидался 1 объект, получено %d", len(results))
	}
}

func TestCSVReader_InvalidData(t *testing.T) {
	content := `id,user_id,event_type,value,timestamp
1,user_001,click,invalid,2026-05-20T10:00:00Z`

	tmpFile := createTempFileCSV(t, content, "*.csv")
	defer os.Remove(tmpFile)

	reader := NewCSVReader(tmpFile, 10, WithHeader(true), WithSeparator(','))
	ctx := context.Background()

	_, errCh := reader.Read(ctx)

	err := <-errCh
	if err == nil {
		t.Error("Ожидалась ошибка при некорректном значении value")
	}
}

func BenchmarkCSVReader(b *testing.B) {
	tmpFile, err := os.CreateTemp("", "bench_*.csv")
	if err != nil {
		b.Fatal(err)
	}
	defer os.Remove(tmpFile.Name())

	tmpFile.WriteString("id,user_id,event_type,value,timestamp\n")

	for i := 0; i < 10000; i++ {
		tmpFile.WriteString(fmt.Sprintf("%d,user_%d,click,1.5,2026-05-20T10:00:00Z\n", i, i))
	}
	tmpFile.Close()

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		reader := NewCSVReader(tmpFile.Name(), 100, WithHeader(true), WithSeparator(','))
		ctx := context.Background()

		logs, errCh := reader.Read(ctx)

		count := 0
		for range logs {
			count++
		}

		if err := <-errCh; err != nil {
			b.Fatalf("Ошибка: %v", err)
		}

		if count != 10000 {
			b.Errorf("Ожидалось 10000 объектов, получено %d", count)
		}
	}
}

func createTempFileCSV(t *testing.T, content, pattern string) string {
	tmpFile, err := os.CreateTemp("", pattern)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := tmpFile.Write([]byte(content)); err != nil {
		t.Fatal(err)
	}
	tmpFile.Close()

	return tmpFile.Name()
}
