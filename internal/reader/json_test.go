package reader

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"data-pipeline/internal/model"
)

func TestJSONReader_ReadArray(t *testing.T) {
	content := `[
        {"id":"1","user_id":"u1","event_type":"click","value":1.5,"timestamp":"2026-05-20T10:00:00Z"},
        {"id":"2","user_id":"u2","event_type":"view","value":0.5,"timestamp":"2026-05-20T10:01:00Z"}
    ]`

	tmpFile, err := os.CreateTemp("", "test_array_*.json")
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(tmpFile.Name())

	if _, err := tmpFile.Write([]byte(content)); err != nil {
		t.Fatal(err)
	}
	tmpFile.Close()

	reader := NewJSONReader(tmpFile.Name(), 10)
	ctx := context.Background()

	logs, errCh := reader.Read(ctx)

	var result []*model.RawLog
	for log := range logs {
		result = append(result, log)
	}

	if err := <-errCh; err != nil {
		t.Fatalf("Ошибка чтения: %v", err)
	}

	if len(result) != 2 {
		t.Errorf("Ожидалось 2 объекта, получено %d", len(result))
	}

	if result[0].ID != "1" || result[0].UserID != "u1" {
		t.Errorf("Некорректные данные первого объекта")
	}
}

func TestJSONReader_WithContextCancel(t *testing.T) {
	content := `[
        {"id":"1","user_id":"u1","event_type":"click","value":1.5},
        {"id":"2","user_id":"u2","event_type":"view","value":0.5},
        {"id":"3","user_id":"u3","event_type":"click","value":2.0}
    ]`

	tmpFile, err := os.CreateTemp("", "test_cancel_*.json")
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(tmpFile.Name())

	if _, err := tmpFile.Write([]byte(content)); err != nil {
		t.Fatal(err)
	}
	tmpFile.Close()

	reader := NewJSONReader(tmpFile.Name(), 1)
	ctx, cancel := context.WithCancel(context.Background())

	logs, errCh := reader.Read(ctx)

	<-logs
	go cancel()

	select {
	case err := <-errCh:
		if err != context.Canceled {
			t.Errorf("Ожидалась ошибка Canceled, получено %v", err)
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("Таймаут: ошибка не получена")
	}

	for range logs {
	}

}

func BenchmarkJSONReader(b *testing.B) {
	tmpFile, err := os.CreateTemp("", "bench_*.json")
	if err != nil {
		b.Fatal(err)
	}
	defer os.Remove(tmpFile.Name())

	tmpFile.WriteString("[")
	for i := 0; i < 10000; i++ {
		if i > 0 {
			tmpFile.WriteString(",")
		}
		tmpFile.WriteString(`{"id":"` + strconv.Itoa(i) + `","user_id":"user","event_type":"click","value":1.5,"timestamp":"2026-05-20T10:00:00Z"}`)
	}
	tmpFile.WriteString("]")
	tmpFile.Close()

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		reader := NewJSONReader(tmpFile.Name(), 100)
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
