package reader

import (
	"context"
	"os"
	"testing"

	"data-pipeline/pkg/pool"
)

func TestIntegrationJSON(t *testing.T) {
	content := `[
        {"id":"1","user_id":"u1","event_type":"click","value":1.5,"timestamp":"2026-05-20T10:00:00Z"},
        {"id":"2","user_id":"u2","event_type":"purchase","value":99.99,"timestamp":"2026-05-20T10:05:00Z"}
    ]`

	tmpFile := createTempFile(t, content, "*.json")
	defer os.Remove(tmpFile)

	reader, err := NewReader(tmpFile, 10)
	if err != nil {
		t.Fatalf("Ошибка создания reader: %v", err)
	}

	ctx := context.Background()
	logs, errCh := reader.Read(ctx)

	count := 0
	for log := range logs {
		count++
		pool.PutRawLog(log)
	}

	if err := <-errCh; err != nil {
		t.Fatalf("Ошибка чтения: %v", err)
	}

	if count != 2 {
		t.Errorf("Ожидалось 2 записи, получено %d", count)
	}
}

func TestIntegrationCSV(t *testing.T) {
	content := `id,user_id,event_type,value,timestamp
1,user_001,click,1.5,2026-05-20T10:00:00Z
2,user_002,purchase,99.99,2026-05-20T10:05:00Z`

	tmpFile := createTempFile(t, content, "*.csv")
	defer os.Remove(tmpFile)

	reader, err := NewReader(tmpFile, 10,
		WithCSVHeader(true),
		WithCSVSeparator(','),
	)
	if err != nil {
		t.Fatalf("Ошибка создания reader: %v", err)
	}

	ctx := context.Background()
	logs, errCh := reader.Read(ctx)

	count := 0
	for log := range logs {
		count++
		pool.PutRawLog(log)
	}

	if err := <-errCh; err != nil {
		t.Fatalf("Ошибка чтения: %v", err)
	}

	if count != 2 {
		t.Errorf("Ожидалось 2 записи, получено %d", count)
	}
}

func createTempFile(t *testing.T, content, pattern string) string {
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
