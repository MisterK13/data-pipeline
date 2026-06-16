package writer

import (
	"context"
	"os"
	"testing"
	"time"

	"data-pipeline/internal/model"
)

func TestJSONWriter(t *testing.T) {
	tmpFile := "test_output.json"
	defer os.Remove(tmpFile)

	writer := NewJSONWriter(tmpFile, 10, WithPrettyPrint(true))

	results := make(chan interface{}, 2)
	results <- &model.AggregatedResult{
		UserID:     "user1",
		EventType:  "click",
		TotalValue: 100.5,
		EventCount: 5,
		LastSeen:   time.Now(),
	}
	close(results)

	errCh := writer.Write(context.Background(), results)

	if err := <-errCh; err != nil {
		t.Errorf("Ошибка записи: %v", err)
	}

	if _, err := os.Stat(tmpFile); os.IsNotExist(err) {
		t.Error("Файл не создан")
	}
}

func TestMultiWriter(t *testing.T) {
	jsonFile := "test_multi.json"
	csvFile := "test_multi.csv"
	defer os.Remove(jsonFile)
	defer os.Remove(csvFile)

	jsonWriter := NewJSONWriter(jsonFile, 10)
	csvWriter := NewCSVWriter(csvFile, 10)

	multiWriter := NewMultiWriter(jsonWriter, csvWriter)

	results := make(chan interface{}, 2)
	results <- &model.AggregatedResult{
		UserID:     "user1",
		EventType:  "click",
		TotalValue: 50.0,
		EventCount: 3,
		LastSeen:   time.Now(),
	}
	close(results)

	errCh := multiWriter.Write(context.Background(), results)

	for err := range errCh {
		if err != nil {
			t.Errorf("Ошибка записи: %v", err)
		}
	}

	if _, err := os.Stat(jsonFile); os.IsNotExist(err) {
		t.Error("JSON файл не создан")
	}
	if _, err := os.Stat(csvFile); os.IsNotExist(err) {
		t.Error("CSV файл не создан")
	}
}
