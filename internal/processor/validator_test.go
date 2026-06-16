package processor

import (
	"context"
	"testing"
	"time"

	"data-pipeline/internal/model"
	"data-pipeline/pkg/pool"
)

func TestValidatorStage_ValidLog(t *testing.T) {
	validator := NewValidatorStage()

	rawLog := pool.GetRawLog()
	rawLog.ID = "123"
	rawLog.UserID = "user_001"
	rawLog.EventType = "click"
	rawLog.Value = 1.5
	rawLog.Timestamp = time.Now().Add(-1 * time.Hour)

	input := make(chan interface{}, 1)
	input <- rawLog
	close(input)

	output := validator.Process(context.Background(), input)

	result := <-output
	validated, ok := result.(*model.ValidatedLog)
	if !ok {
		t.Fatal("Ожидается ValidatedLog")
	}

	if !validated.IsValid {
		t.Errorf("Лог должен быть валидным, получены ошибки: %v", validated.Errors)
	}

	if len(validated.Errors) != 0 {
		t.Errorf("Не должно быть ошибок, получено %d", len(validated.Errors))
	}

	pool.PutValidatedLog(validated)
}

func TestValidatorStage_InvalidLog(t *testing.T) {
	validator := NewValidatorStage()

	rawLog := pool.GetRawLog()
	rawLog.ID = ""
	rawLog.UserID = "user_001"
	rawLog.EventType = "click"
	rawLog.Value = -10.0
	rawLog.Timestamp = time.Now()

	input := make(chan interface{}, 1)
	input <- rawLog
	close(input)

	output := validator.Process(context.Background(), input)

	result := <-output
	validated, ok := result.(*model.ValidatedLog)
	if !ok {
		t.Fatal("Ожидается ValidatedLog")
	}

	if validated.IsValid {
		t.Error("Лог должен быть невалидным")
	}

	if len(validated.Errors) == 0 {
		t.Error("Должны быть ошибки валидации")
	}

	t.Logf("Ошибки валидации: %v", validated.Errors)
	pool.PutValidatedLog(validated)
}

func TestValidatorStage_WithCustomRules(t *testing.T) {
	validator := NewValidatorStage()

	customRule := NewCustomValidationRule("IDStartsWithPrefix", func(raw *model.RawLog) (bool, string) {
		if len(raw.ID) > 0 && raw.ID[0] != 'A' {
			return false, "ID должен начинаться с 'A'"
		}
		return true, ""
	})
	validator.AddRule(customRule)

	rawLog := pool.GetRawLog()
	rawLog.ID = "123"
	rawLog.UserID = "user_001"
	rawLog.EventType = "click"
	rawLog.Value = 1.5
	rawLog.Timestamp = time.Now()

	input := make(chan interface{}, 1)
	input <- rawLog
	close(input)

	output := validator.Process(context.Background(), input)

	result := <-output
	validated := result.(*model.ValidatedLog)

	if validated.IsValid {
		t.Error("Лог должен быть невалидным из-за кастомного правила")
	}

	found := false
	for _, err := range validated.Errors {
		if err == "IDStartsWithPrefix: ID должен начинаться с 'A'" {
			found = true
		}
	}

	if !found {
		t.Errorf("Не найдена ошибка кастомного правила. Ошибки: %v", validated.Errors)
	}

	pool.PutValidatedLog(validated)
}

func TestValidatorStage_AllowedEventTypes(t *testing.T) {
	validator := NewValidatorStage()
	validator.AddRule(NewValidEventTypeRule("click", "view"))

	testCases := []struct {
		name      string
		eventType string
		isValid   bool
	}{
		{"Разрешенный тип", "click", true},
		{"Разрешенный тип (верхний регистр)", "CLICK", true},
		{"Другой разрешенный", "view", true},
		{"Запрещенный тип", "purchase", false},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			rawLog := pool.GetRawLog()
			rawLog.ID = "123"
			rawLog.UserID = "user_001"
			rawLog.EventType = tc.eventType
			rawLog.Value = 1.5
			rawLog.Timestamp = time.Now()

			input := make(chan interface{}, 1)
			input <- rawLog
			close(input)

			output := validator.Process(context.Background(), input)
			result := <-output
			validated := result.(*model.ValidatedLog)

			if validated.IsValid != tc.isValid {
				t.Errorf("Ожидается isValid=%v, получено %v. Ошибки: %v",
					tc.isValid, validated.IsValid, validated.Errors)
			}

			pool.PutValidatedLog(validated)
		})
	}
}

func TestValidatorStage_ContextCancel(t *testing.T) {
	validator := NewValidatorStage()
	ctx, cancel := context.WithCancel(context.Background())

	input := make(chan interface{}, 1)
	output := validator.Process(ctx, input)

	rawLog := pool.GetRawLog()
	rawLog.ID = "123"
	rawLog.UserID = "user_001"
	rawLog.EventType = "click"
	rawLog.Value = 1.5
	rawLog.Timestamp = time.Now()

	input <- rawLog
	cancel()
	close(input)

	var results []interface{}
	timeout := time.After(100 * time.Millisecond)

	for {
		select {
		case result, ok := <-output:
			if !ok {
				t.Log("Канал вывода закрыт")
				goto done
			}
			results = append(results, result)
			if len(results) > 1 {
				t.Error("Получено больше одного результата после отмены контекста")
			}
		case <-timeout:
			t.Log("Таймаут ожидания - канал не закрыт, но это допустимо")
			goto done
		}
	}

done:
	for _, result := range results {
		if validated, ok := result.(*model.ValidatedLog); ok {
			pool.PutValidatedLog(validated)
		}
	}

	t.Logf("Тест завершён. Получено результатов: %d", len(results))
}

func BenchmarkValidatorStage(b *testing.B) {
	validator := NewValidatorStage()

	rawLogs := make([]*model.RawLog, b.N)
	for i := 0; i < b.N; i++ {
		rawLogs[i] = pool.GetRawLog()
		rawLogs[i].ID = "123"
		rawLogs[i].UserID = "user_001"
		rawLogs[i].EventType = "click"
		rawLogs[i].Value = 1.5
		rawLogs[i].Timestamp = time.Now()
	}

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		input := make(chan interface{}, 1)
		input <- rawLogs[i]
		close(input)

		output := validator.Process(context.Background(), input)
		result := <-output
		validated := result.(*model.ValidatedLog)

		if !validated.IsValid {
			b.Errorf("Лог должен быть валидным")
		}

		pool.PutValidatedLog(validated)
	}
}
