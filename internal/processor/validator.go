package processor

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"time"

	"data-pipeline/internal/model"
	"data-pipeline/pkg/pool"
)

type ValidationRule interface {
	Validate(raw *model.RawLog) (bool, string)
	Name() string
}

type ValidatorStage struct {
	rules       []ValidationRule
	skipInvalid bool
}

type ValidatorOption func(*ValidatorStage)

func WithSkipInvalid(skip bool) ValidatorOption {
	return func(v *ValidatorStage) {
		v.skipInvalid = skip
	}
}

func NewValidatorStage(opts ...ValidatorOption) *ValidatorStage {
	v := &ValidatorStage{
		rules:       make([]ValidationRule, 0),
		skipInvalid: true,
	}

	for _, opt := range opts {
		opt(v)
	}

	v.AddDefaultRules()

	return v
}

func (v *ValidatorStage) AddRule(rule ValidationRule) {
	v.rules = append(v.rules, rule)
}

func (v *ValidatorStage) AddDefaultRules() {
	v.AddRule(&RequiredFieldRule{fieldName: "ID"})
	v.AddRule(&RequiredFieldRule{fieldName: "UserID"})
	v.AddRule(&RequiredFieldRule{fieldName: "EventType"})
	v.AddRule(&RequiredFieldRule{fieldName: "Value"})
	v.AddRule(&RequiredFieldRule{fieldName: "Timestamp"})
	v.AddRule(&PositiveValueRule{})
	v.AddRule(&ValidEventTypeRule{})
	v.AddRule(&TimestampNotFutureRule{})
}

func (v *ValidatorStage) Process(ctx context.Context, input <-chan interface{}) <-chan interface{} {
	output := make(chan interface{}, 100)

	go func() {
		defer close(output)

		for {
			select {
			case <-ctx.Done():
				return
			case raw, ok := <-input:
				if !ok {
					return
				}

				rawLog, ok := raw.(*model.RawLog)
				if !ok {
					validated := pool.GetValidatedLog()
					validated.IsValid = false
					validated.Errors = append(validated.Errors, "неверный тип данных")

					select {
					case output <- validated:
					case <-ctx.Done():
						pool.PutValidatedLog(validated)
						return
					}
					continue
				}

				validated := v.validate(rawLog)

				select {
				case output <- validated:
				case <-ctx.Done():
					pool.PutValidatedLog(validated)
					return
				}

				if validated.IsValid {
					pool.PutRawLog(rawLog)
				}
			}
		}
	}()

	return output
}

func (v *ValidatorStage) validate(rawLog *model.RawLog) *model.ValidatedLog {
	validated := pool.GetValidatedLog()
	validated.RawLog = *rawLog
	validated.IsValid = true
	validated.Errors = make([]string, 0)

	for _, rule := range v.rules {
		isValid, errMsg := rule.Validate(rawLog)
		if !isValid {
			validated.IsValid = false
			validated.Errors = append(validated.Errors, fmt.Sprintf("%s: %s", rule.Name(), errMsg))

			if !v.skipInvalid {
				break
			}
		}
	}

	return validated
}

func (v *ValidatorStage) Name() string {
	return "Validator"
}

type RequiredFieldRule struct {
	fieldName string
}

func (r *RequiredFieldRule) Validate(raw *model.RawLog) (bool, string) {
	switch strings.ToLower(r.fieldName) {
	case "id":
		if raw.ID == "" {
			return false, "ID не может быть пустым"
		}
	case "userid", "user_id":
		if raw.UserID == "" {
			return false, "UserID не может быть пустым"
		}
	case "eventtype", "event_type":
		if raw.EventType == "" {
			return false, "EventType не может быть пустым"
		}
	case "timestamp":
		if raw.Timestamp.IsZero() {
			return false, "Timestamp не может быть пустым"
		}
	}
	return true, ""
}

func (r *RequiredFieldRule) Name() string {
	return "RequiredField"
}

type PositiveValueRule struct{}

func (r *PositiveValueRule) Validate(raw *model.RawLog) (bool, string) {
	if raw.Value < 0 {
		return false, fmt.Sprintf("значение должно быть положительным, получено %.2f", raw.Value)
	}
	return true, ""
}

func (r *PositiveValueRule) Name() string {
	return "PositiveValue"
}

type ValidEventTypeRule struct {
	allowedTypes map[string]bool
}

func NewValidEventTypeRule(allowedTypes ...string) *ValidEventTypeRule {
	types := make(map[string]bool)
	for _, t := range allowedTypes {
		types[strings.ToLower(t)] = true
	}
	return &ValidEventTypeRule{allowedTypes: types}
}

func (r *ValidEventTypeRule) Validate(raw *model.RawLog) (bool, string) {
	if len(r.allowedTypes) == 0 {
		return true, ""
	}

	if !r.allowedTypes[strings.ToLower(raw.EventType)] {
		return false, fmt.Sprintf("недопустимый тип события: %s", raw.EventType)
	}
	return true, ""
}

func (r *ValidEventTypeRule) Name() string {
	return "ValidEventType"
}

type TimestampNotFutureRule struct{}

func (r *TimestampNotFutureRule) Validate(raw *model.RawLog) (bool, string) {
	now := time.Now()
	if raw.Timestamp.After(now) {
		return false, fmt.Sprintf("timestamp не может быть в будущем: %v", raw.Timestamp)
	}
	return true, ""
}

func (r *TimestampNotFutureRule) Name() string {
	return "TimestampNotFuture"
}

type CustomValidationRule struct {
	name     string
	validate func(*model.RawLog) (bool, string)
}

func NewCustomValidationRule(name string, fn func(*model.RawLog) (bool, string)) *CustomValidationRule {
	return &CustomValidationRule{
		name:     name,
		validate: fn,
	}
}

func (r *CustomValidationRule) Validate(raw *model.RawLog) (bool, string) {
	return r.validate(raw)
}

func (r *CustomValidationRule) Name() string {
	return r.name
}

type RegexPatternRule struct {
	fieldName string
	pattern   *regexp.Regexp
}

func NewRegexPatternRule(fieldName, pattern string) (*RegexPatternRule, error) {
	re, err := regexp.Compile(pattern)
	if err != nil {
		return nil, err
	}
	return &RegexPatternRule{
		fieldName: fieldName,
		pattern:   re,
	}, nil
}

func (r *RegexPatternRule) Validate(raw *model.RawLog) (bool, string) {
	var value string
	switch strings.ToLower(r.fieldName) {
	case "id":
		value = raw.ID
	case "userid", "user_id":
		value = raw.UserID
	case "eventtype", "event_type":
		value = raw.EventType
	default:
		return true, ""
	}

	if !r.pattern.MatchString(value) {
		return false, fmt.Sprintf("поле %s не соответствует паттерну %s: %s",
			r.fieldName, r.pattern.String(), value)
	}
	return true, ""
}

func (r *RegexPatternRule) Name() string {
	return "RegexPattern"
}
