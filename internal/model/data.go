package model

import (
	"context"
	"time"
)

type RawLog struct {
	ID        string    `json:"id" csv:"id"`
	UserID    string    `json:"user_id" csv:"user_id"`
	EventType string    `json:"event_type" csv:"event_type"`
	Value     float64   `json:"value" csv:"value"`
	Timestamp time.Time `json:"timestamp" csv:"timestamp"`
}

type ValidatedLog struct {
	RawLog
	IsValid bool
	Errors  []string
}

type EnrichedLog struct {
	ValidatedLog
	UserName   string    `json:"user_name"`
	UserEmail  string    `json:"user_email"`
	EnrichedAt time.Time `json:"enriched_at"`
}

type AggregatedResult struct {
	UserID     string    `json:"user_id"`
	EventType  string    `json:"event_type"`
	TotalValue float64   `json:"total_value"`
	EventCount int       `json:"event_count"`
	LastSeen   time.Time `json:"last_seen"`
	UserName   string    `json:"user_name,omitempty"`
	UserEmail  string    `json:"user_email,omitempty"`
}

type PipelineStage interface {
	Process(ctx context.Context, inpute <-chan interface{}) <-chan interface{}
	Name() string
}
