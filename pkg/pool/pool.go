package pool

import (
	"data-pipeline/internal/model"
	"sync"
	"time"
)

var (
	RawLogPool = sync.Pool{
		New: func() interface{} {
			return &model.RawLog{}
		},
	}

	ValidatedLogPool = sync.Pool{
		New: func() interface{} {
			return &model.ValidatedLog{
				Errors: make([]string, 0, 5),
			}
		},
	}

	EnrichedLogPool = sync.Pool{
		New: func() interface{} {
			return &model.EnrichedLog{
				ValidatedLog: model.ValidatedLog{
					Errors: make([]string, 0, 5),
				},
			}
		},
	}
)

func GetRawLog() *model.RawLog {
	return RawLogPool.Get().(*model.RawLog)
}

func PutRawLog(log *model.RawLog) {
	*log = model.RawLog{}
	RawLogPool.Put(log)
}

func GetValidatedLog() *model.ValidatedLog {
	validated := ValidatedLogPool.Get().(*model.ValidatedLog)
	validated.IsValid = true
	validated.Errors = validated.Errors[:0]
	return validated
}

func PutValidatedLog(validated *model.ValidatedLog) {
	validated.RawLog = model.RawLog{}
	validated.IsValid = false
	validated.Errors = validated.Errors[:0]
	ValidatedLogPool.Put(validated)
}

func GetEnrichedLog() *model.EnrichedLog {
	enriched := EnrichedLogPool.Get().(*model.EnrichedLog)
	enriched.ValidatedLog.IsValid = true
	enriched.ValidatedLog.Errors = enriched.ValidatedLog.Errors[:0]
	enriched.UserName = ""
	enriched.UserEmail = ""
	enriched.EnrichedAt = time.Time{}
	return enriched
}

func PutEnrichedLog(enriched *model.EnrichedLog) {
	enriched.ValidatedLog.RawLog = model.RawLog{}
	enriched.ValidatedLog.IsValid = false
	enriched.ValidatedLog.Errors = enriched.ValidatedLog.Errors[:0]
	enriched.UserName = ""
	enriched.UserEmail = ""
	enriched.EnrichedAt = time.Time{}
	EnrichedLogPool.Put(enriched)
}
