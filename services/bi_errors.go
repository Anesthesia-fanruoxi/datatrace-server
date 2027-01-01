package services

import (
	"context"
	"sort"
	"time"
)

// Keep error events independently of the shorter VictoriaLogs retention.
type biError struct {
	ID        uint  `json:"-"`
	Stamp     int64 `json:"-" gorm:"index"`
	SystemLog `gorm:"embedded"`
}

func (b *BI) archiveErrors(ctx context.Context, rows []biError) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if b.db.WithContext(ctx).CreateInBatches(rows, 100).Error != nil {
		b.ctl.logSvc.archiveFailures.Add(uint64(len(rows)))
	}
}
func (b *BI) Errors(ctx context.Context, f LogFilter) (any, error) {
	if f.To <= 0 {
		f.To = time.Now().UnixMilli()
	}
	if f.From <= 0 {
		f.From = f.To - 86400000
	}
	var archive []biError
	q := b.db.WithContext(ctx).Where("stamp>=? AND stamp<=?", f.From, f.To).Where(&biError{SystemLog: SystemLog{Task: f.Task, Source: f.Source, Target: f.Target, Database: f.Database, Table: f.Table}})
	if err := q.Order("stamp DESC").Limit(500).Find(&archive).Error; err != nil {
		return nil, err
	}
	f.Level = "error"
	f.Limit = 500
	f.From = max(f.From, f.To-31*86400000)
	live, err := b.ctl.logSvc.Search(ctx, f)
	rows := []SystemLog{}
	seen := map[SystemLog]bool{}
	for _, r := range archive {
		rows = append(rows, r.SystemLog)
		seen[r.SystemLog] = true
	}
	for _, r := range live {
		if !seen[r] {
			rows = append(rows, r)
		}
	}
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].Timestamp().After(rows[j].Timestamp()) })
	var failed uint64
	if b.ctl.logSvc != nil {
		failed = b.ctl.logSvc.archiveFailures.Load()
	}
	return map[string]any{"rows": rows[:min(500, len(rows))], "live": err == nil, "archive_failures": failed}, nil
}
