package services

import (
	"sort"
	"time"
)

type GroupStats struct {
	Task     string    `json:"task"`
	Target   string    `json:"target"`
	Key      string    `json:"key"`
	Tables   int       `json:"tables"`
	File     string    `json:"file"`
	Position uint32    `json:"position"`
	Applied  int64     `json:"applied"`
	Skipped  int64     `json:"skipped"`
	Updated  time.Time `json:"updated"`
	Retry    int       `json:"retry"`
}

func (s *IncrementalSync) GroupStats() []GroupStats {
	rows := []GroupStats{}
	s.live.Range(func(_, v any) bool {
		run := v.(*liveTask).run
		run.mu.Lock()
		for _, g := range run.groups {
			rows = append(rows, g)
		}
		run.mu.Unlock()
		return true
	})
	sort.Slice(rows, func(i, j int) bool { return rows[i].Task+rows[i].Key < rows[j].Task+rows[j].Key })
	return rows
}
