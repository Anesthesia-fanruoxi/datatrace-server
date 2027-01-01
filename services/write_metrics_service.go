package services

import "math"

// WriteOperationCounts 写入操作累计计数
type WriteOperationCounts struct {
	Insert  int64 `json:"insert"`
	Update  int64 `json:"update"`
	Delete  int64 `json:"delete"`
	Skipped int64 `json:"skipped"`
}

// WriteOperationRates 写入操作最近 5 个完整分钟速率（次/秒）
type WriteOperationRates struct {
	Insert float64 `json:"insert"`
	Update float64 `json:"update"`
	Delete float64 `json:"delete"`
}

// TableWriteStats 单表写入操作统计
type TableWriteStats struct {
	Table  string `json:"table"`
	Insert int64  `json:"insert"`
	Update int64  `json:"update"`
	Delete int64  `json:"delete"`
}

// WriteStats BI 面板写入统计响应
type WriteStats struct {
	Available   bool                 `json:"available"`
	Source      string               `json:"source"`
	Error       string               `json:"error,omitempty"`
	GeneratedAt string               `json:"generated_at"`
	Totals      WriteOperationCounts `json:"totals"`
	Rates       WriteOperationRates  `json:"rates"`
	Tables      []TableWriteStats    `json:"tables"`
}

func roundRate(v float64) float64 {
	if v <= 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return math.Round(v*100) / 100
}
