package models

import "time"

// SyncMetricMinute 按分钟、目标表汇总的已提交写入操作数。
// 由同步引擎在事务/批次提交后累计，并定期持久化到管理库，重启后恢复。
type SyncMetricMinute struct {
	Bucket    int64     `gorm:"primaryKey;autoIncrement:false" json:"bucket"`
	Table     string    `gorm:"primaryKey;size:191;column:table_name" json:"table_name"`
	Inserts   int64     `gorm:"not null;default:0" json:"inserts"`
	Updates   int64     `gorm:"not null;default:0" json:"updates"`
	Deletes   int64     `gorm:"column:deletes;not null;default:0" json:"deletes"`
	Skipped   int64     `gorm:"not null;default:0"`
	UpdatedAt time.Time `json:"updated_at"`
}

func (SyncMetricMinute) TableName() string {
	return "sync_metric_minutes"
}
