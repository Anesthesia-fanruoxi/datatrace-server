package models

import "time"

// CdcProducerState 记录 Kafka 采集端已发布到的源库位点，进程重启后从该位点继续采集。
// 消费端的已提交位点保存在各目标的 _datatrace_checkpoint 表中（含 kafka_offset）。
type CdcProducerState struct {
	ID        string    `gorm:"primaryKey;size:191" json:"id"` // taskID:groupKey:plan
	TaskID    string    `gorm:"size:64;index" json:"task_id"`
	GroupKey  string    `gorm:"size:128" json:"group_key"`
	Plan      string    `gorm:"size:64" json:"plan"`
	Topic     string    `gorm:"size:255" json:"topic"`
	BinFile   string    `gorm:"size:255" json:"bin_file"`
	BinPos    uint32    `json:"bin_pos"`
	GTID      string    `gorm:"type:longtext" json:"gtid"`
	UpdatedAt time.Time `json:"updated_at"`
}
