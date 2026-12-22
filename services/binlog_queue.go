package services

// BinlogEvent Binlog 事件
type BinlogEvent struct {
	Keys     []string
	Type     string                 `json:"type"` // insert/update/delete
	Database string                 `json:"database"`
	Table    string                 `json:"table"`
	Data     map[string]interface{} `json:"data"`
	OldData  map[string]interface{} `json:"old_data,omitempty"` // update 时的旧值
}
