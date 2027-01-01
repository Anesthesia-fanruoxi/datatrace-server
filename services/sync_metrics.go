package services

import (
	"log"
	"sort"
	"sync"
	"time"

	"datatrace/models"

	"gorm.io/gorm"
)

// SyncVolumePoint 一小时内的同步行数汇总（用于概览页近 24 小时图表）。
type SyncVolumePoint struct {
	Hour string `json:"hour"`
	Rows int64  `json:"rows"`
}

type opCounts struct {
	Bytes   int64
	Insert  int64
	Update  int64
	Delete  int64
	Skipped int64
}

type transactionOps map[string]opCounts

func (ops transactionOps) record(r route, action string) {
	key := TableKey(r.db, r.table)
	c := ops[key]
	switch action {
	case "insert":
		c.Insert++
	case "update":
		c.Update++
	case "delete":
		c.Delete++
	}
	ops[key] = c
}

func (ops transactionOps) finish(m *SyncMetrics, skipped error) {
	if skipped != nil {
		for table, c := range ops {
			ops[table] = opCounts{Skipped: c.total()}
		}
	}
	if len(ops) > 0 {
		m.AddOps(ops)
	}
}

func (c opCounts) total() int64 {
	return c.Insert + c.Update + c.Delete
}

type minuteBucket struct {
	tables map[string]opCounts
}

func (b *minuteBucket) add(table string, delta opCounts) {
	if b.tables == nil {
		b.tables = make(map[string]opCounts)
	}
	current := b.tables[table]
	current.Insert += delta.Insert
	current.Update += delta.Update
	current.Delete += delta.Delete
	current.Skipped += delta.Skipped
	b.tables[table] = current
}

func (b *minuteBucket) rows() int64 {
	var total int64
	for _, c := range b.tables {
		total += c.total()
	}
	return total
}

type metricKey struct {
	Bucket int64
	Table  string
}

// SyncMetrics 系统内置同步指标：按分钟、目标表累计已提交的 INSERT/UPDATE/DELETE。
// 管理库可用时定期持久化并在启动时恢复，异常退出可能丢失尚未刷盘的统计。
type SyncMetrics struct {
	bi *BI
	db *gorm.DB

	mu      sync.Mutex
	minutes map[int64]*minuteBucket
	pending map[metricKey]opCounts

	stopCh    chan struct{}
	doneCh    chan struct{}
	closeOnce sync.Once
}

// NewSyncMetrics 创建同步指标统计器；传入管理库时启用持久化。
func NewSyncMetrics(db ...*gorm.DB) *SyncMetrics {
	m := &SyncMetrics{
		minutes: make(map[int64]*minuteBucket),
		pending: make(map[metricKey]opCounts),
	}
	if len(db) > 0 && db[0] != nil {
		m.db = db[0]
		m.loadRecent()
		m.stopCh = make(chan struct{})
		m.doneCh = make(chan struct{})
		go m.flushLoop()
	}
	return m
}

func (m *SyncMetrics) loadRecent() {
	if m.db == nil {
		return
	}
	now := time.Now()
	cutoff := now.Add(-48*time.Hour).Unix() / 60
	var rows []models.SyncMetricMinute
	if err := m.db.Where("bucket >= ?", cutoff).Find(&rows).Error; err != nil {
		log.Printf("加载同步指标失败: %v", err)
	} else {
		for _, row := range rows {
			bucket := m.minutes[row.Bucket]
			if bucket == nil {
				bucket = &minuteBucket{}
				m.minutes[row.Bucket] = bucket
			}
			bucket.add(row.Table, opCounts{Insert: row.Inserts, Update: row.Updates, Delete: row.Deletes, Skipped: row.Skipped})
		}
	}
	// 保留 31 天明细，避免表无限增长。
	expire := now.AddDate(0, 0, -31).Unix() / 60
	if err := m.db.Where("bucket < ?", expire).Delete(&models.SyncMetricMinute{}).Error; err != nil {
		log.Printf("清理过期同步指标失败: %v", err)
	}
}

func (m *SyncMetrics) flushLoop() {
	defer close(m.doneCh)
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	lastPrune := time.Now()
	for {
		select {
		case <-m.stopCh:
			m.flush()
			return
		case <-ticker.C:
			m.flush()
			if time.Since(lastPrune) >= time.Hour {
				lastPrune = time.Now()
				expire := time.Now().AddDate(0, 0, -31).Unix() / 60
				if err := m.db.Where("bucket < ?", expire).Delete(&models.SyncMetricMinute{}).Error; err != nil {
					log.Printf("清理过期同步指标失败: %v", err)
				}
			}
		}
	}
}

func (m *SyncMetrics) flush() {
	if m == nil || m.db == nil {
		return
	}
	m.mu.Lock()
	if len(m.pending) == 0 {
		m.mu.Unlock()
		return
	}
	batch := m.pending
	m.pending = make(map[metricKey]opCounts)
	m.mu.Unlock()

	err := m.db.Transaction(func(tx *gorm.DB) error {
		for key, c := range batch {
			if c.total()+c.Skipped == 0 {
				continue
			}
			if err := tx.Exec(
				"INSERT INTO sync_metric_minutes (bucket, table_name, inserts, updates, deletes, skipped, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?) ON DUPLICATE KEY UPDATE inserts = inserts + VALUES(inserts), updates = updates + VALUES(updates), deletes = deletes + VALUES(deletes), skipped = skipped + VALUES(skipped), updated_at = VALUES(updated_at)",
				key.Bucket, key.Table, c.Insert, c.Update, c.Delete, c.Skipped, time.Now(),
			).Error; err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		log.Printf("保存同步指标失败: %v", err)
		m.mu.Lock()
		for key, c := range batch {
			current := m.pending[key]
			current.Insert += c.Insert
			current.Update += c.Update
			current.Delete += c.Delete
			current.Skipped += c.Skipped
			m.pending[key] = current
		}
		m.mu.Unlock()
	}
}

// Close 刷新待写入指标并停止后台持久化协程。
func (m *SyncMetrics) Close() {
	if m == nil || m.db == nil {
		return
	}
	m.closeOnce.Do(func() {
		close(m.stopCh)
		<-m.doneCh
	})
}

// AddOps 记录一组已提交到目标表的行操作数。
func (m *SyncMetrics) AddOps(ops map[string]opCounts) {
	if m == nil {
		return
	}
	now := time.Now()
	bucket := now.Unix() / 60
	m.mu.Lock()
	target := m.minutes[bucket]
	if target == nil {
		target = &minuteBucket{}
		m.minutes[bucket] = target
	}
	for table, delta := range ops {
		if table == "" || delta.total()+delta.Skipped <= 0 {
			continue
		}
		target.add(table, delta)
		if m.db == nil {
			continue
		}
		key := metricKey{Bucket: bucket, Table: table}
		pending := m.pending[key]
		pending.Insert += delta.Insert
		pending.Update += delta.Update
		pending.Delete += delta.Delete
		pending.Skipped += delta.Skipped
		m.pending[key] = pending
	}
	if len(m.minutes) > 4*24*60 {
		cutoff := now.Add(-48*time.Hour).Unix() / 60
		for k := range m.minutes {
			if k < cutoff {
				delete(m.minutes, k)
			}
		}
	}
	m.mu.Unlock()
}

// AddInsert 记录一批已提交的全量插入行（全量同步目标表）。
func (m *SyncMetrics) AddInsert(table string, rows int64) {
	if m == nil || rows <= 0 {
		return
	}
	m.AddOps(map[string]opCounts{table: {Insert: rows}})
}

// Snapshot 返回今日同步行数、昨日同步行数、近 24 小时逐小时序列与每分钟峰值。
func (m *SyncMetrics) Snapshot(now time.Time) (today, yesterday int64, points []SyncVolumePoint, peakPerMinute int64) {
	points = make([]SyncVolumePoint, 24)
	currentHour := now.Truncate(time.Hour)
	hourStart := currentHour.Add(-23 * time.Hour)
	seriesStart := currentHour.Add(-23 * time.Hour)
	for i := range points {
		points[i].Hour = hourStart.Add(time.Duration(i) * time.Hour).Format("15:04")
	}
	if m == nil {
		return
	}

	todayStart := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	yesterdayStart := todayStart.AddDate(0, 0, -1)
	seriesStartMinute := seriesStart.Unix() / 60
	nowMinute := now.Unix() / 60

	m.mu.Lock()
	for key, bucket := range m.minutes {
		rows := bucket.rows()
		t := time.Unix(key*60, 0).In(now.Location())
		switch {
		case !t.Before(todayStart) && t.Before(todayStart.AddDate(0, 0, 1)):
			today += rows
		case !t.Before(yesterdayStart) && t.Before(todayStart):
			yesterday += rows
		}
		if key >= seriesStartMinute && key <= nowMinute {
			idx := int(t.Truncate(time.Hour).Sub(seriesStart) / time.Hour)
			if idx >= 0 && idx < len(points) {
				points[idx].Rows += rows
			}
			if rows > peakPerMinute {
				peakPerMinute = rows
			}
		}
	}
	// 清理超过 48 小时的数据（覆盖昨日全天与近 24 小时）。
	cutoff := now.Add(-48*time.Hour).Unix() / 60
	for key := range m.minutes {
		if key < cutoff {
			delete(m.minutes, key)
		}
	}
	m.mu.Unlock()
	return
}

// WriteStats 返回今日写入操作统计、近 5 分钟平均速率与分表明细。
// 全部来自系统管理库持久化的同步提交指标，不依赖外部监控服务。
func (m *SyncMetrics) WriteStats(now time.Time) *WriteStats {
	result := &WriteStats{
		Available:   m != nil,
		Source:      "内置统计（管理库持久化）",
		GeneratedAt: now.Format("2006-01-02 15:04:05"),
		Tables:      []TableWriteStats{},
	}
	if m == nil {
		return result
	}

	todayStart := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	tomorrowStart := todayStart.AddDate(0, 0, 1)
	rateStart := now.Add(-5*time.Minute).Unix() / 60
	nowMinute := now.Unix() / 60
	tables := make(map[string]*TableWriteStats)
	var rateCounts opCounts

	m.mu.Lock()
	for key, bucket := range m.minutes {
		t := time.Unix(key*60, 0).In(now.Location())
		if !t.Before(todayStart) && t.Before(tomorrowStart) {
			for table, ops := range bucket.tables {
				item := tables[table]
				if item == nil {
					item = &TableWriteStats{Table: table}
					tables[table] = item
				}
				item.Insert += ops.Insert
				item.Update += ops.Update
				item.Delete += ops.Delete
				result.Totals.Insert += ops.Insert
				result.Totals.Update += ops.Update
				result.Totals.Delete += ops.Delete
				result.Totals.Skipped += ops.Skipped
			}
		}
		if key >= rateStart && key < nowMinute {
			for _, ops := range bucket.tables {
				rateCounts.Insert += ops.Insert
				rateCounts.Update += ops.Update
				rateCounts.Delete += ops.Delete
			}
		}
	}
	m.mu.Unlock()

	for _, item := range tables {
		result.Tables = append(result.Tables, *item)
	}
	sort.Slice(result.Tables, func(i, j int) bool {
		ti := result.Tables[i].Insert + result.Tables[i].Update + result.Tables[i].Delete
		tj := result.Tables[j].Insert + result.Tables[j].Update + result.Tables[j].Delete
		if ti == tj {
			return result.Tables[i].Table < result.Tables[j].Table
		}
		return ti > tj
	})
	// 5 分钟窗口平均速率（次/秒）
	result.Rates = WriteOperationRates{
		Insert: roundRate(float64(rateCounts.Insert) / 300),
		Update: roundRate(float64(rateCounts.Update) / 300),
		Delete: roundRate(float64(rateCounts.Delete) / 300),
	}
	return result
}
