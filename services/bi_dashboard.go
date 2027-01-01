package services

import (
	"context"
	"datatrace/models"
	"encoding/json"
	"fmt"
	"gorm.io/gorm"
	"sort"
	"time"
)

type biSummary struct {
	BICount
	Rows        int64 `json:"rows"`
	Full        int64 `json:"full"`
	Incremental int64 `json:"incremental"`
}

func (s *biSummary) addBucket(v biBucket) {
	s.add(v.BICount)
	s.Rows += v.rows()
	if v.Phase == "full" {
		s.Full += v.rows()
	} else if v.Phase == "incremental" {
		s.Incremental += v.rows()
	}
}

type biLine struct {
	Time int64 `json:"time"`
	biSummary
}
type biTable struct {
	BIDim
	biSummary
}
type biOption struct {
	BIDim
	Task   string `json:"task_name"`
	Source string `json:"source_name"`
	Target string `json:"target_name"`
}

func (b *BI) options(ctx context.Context) ([]biOption, error) {
	db := b.db.WithContext(ctx)
	var tasks []models.SyncTask
	var ds []models.DataSource
	if err := db.Select("id,name,source_id,target_id,config").Find(&tasks).Error; err != nil {
		return nil, err
	}
	if err := db.Select("id,name").Find(&ds).Error; err != nil {
		return nil, err
	}
	names := map[string]string{}
	for _, d := range ds {
		names[d.ID] = d.Name
	}
	out := []biOption{}
	for _, t := range tasks {
		var cfg TaskConfig
		if json.Unmarshal([]byte(t.Config), &cfg) != nil {
			continue
		}
		ids := cfg.GetTargetIDs()
		if len(ids) == 0 {
			ids = []string{t.TargetID}
		}
		for _, id := range ids {
			for _, d := range cfg.GetEffectiveMappings(id) {
				for _, tbl := range d.Tables {
					out = append(out, biOption{BIDim{t.ID, t.SourceID, id, d.SourceDB, tbl.SourceTable, d.TargetDB, tbl.TargetTable, ""}, t.Name, names[t.SourceID], names[id]})
				}
			}
		}
	}
	return out, nil
}
func (b *BI) Dashboard(ctx context.Context, from, to int64, filter BIDim, compare string) (any, error) {
	opts, err := b.options(ctx)
	if err != nil {
		return nil, err
	}
	duration := to - from
	shift := duration
	if compare == "week" {
		shift = 7 * 86400000
	} else if compare == "year" {
		shift = from - time.UnixMilli(from).AddDate(-1, 0, 0).UnixMilli()
	}
	period := 60
	if duration > 2*86400000 {
		period = 3600
	}
	if duration > 60*86400000 {
		period = 86400
	}
	b.mu.Lock()
	minutes, hours := b.settings["minutes"], b.settings["hours"]
	b.mu.Unlock()
	age := time.Now().UnixMilli() - from
	if age > int64(minutes)*86400000 {
		period = max(period, 3600)
	}
	if age > int64(hours)*86400000 {
		period = 86400
	}
	step := int64(period) * 1000
	if duration >= 12*3600000 {
		step = max(step, 900000)
	}
	if duration >= 3*86400000 {
		step = max(step, 3600000)
	}
	if duration >= 14*86400000 {
		step = max(step, 86400000)
	}
	floor := func(n, ms int64) int64 {
		t := time.UnixMilli(n)
		if ms == 86400000 {
			return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, t.Location()).UnixMilli()
		}
		return n / ms * ms
	}
	previousPeriod := period
	if age+shift > int64(minutes)*86400000 {
		previousPeriod = max(previousPeriod, 3600)
	}
	if age+shift > int64(hours)*86400000 {
		previousPeriod = 86400
	}
	var totals, previous biSummary
	tables := map[BIDim]*biTable{}
	points := map[int64]*biLine{}
	for t := floor(from, step); t < to; t += step {
		points[t] = &biLine{Time: t}
	}
	for i := 0; i < 2; i++ {
		lo, hi := from, to
		resolution := period
		if i == 1 {
			lo -= shift
			hi -= shift
			resolution = previousPeriod
			if compare != "week" && compare != "year" {
				hi = floor(hi, int64(resolution)*1000)
			}
		}
		lo = floor(lo, int64(resolution)*1000)
		rows, err := b.db.WithContext(ctx).Model(&biBucket{}).Where(&filter).Where("period=? AND stamp>=? AND stamp<?", resolution, lo, hi).Rows()
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var v biBucket
			if e := b.db.ScanRows(rows, &v); e != nil {
				rows.Close()
				return nil, e
			}
			if i == 1 {
				previous.addBucket(v)
				continue
			}
			totals.addBucket(v)
			k := floor(v.Stamp, step)
			if p := points[k]; p != nil {
				p.addBucket(v)
			}
			if tables[v.BIDim] == nil {
				tables[v.BIDim] = &biTable{BIDim: v.BIDim}
			}
			tables[v.BIDim].addBucket(v)
		}
		rows.Close()
		if rows.Err() != nil {
			return nil, rows.Err()
		}
	}
	series := []biLine{}
	for _, p := range points {
		series = append(series, *p)
	}
	sort.Slice(series, func(i, j int) bool { return series[i].Time < series[j].Time })
	list := []biTable{}
	for _, v := range tables {
		list = append(list, *v)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Rows > list[j].Rows })
	return map[string]any{"options": opts, "series": series, "tables": list, "totals": totals, "previous": previous, "step_seconds": step / 1000, "period": period, "previous_period": previousPeriod}, nil
}
func (b *BI) Config(key string, values map[string]float64) (any, error) {
	b.configMu.Lock()
	defer b.configMu.Unlock()
	b.mu.Lock()
	result := map[string]float64{}
	if key == "rules" {
		for k, v := range b.rules {
			result[k] = v
		}
	} else {
		for k, v := range b.settings {
			result[k] = float64(v)
		}
	}
	b.mu.Unlock()
	if values == nil {
		return result, nil
	}
	for k, v := range values {
		_, ok := result[k]
		if !ok || v < 0 || v > 1e10 || (key == "settings" && (v < 1 || v > 3650 || v != float64(int(v)))) {
			return nil, fmt.Errorf("参数超出范围 %s", k)
		}
		result[k] = v
	}
	if key == "settings" && (result["hours"] < result["minutes"] || result["days"] < result["hours"]) {
		return nil, fmt.Errorf("保留天数应满足分钟级 ≤ 小时级 ≤ 天级")
	}
	raw, _ := json.Marshal(result)
	if err := b.db.Save(&biConfig{ID: key, Body: string(raw)}).Error; err != nil {
		return nil, err
	}
	if key == "rules" {
		b.mu.Lock()
		b.rules = result
		b.mu.Unlock()
	} else {
		b.mu.Lock()
		defer b.mu.Unlock()
		for k, v := range result {
			b.settings[k] = int(v)
		}
	}
	return result, nil
}
func (b *BI) Alerts(ctx context.Context, task string, from, to int64) (any, error) {
	var rows []BIAlert
	q := b.db.WithContext(ctx)
	if task != "" {
		q = q.Where("task_id=?", task)
	}
	if from > 0 {
		q = q.Where("time>=?", from)
	}
	if to > 0 {
		q = q.Where("time<=?", to)
	}
	err := q.Order("id desc").Limit(200).Find(&rows).Error
	return rows, err
}
func (b *BI) prune() {
	b.mu.Lock()
	s := map[string]int{}
	for k, v := range b.settings {
		s[k] = v
	}
	b.mu.Unlock()
	db := b.db.WithContext(b.ctx)
	cut := func(k string) int64 { return time.Now().AddDate(0, 0, -s[k]).UnixMilli() }
	for period, k := range map[int]string{60: "minutes", 3600: "hours", 86400: "days"} {
		db.Where("period=? AND stamp<?", period, cut(k)).Delete(&biBucket{})
	}
	db.Where("stamp<?", cut("error_logs")).Delete(&biError{})
	db.Where("time<?", cut("alerts")).Delete(&BIAlert{})
	db.Where("time<?", cut("repairs")).Delete(&biRepair{})
	db.Transaction(func(tx *gorm.DB) error {
		var ids []uint
		if err := tx.Model(&biCheck{}).Where("time<? AND interval_minutes=0 AND status<>'running'", cut("checks")).Pluck("id", &ids).Error; err != nil || len(ids) == 0 {
			return err
		}
		if err := tx.Where("check_id IN ?", ids).Delete(&biDiff{}).Error; err != nil {
			return err
		}
		return tx.Delete(&biCheck{}, ids).Error
	})
}
