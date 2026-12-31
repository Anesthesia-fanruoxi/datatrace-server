package services

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"time"
)

type LogFilter struct {
	Task     string `form:"task_id"`
	Source   string `form:"source_id"`
	Target   string `form:"target_id"`
	Database string `form:"database"`
	Table    string `form:"table_name"`
	Kind     string `form:"kind"`
	Level    string `form:"level"`
	Query    string `form:"q"`
	From     int64  `form:"from"`
	To       int64  `form:"to"`
	Limit    int    `form:"limit"`
}

func (s *SystemLogs) Recent(ctx context.Context, level string) ([]SystemLog, error) {
	return s.Search(ctx, LogFilter{Level: level})
}
func (s *SystemLogs) Search(ctx context.Context, f LogFilter) ([]SystemLog, error) {
	if s == nil {
		return nil, fmt.Errorf("未启用 VictoriaLogs")
	}
	if f.To == 0 {
		f.To = time.Now().UnixMilli()
	}
	if f.From == 0 {
		f.From = f.To - 86400000
	}
	if f.From < 0 || f.To <= f.From || f.To-f.From > 31*86400000 || len(f.Query) > 256 {
		return nil, fmt.Errorf("查询范围无效")
	}
	q := "{service=\"datatrace\"}"
	for field, value := range map[string]string{"task_id": f.Task, "source_id": f.Source, "target_id": f.Target, "level": f.Level, "kind": f.Kind, "database": f.Database, "table_name": f.Table} {
		if len(value) > 256 {
			return nil, fmt.Errorf("筛选条件过长")
		}
		if value != "" {
			q += " " + field + ":=" + strconv.Quote(value)
		}
	}
	if f.Query != "" {
		q += " _msg:~" + strconv.Quote("(?i)"+regexp.QuoteMeta(f.Query))
	}
	if f.Limit <= 0 {
		f.Limit = 100
	}
	limit := min(f.Limit, 1000)
	params := url.Values{"query": {q}, "limit": {strconv.Itoa(limit)}, "start": {time.UnixMilli(f.From).UTC().Format(time.RFC3339Nano)}, "end": {time.UnixMilli(f.To).UTC().Format(time.RFC3339Nano)}}
	req, err := http.NewRequestWithContext(ctx, "GET", s.endpoint+"/select/logsql/query?"+params.Encode(), nil)
	if err != nil {
		return nil, err
	}
	res, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return nil, fmt.Errorf("VictoriaLogs HTTP %d", res.StatusCode)
	}
	rows := []SystemLog{}
	dec := json.NewDecoder(io.LimitReader(res.Body, 8<<20))
	for len(rows) < limit {
		var row SystemLog
		if err := dec.Decode(&row); err == io.EOF {
			break
		} else if err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].Timestamp().After(rows[j].Timestamp()) })
	return rows, nil
}
func (row SystemLog) Timestamp() time.Time { t, _ := time.Parse(time.RFC3339Nano, row.Time); return t }
func (row SystemLog) Entry() map[string]string {
	return map[string]string{"task_id": row.Task, "time": row.Timestamp().Local().Format("2006-01-02 15:04:05.000"), "level": row.Level, "category": row.Category, "message": row.Message}
}
