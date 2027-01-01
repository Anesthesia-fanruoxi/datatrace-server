package services

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestPipelineWindow(t *testing.T) {
	var m stageMeter
	now := time.Unix(1000, 0)
	m.record(now.Add(-11*time.Second), time.Second, 200, 2, nil)
	m.record(now.Add(-10*time.Second), time.Millisecond, 50, 2, nil)
	m.record(now.Add(-time.Second), 3*time.Millisecond, 60, 2, errors.New("failed"))
	m.record(now, time.Millisecond, 10, 1, nil)
	v := m.view(now, 10, "capture", nil)
	if v.Rows != 260 || v.Messages != 5 || v.Window != 2 || v.Rate != 5 || v.Average != 2 || v.P95 != 3 || v.RecentErrors != 1 {
		t.Fatal(v)
	}
	v = m.view(now.Add(time.Minute), 10, "capture", nil)
	if v.Window != 0 || v.Rate != 0 || v.Rows != 260 || v.RecentErrors != 0 || v.Errors != 1 {
		t.Fatal(v)
	}
}

func TestParallelActiveTime(t *testing.T) {
	p := new(pipelineMeter)
	a := p.begin(targetSQL)
	b := p.begin(targetSQL)
	p.end(targetSQL, b, 1, 0, nil)
	if v := p.stages[targetSQL].view(a.Add(time.Second), 10, "sql", nil); v.Active != 1000 {
		t.Fatal(v)
	}
	p.end(targetSQL, a, 1, 0, nil)
	if v := p.stages[targetSQL].view(a.Add(time.Second), 10, "sql", nil); v.Active != 0 || v.Rows != 2 {
		t.Fatal(v)
	}
}
func TestPipelineDiagnosis(t *testing.T) {
	v := pipelineView{Stages: map[string]stageView{"poll": {Active: 60000, Busy: 120000}}}
	if !strings.Contains(v.diagnose(), "等待新数据") {
		t.Fatal(v.diagnose())
	}
	v.Lag = 500
	v.Stages["produce"] = stageView{Rate: 20000}
	v.Stages["apply"] = stageView{Rate: 10000, Busy: 8000}
	v.Stages["sql"] = stageView{Busy: 5000}
	if !strings.Contains(v.diagnose(), "SQL") {
		t.Fatal(v.diagnose())
	}
	v.Stages["produce"] = stageView{RecentErrors: 1}
	if !strings.Contains(v.diagnose(), "错误") {
		t.Fatal(v.diagnose())
	}
}
