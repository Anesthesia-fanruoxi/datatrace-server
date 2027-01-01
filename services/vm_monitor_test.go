package services

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestVMMonitor(t *testing.T) {
	ctx := context.Background()
	if NewVMMonitor(nil).Status(ctx).Status != "disabled" {
		t.Fatal("missing VM")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health":
			fmt.Fprint(w, "OK")
		case "/metrics":
			fmt.Fprint(w, `vm_app_version{version="vm", short_version="v1"} 1
flag{name="retentionPeriod", value="90d", is_set="true"} 1
flag{name="private", value="secret"} 1
vm_total_disk_space_bytes 1000
vm_free_disk_space_bytes 95
vm_rows_invalid_total{type="a"} 2
vm_rows_ignored_total{reason="b"} 3
vm_zstd_block_original_bytes_total 200
vm_zstd_block_compressed_bytes_total 50
`)
		case "/api/v1/targets":
			fmt.Fprint(w, `{"status":"success","data":{"activeTargets":[{"labels":{"job":"datatrace-server","instance":"demo","private":"secret"},"health":"down","lastError":"secret","lastScrapeDuration":0.004}]}}`)
		case "/api/v1/status/tsdb":
			fmt.Fprint(w, `{"status":"success","data":{"totalSeries":123,"labelValueCountByLabelName":[{"name":"__name__","value":14}]}}`)
		case "/api/v1/query_range":
			fmt.Fprint(w, `{"status":"success","data":{"result":[{"metric":{"field":"writes"},"values":[[100,"10"]]}]}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	b := &BI{vm: srv.URL}
	m := NewVMMonitor(b)
	s := m.Status(ctx)
	raw, _ := json.Marshal(s)
	if strings.Contains(string(raw), "secret") || s.Status != "degraded" || len(s.Warnings) != 2 || s.Retention != "90d" || s.Version != "v1" || s.Stats["rejected"] != 5 || s.Stats["ratio"] != 4 || s.Stats["names"] != 14 || len(s.Targets) != 1 || s.Targets[0].Duration != 4 {
		t.Fatal(string(raw))
	}
	if _, err := m.History(ctx, "bad"); err == nil {
		t.Fatal("unexpected range")
	}
	if rows, err := m.History(ctx, "1h"); err != nil || len(rows) != 1 || rows[0]["writes"] != 10 {
		t.Fatal(rows, err)
	}
	srv.Close()
	if NewVMMonitor(b).Status(ctx).Status != "unhealthy" {
		t.Fatal("unreachable VM")
	}
}
