package services

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

// WriteOperationCounts 写入操作累计计数
type WriteOperationCounts struct {
	Insert int64 `json:"insert"`
	Update int64 `json:"update"`
	Delete int64 `json:"delete"`
	Errors int64 `json:"errors"`
}

// WriteOperationRates 写入操作近 1 分钟速率（次/秒）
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

// WriteMetricsService 通过 VictoriaMetrics PromQL 查询写入操作指标
type WriteMetricsService struct {
	baseURL string
	client  *http.Client
}

// NewWriteMetricsService 创建写入指标查询服务；baseURL 为空时接口返回不可用
func NewWriteMetricsService(baseURL string) *WriteMetricsService {
	return &WriteMetricsService{
		baseURL: strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		client:  &http.Client{Timeout: 4 * time.Second},
	}
}

type vmQueryResponse struct {
	Status string `json:"status"`
	Error  string `json:"error"`
	Data   struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Metric map[string]string `json:"metric"`
			Value  []any             `json:"value"`
		} `json:"result"`
	} `json:"data"`
}

type vmSample struct {
	Metric map[string]string
	Value  float64
}

func (s *WriteMetricsService) query(ctx context.Context, promql string) ([]vmSample, error) {
	endpoint := s.baseURL + "/api/v1/query?" + url.Values{"query": {promql}}.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("VictoriaMetrics 返回 HTTP %d", resp.StatusCode)
	}
	var payload vmQueryResponse
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return nil, err
	}
	if payload.Status != "success" {
		if payload.Error != "" {
			return nil, fmt.Errorf("%s", payload.Error)
		}
		return nil, fmt.Errorf("VictoriaMetrics 查询失败")
	}
	samples := make([]vmSample, 0, len(payload.Data.Result))
	for _, row := range payload.Data.Result {
		if len(row.Value) < 2 {
			continue
		}
		raw := fmt.Sprint(row.Value[1])
		v, err := strconv.ParseFloat(raw, 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			continue
		}
		samples = append(samples, vmSample{Metric: row.Metric, Value: v})
	}
	return samples, nil
}

func roundRate(v float64) float64 {
	if v <= 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return math.Round(v*100) / 100
}

// GetWriteStats 查询 loadgen 写入统计；VictoriaMetrics 不可用时返回 available=false
func (s *WriteMetricsService) GetWriteStats(ctx context.Context) *WriteStats {
	result := &WriteStats{
		Source:      "victoria-metrics",
		GeneratedAt: time.Now().Format("2006-01-02 15:04:05"),
		Tables:      []TableWriteStats{},
	}
	if s.baseURL == "" {
		result.Error = "未配置 metrics.vm_url（或 DATATRACE_VM_URL）"
		return result
	}

	queryCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()

	totals, err := s.query(queryCtx, "sum by (operation) (datatrace_loadgen_operations_total)")
	if err != nil {
		result.Error = err.Error()
		return result
	}
	result.Available = true
	for _, sample := range totals {
		switch sample.Metric["operation"] {
		case "insert":
			result.Totals.Insert = int64(math.Round(sample.Value))
		case "update":
			result.Totals.Update = int64(math.Round(sample.Value))
		case "delete":
			result.Totals.Delete = int64(math.Round(sample.Value))
		}
	}

	if errors, err := s.query(queryCtx, "sum(datatrace_loadgen_errors_total)"); err == nil {
		for _, sample := range errors {
			result.Totals.Errors += int64(math.Round(sample.Value))
		}
	}
	if rates, err := s.query(queryCtx, "sum by (operation) (rate(datatrace_loadgen_operations_total[1m]))"); err == nil {
		for _, sample := range rates {
			switch sample.Metric["operation"] {
			case "insert":
				result.Rates.Insert = roundRate(sample.Value)
			case "update":
				result.Rates.Update = roundRate(sample.Value)
			case "delete":
				result.Rates.Delete = roundRate(sample.Value)
			}
		}
	}

	tableSamples, err := s.query(queryCtx, "sum by (table, operation) (datatrace_loadgen_operations_total)")
	if err != nil {
		result.Error = err.Error()
		return result
	}
	byTable := make(map[string]*TableWriteStats)
	for _, sample := range tableSamples {
		table := sample.Metric["table"]
		if table == "" {
			continue
		}
		item := byTable[table]
		if item == nil {
			item = &TableWriteStats{Table: table}
			byTable[table] = item
		}
		switch sample.Metric["operation"] {
		case "insert":
			item.Insert = int64(math.Round(sample.Value))
		case "update":
			item.Update = int64(math.Round(sample.Value))
		case "delete":
			item.Delete = int64(math.Round(sample.Value))
		}
	}
	for _, item := range byTable {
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
	return result
}
