package services

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"datatrace/config"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	kafkaFlowRecentCap = 80
	kafkaFlowTTL       = 30 * time.Minute
)

// KafkaFlow UI 展示用：一个 topic 对应一个增量分组的采集/消费进度。
type KafkaFlow struct {
	Topic            string `json:"topic"`
	TaskID           string `json:"task_id"`
	TargetID         string `json:"target_id"`
	Group            string `json:"group"`
	Produced         int64  `json:"produced"`
	ProducedRows     int64  `json:"produced_rows"`
	ProducedOffset   int64  `json:"produced_offset"`
	ConsumedMessages int64  `json:"consumed_messages"`
	Consumed         int64  `json:"consumed"`
	ConsumedRows     int64  `json:"consumed_rows"`
	ConsumedOffset   int64  `json:"consumed_offset"`
	Lag              int64  `json:"lag"`
	UpdatedAt        string `json:"updated_at"`
}

// KafkaRecent 最近经过 Kafka 的增量消息摘要（内存环形缓冲，重启清空）。
type KafkaRecent struct {
	Time     string `json:"time"`
	Topic    string `json:"topic"`
	TaskID   string `json:"task_id"`
	TargetID string `json:"target_id"`
	Kind     string `json:"kind"` // row / commit
	Rows     int    `json:"rows"`
	Bytes    int    `json:"bytes"`
	Offset   int64  `json:"offset"`
	Table    string `json:"table,omitempty"`
	Pos      string `json:"pos,omitempty"`
}

// KafkaService 可选的增量消息存储（Kafka）。
// 未配置或探测失败时自动降级：增量任务走直连 Binlog 模式；恢复后新任务自动使用 Kafka。
type KafkaService struct {
	cfg      config.KafkaConfig
	admin    *kgo.Client
	mu       sync.RWMutex
	status   string // disabled / healthy / unhealthy
	lastErr  string
	checked  time.Time
	pingMS   float64
	flowMu   sync.Mutex
	flows    map[string]*KafkaFlow
	recent   []KafkaRecent
	recentAt int
	stopCh   chan struct{}
	done     chan struct{}
}

// NewKafkaService 创建 Kafka 服务；未配置 brokers 时返回不可用的空实现。
func NewKafkaService(cfg config.KafkaConfig) *KafkaService {
	if cfg.TopicPrefix == "" {
		cfg.TopicPrefix = "datatrace-cdc"
	}
	k := &KafkaService{
		cfg:    cfg,
		status: "disabled",
		flows:  map[string]*KafkaFlow{},
		recent: make([]KafkaRecent, kafkaFlowRecentCap),
		stopCh: make(chan struct{}),
		done:   make(chan struct{}),
	}
	if len(cfg.Brokers) == 0 {
		close(k.done)
		return k
	}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.DialTimeout(3*time.Second),
		kgo.RequestTimeoutOverhead(5*time.Second),
	)
	if err != nil {
		k.status = "unhealthy"
		k.lastErr = err.Error()
		close(k.done)
		return k
	}
	k.admin = cl
	k.status = "unhealthy"
	k.lastErr = "尚未探测"
	return k
}

// Start 启动后台探测循环（每 10 秒），自动感知 Kafka 可用性。
func (k *KafkaService) Start() {
	if k == nil || k.admin == nil {
		if k != nil && k.stopCh != nil {
			select {
			case <-k.done:
			default:
				close(k.done)
			}
		}
		return
	}
	go func() {
		defer close(k.done)
		k.probe()
		tick := time.NewTicker(10 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-k.stopCh:
				return
			case <-tick.C:
				k.probe()
			}
		}
	}()
}

func (k *KafkaService) probe() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	start := time.Now()
	err := k.admin.Ping(ctx)
	k.mu.Lock()
	k.pingMS = float64(time.Since(start)) / 1e6
	defer k.mu.Unlock()
	k.checked = time.Now()
	if err != nil {
		k.status = "unhealthy"
		k.lastErr = err.Error()
		return
	}
	k.status = "healthy"
	k.lastErr = ""
}

func (k *KafkaService) Close() {
	if k == nil {
		return
	}
	select {
	case <-k.stopCh:
	default:
		close(k.stopCh)
	}
	<-k.done
	if k.admin != nil {
		k.admin.Close()
	}
}

// Configured 是否配置了 Kafka。
func (k *KafkaService) Configured() bool {
	return k != nil && len(k.cfg.Brokers) > 0
}

// Available 当前是否可用（被探测为 healthy）。
func (k *KafkaService) Available() bool {
	if k == nil {
		return false
	}
	k.mu.RLock()
	defer k.mu.RUnlock()
	return k.status == "healthy"
}

// Status 供中间件监控页展示。
func (k *KafkaService) Status() map[string]any {
	if k == nil {
		return map[string]any{"status": "disabled"}
	}
	k.mu.RLock()
	defer k.mu.RUnlock()
	out := map[string]any{
		"status":  k.status,
		"brokers": k.cfg.Brokers,
		"prefix":  k.cfg.TopicPrefix,
	}
	if !k.checked.IsZero() {
		out["ping_ms"] = k.pingMS
		out["checked"] = k.checked
	}
	if k.lastErr != "" {
		out["error"] = k.lastErr
	}
	return out
}

// TopicFor 生成确定性的 topic 名称（任务/分组/映射版本隔离）。
func (k *KafkaService) TopicFor(taskID, groupKey, plan string) string {
	short := func(s string) string {
		h := sha256.Sum256([]byte(s))
		return hex.EncodeToString(h[:4])
	}
	return fmt.Sprintf("%s.%s.%s.%s", k.cfg.TopicPrefix, short(taskID), short(groupKey), short(plan))
}

// EnsureTopic 确保 topic 存在（1 分区，副本因子 1，沿用单节点 broker）。
func (k *KafkaService) EnsureTopic(ctx context.Context, topic string) error {
	if !k.Configured() || k.admin == nil {
		return fmt.Errorf("Kafka 未配置")
	}
	var configs map[string]*string
	hours := k.cfg.RetentionHrs
	if hours <= 0 {
		hours = 168
	}
	retention := fmt.Sprintf("%d", int64(hours)*3600000)
	configs = map[string]*string{"retention.ms": &retention}
	adm := kadm.NewClient(k.admin)
	resps, err := adm.CreateTopics(ctx, 1, 1, configs, topic)
	if err != nil {
		return err
	}
	if r, ok := resps[topic]; ok && r.Err != nil && !errors.Is(r.Err, kerr.TopicAlreadyExists) {
		return r.Err
	}
	return nil
}

// ProduceSync 同步写入一条记录并返回 offset。
func (k *KafkaService) ProduceSync(ctx context.Context, topic string, value []byte) (int64, error) {
	if !k.Configured() || k.admin == nil {
		return 0, fmt.Errorf("Kafka 未配置")
	}
	res := k.admin.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: value})
	if err := res.FirstErr(); err != nil {
		return 0, err
	}
	return res[0].Record.Offset, nil
}

// NewConsumer 创建手动位点的消费者（从指定 offset 开始，禁止自动提交）。
func (k *KafkaService) NewConsumer(topic string, offset int64, parallel bool) (*kgo.Client, error) {
	if !k.Configured() {
		return nil, fmt.Errorf("Kafka 未配置")
	}
	opts := []kgo.Opt{
		kgo.SeedBrokers(k.cfg.Brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			topic: {0: kgo.NewOffset().At(offset)},
		}),
		kgo.FetchMaxBytes(50 << 20),
		kgo.DialTimeout(3 * time.Second),
	}
	if parallel {
		opts = append(opts, kgo.FetchMinBytes(512<<10), kgo.FetchMaxWait(20*time.Millisecond))
	}
	return kgo.NewClient(opts...)
}

// EarliestOffset 查询 topic 分区 0 当前最早可用 offset（判断消费位点是否已过期）。
func (k *KafkaService) EarliestOffset(ctx context.Context, topic string) (int64, error) {
	if !k.Configured() || k.admin == nil {
		return 0, fmt.Errorf("Kafka 未配置")
	}
	adm := kadm.NewClient(k.admin)
	offsets, err := adm.ListStartOffsets(ctx, topic)
	if err != nil {
		return 0, err
	}
	if p, ok := offsets[topic][0]; ok {
		if p.Err != nil {
			return 0, p.Err
		}
		return p.Offset, nil
	}
	return 0, fmt.Errorf("topic %s 无分区信息", topic)
}

// ---------- 实时数据流统计（内存） ----------

func (k *KafkaService) flowLocked(topic, taskID, targetID, group string) *KafkaFlow {
	f, ok := k.flows[topic]
	if !ok {
		f = &KafkaFlow{Topic: topic, TaskID: taskID, TargetID: targetID, Group: group, ProducedOffset: -1, ConsumedOffset: 0}
		k.flows[topic] = f
	}
	if taskID != "" {
		f.TaskID = taskID
	}
	if targetID != "" {
		f.TargetID = targetID
	}
	if group != "" {
		f.Group = group
	}
	return f
}

func calcLag(f *KafkaFlow) {
	if f.ProducedOffset < 0 {
		f.Lag = 0
		return
	}
	lag := f.ProducedOffset + 1 - f.ConsumedOffset
	if lag < 0 {
		lag = 0
	}
	f.Lag = lag
}

// RecordProduced 记录采集端写入 Kafka 的批次。
func (k *KafkaService) RecordProduced(topic, taskID, targetID, group string, rows int, bytes int, offset int64, table string) {
	if k == nil {
		return
	}
	now := time.Now()
	k.flowMu.Lock()
	f := k.flowLocked(topic, taskID, targetID, group)
	f.Produced++
	f.ProducedRows += int64(rows)
	if offset > f.ProducedOffset {
		f.ProducedOffset = offset
	}
	calcLag(f)
	f.UpdatedAt = now.Format(time.RFC3339)
	r := KafkaRecent{Time: now.Format("15:04:05.000"), Topic: topic, TaskID: taskID, TargetID: targetID, Kind: "row", Rows: rows, Bytes: bytes, Offset: offset, Table: table}
	k.recent[k.recentAt] = r
	k.recentAt = (k.recentAt + 1) % len(k.recent)
	k.flowMu.Unlock()
}

// RecordCommit 记录采集端提交事务标记。
func (k *KafkaService) RecordCommit(topic, taskID, targetID, group string, offset int64, pos string, rows int) {
	if k == nil {
		return
	}
	now := time.Now()
	k.flowMu.Lock()
	f := k.flowLocked(topic, taskID, targetID, group)
	if offset > f.ProducedOffset {
		f.ProducedOffset = offset
	}
	f.Produced++
	calcLag(f)
	f.UpdatedAt = now.Format(time.RFC3339)
	k.recent[k.recentAt] = KafkaRecent{Time: now.Format("15:04:05.000"), Topic: topic, TaskID: taskID, TargetID: targetID, Kind: "commit", Rows: rows, Offset: offset, Pos: pos}
	k.recentAt = (k.recentAt + 1) % len(k.recent)
	k.flowMu.Unlock()
}

// RecordConsumed 记录消费端已提交进度（nextOffset 为下一条待消费 offset）。
func (k *KafkaService) RecordConsumed(topic string, nextOffset int64, rows int, taskID, targetID, group string) {
	k.recordConsumed(topic, nextOffset, rows, taskID, targetID, group, 1)
}

func (k *KafkaService) recordConsumed(topic string, nextOffset int64, rows int, taskID, targetID, group string, transactions int) {
	if k == nil {
		return
	}
	k.flowMu.Lock()
	f := k.flowLocked(topic, taskID, targetID, group)
	f.Consumed += int64(transactions)
	f.ConsumedRows += int64(rows)
	if nextOffset > f.ConsumedOffset {
		f.ConsumedMessages += nextOffset - f.ConsumedOffset
		f.ConsumedOffset = nextOffset
	}
	calcLag(f)
	f.UpdatedAt = time.Now().Format(time.RFC3339)
	k.flowMu.Unlock()
}

// Flow 返回 Kafka 数据流快照（状态 + 各分组实时进度 + 最近消息 + 真实 topic 概况）。
func (k *KafkaService) Flow(ctx context.Context) map[string]any {
	out := k.Status()
	if !k.Configured() {
		out["flows"] = []KafkaFlow{}
		out["recent"] = []KafkaRecent{}
		out["topics"] = []any{}
		return out
	}
	now := time.Now()
	k.flowMu.Lock()
	flows := make([]KafkaFlow, 0, len(k.flows))
	for topic, f := range k.flows {
		updated, _ := time.Parse(time.RFC3339, f.UpdatedAt)
		if !updated.IsZero() && now.Sub(updated) > kafkaFlowTTL {
			delete(k.flows, topic)
			continue
		}
		cp := *f
		calcLag(&cp)
		flows = append(flows, cp)
	}
	sort.Slice(flows, func(i, j int) bool { return flows[i].UpdatedAt > flows[j].UpdatedAt })
	recent := make([]KafkaRecent, 0, len(k.recent))
	for i := 0; i < len(k.recent); i++ {
		idx := (k.recentAt + i) % len(k.recent)
		if k.recent[idx].Time != "" {
			recent = append(recent, k.recent[idx])
		}
	}
	// 最新的在前
	for i, j := 0, len(recent)-1; i < j; i, j = i+1, j-1 {
		recent[i], recent[j] = recent[j], recent[i]
	}
	if len(recent) > 40 {
		recent = recent[:40]
	}
	k.flowMu.Unlock()
	out["flows"] = flows
	out["recent"] = recent
	out["topics"] = k.topicStats(ctx)
	return out
}

func (k *KafkaService) topicStats(ctx context.Context) []any {
	topics := []any{}
	if !k.Available() || k.admin == nil {
		return topics
	}
	pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	adm := kadm.NewClient(k.admin)
	listed, err := adm.ListTopics(pctx)
	if err != nil {
		return topics
	}
	var names []string
	for name := range listed {
		if strings.HasPrefix(name, k.cfg.TopicPrefix) {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return topics
	}
	sort.Strings(names)
	starts, _ := adm.ListStartOffsets(pctx, names...)
	ends, _ := adm.ListEndOffsets(pctx, names...)
	for _, name := range names {
		t := map[string]any{"topic": name, "partitions": []any{}}
		parts := []any{}
		for p, se := range ends[name] {
			part := map[string]any{"partition": p, "end": se.Offset}
			if st, ok := starts[name][p]; ok {
				part["start"] = st.Offset
			}
			if se.Err != nil {
				part["error"] = se.Err.Error()
			}
			parts = append(parts, part)
		}
		t["partitions"] = parts
		topics = append(topics, t)
	}
	return topics
}
