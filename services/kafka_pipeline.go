package services

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"datatrace/models"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
)

// kafkaEnvelope 是写入 Kafka 的消息格式：
//   - kind=row    ：一条或多条已按目标映射投影后的行变更
//   - kind=commit ：事务提交标记，携带源库提交位点与 GTID
//
// 消费端按到达顺序缓冲 row 记录，遇到 commit 记录时在目标库单个事务内应用并提交断点，
// 从而实现 at-least-once + 按源事务位点去重。
type kafkaEnvelope struct {
	Kind   string        `json:"kind"`
	Events []*BinlogEvent `json:"events,omitempty"`
	Pos    *kafkaPos     `json:"pos,omitempty"`
	GTID   string        `json:"gtid,omitempty"`
}

type kafkaPos struct {
	Name string `json:"name"`
	Pos  uint32 `json:"pos"`
}

const kafkaRowRecordLimit = 512 << 10

func (s *replicaTarget) kafkaTopic() string {
	return s.run.svc.kafka.TopicFor(s.task, s.checkpointID, s.version)
}

// consumeKafka 以 Kafka 为增量消息缓冲运行：采集端写 topic，消费端从 topic 应用到目标库。
func (s *replicaTarget) consumeKafka(ctx context.Context) error {
	parent := ctx
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ks := s.run.svc.kafka
	if ks == nil || !ks.Available() {
		return fmt.Errorf("Kafka 不可用")
	}
	topic := s.kafkaTopic()
	if err := ks.EnsureTopic(ctx, topic); err != nil {
		return fmt.Errorf("初始化 Kafka topic 失败: %w", err)
	}
	errCh := make(chan error, 2)
	go func() { errCh <- s.produceKafka(ctx, topic) }()
	go func() { errCh <- s.readKafka(ctx, topic) }()
	first := <-errCh
	cancel()
	<-errCh
	if parent.Err() != nil {
		return parent.Err()
	}
	if first == nil {
		return fmt.Errorf("增量 Kafka 通道意外结束")
	}
	return first
}

// ---------------- 采集端（Producer） ----------------

type kafkaProducerListener struct {
	canal.DummyEventHandler
	ctx   context.Context
	sink  *replicaTarget
	ks    *KafkaService
	topic string
	xid   bool
	rows  int64
	bytes int64
	last  time.Time
}

func (l *kafkaProducerListener) OnTableNotFound(_ *replication.EventHeader, e *replication.RowsEvent) error {
	if _, ok := l.sink.mapper.routes[TableKey(string(e.Table.Schema), string(e.Table.Table))]; ok {
		return fmt.Errorf("无法获取同步表结构")
	}
	return nil
}

func (l *kafkaProducerListener) publishRows(events []*BinlogEvent) error {
	if len(events) == 0 {
		return nil
	}
	payload, err := json.Marshal(kafkaEnvelope{Kind: "row", Events: events})
	if err != nil {
		return err
	}
	if len(payload) > kafkaRowRecordLimit && len(events) > 1 {
		mid := len(events) / 2
		if err := l.publishRows(events[:mid]); err != nil {
			return err
		}
		return l.publishRows(events[mid:])
	}
	offset, err := l.ks.ProduceSync(l.ctx, l.topic, payload)
	if err != nil {
		return fmt.Errorf("写入 Kafka 失败: %w", err)
	}
	rows, bytes := 0, 0
	table := ""
	for _, ev := range events {
		rows++
		bytes += int(rowBytes(ev.Data))
		if table == "" {
			table = ev.Database + "." + ev.Table
		}
	}
	l.ks.RecordProduced(l.topic, l.sink.task, l.sink.id, l.sink.checkpointID, rows, bytes, offset, table)
	return nil
}

func (l *kafkaProducerListener) OnRow(e *canal.RowsEvent) error {
	s := l.sink
	r, ok := s.mapper.routes[TableKey(e.Table.Schema, e.Table.Name)]
	if !ok {
		return nil
	}
	if err := l.ctx.Err(); err != nil {
		return err
	}
	events := make([]*BinlogEvent, 0, len(e.Rows))
	if err := decodeRows(e, r, func(ev *BinlogEvent) error {
		events = append(events, ev)
		l.rows++
		l.bytes += rowBytes(ev.Data)
		return nil
	}); err != nil {
		return err
	}
	return l.publishRows(events)
}

func (l *kafkaProducerListener) OnXID(_ *replication.EventHeader, _ mysql.Position) error {
	l.xid = true
	return nil
}

func (l *kafkaProducerListener) OnPosSynced(header *replication.EventHeader, p mysql.Position, set mysql.GTIDSet, force bool) error {
	if header == nil {
		return nil
	}
	if !l.xid && l.rows == 0 {
		return nil
	}
	l.xid = false
	if l.rows == 0 && time.Since(l.last) < time.Minute {
		return nil
	}
	g := ""
	if l.sink.useGTID {
		if set == nil {
			return fmt.Errorf("缺少事务 GTID")
		}
		g = set.String()
	}
	payload, err := json.Marshal(kafkaEnvelope{Kind: "commit", Pos: &kafkaPos{Name: p.Name, Pos: p.Pos}, GTID: g})
	if err != nil {
		return err
	}
	offset, err := l.ks.ProduceSync(l.ctx, l.topic, payload)
	if err != nil {
		return fmt.Errorf("写入 Kafka 提交标记失败: %w", err)
	}
	if err := l.sink.saveProducerState(l.ctx, l.topic, p, g); err != nil {
		return err
	}
	l.ks.RecordCommit(l.topic, l.sink.task, l.sink.id, l.sink.checkpointID, offset, p.String(), int(l.rows))
	l.sink.observe(p)
	l.last = time.Now()
	l.rows = 0
	l.bytes = 0
	return nil
}

func (s *replicaTarget) producerKey() string {
	return s.task + ":" + s.checkpointID + ":" + s.version
}

func (s *replicaTarget) saveProducerState(ctx context.Context, topic string, p mysql.Position, g string) error {
	st := models.CdcProducerState{
		ID: s.producerKey(), TaskID: s.task, GroupKey: s.checkpointID, Plan: s.version,
		Topic: topic, BinFile: p.Name, BinPos: p.Pos, GTID: g, UpdatedAt: time.Now(),
	}
	return s.run.svc.db.WithContext(ctx).Save(&st).Error
}

func (s *replicaTarget) loadProducerStart(ctx context.Context, topic string) (mysql.Position, string, error) {
	var st models.CdcProducerState
	err := s.run.svc.db.WithContext(ctx).Where("id = ?", s.producerKey()).First(&st).Error
	if err == nil && st.BinFile != "" && st.Topic == topic {
		return mysql.Position{Name: st.BinFile, Pos: st.BinPos}, st.GTID, nil
	}
	p, g, err := s.load(ctx)
	if err != nil {
		return p, g, fmt.Errorf("目标 %s 无有效断点，拒绝覆盖目标: %w", s.id, err)
	}
	if err := s.saveProducerState(ctx, topic, p, g); err != nil {
		return p, g, err
	}
	return p, g, nil
}

func (s *replicaTarget) produceKafka(ctx context.Context, topic string) error {
	ks := s.run.svc.kafka
	for attempt := 0; ; attempt++ {
		start := time.Now()
		err := s.produceOnceKafka(ctx, topic, ks)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil {
			err = fmt.Errorf("Binlog 连接意外结束")
		}
		if time.Since(start) > time.Minute {
			attempt = 0
		}
		if attempt >= 4 && !TemporaryConnectionError(err) {
			return fmt.Errorf("目标 %s 增量采集(Kafka)失败，保留已提交位点: %w", s.id, err)
		}
		s.run.svc.log(s.task, "error", fmt.Sprintf("目标 %s Kafka 采集重试 (第 %d 次): %v", s.id, attempt+1, err))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second << min(attempt, 5)):
		}
	}
}

func (s *replicaTarget) produceOnceKafka(ctx context.Context, topic string, ks *KafkaService) error {
	p, g, err := s.loadProducerStart(ctx, topic)
	if err != nil {
		return err
	}
	c, err := canal.NewCanal(s.config)
	if err != nil {
		return err
	}
	l := &kafkaProducerListener{ctx: ctx, sink: s, ks: ks, topic: topic, last: time.Now()}
	c.SetEventHandler(l)
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { defer close(done); c.Close() })
	defer func() {
		if stop() {
			c.Close()
		} else {
			<-done
		}
	}()
	if s.useGTID {
		set, err := mysql.ParseGTIDSet(mysql.MySQLFlavor, g)
		if err != nil {
			return err
		}
		return c.StartFromGTID(set)
	}
	return c.RunFrom(p)
}

// ---------------- 消费端（Consumer） ----------------

func (s *replicaTarget) loadKafkaOffset(ctx context.Context) (int64, error) {
	var offset int64
	err := s.db.QueryRowContext(ctx, "SELECT kafka_offset FROM "+s.table+" WHERE task_id=? AND target_id=?", s.task, s.checkpointID).Scan(&offset)
	return offset, err
}

func (s *replicaTarget) saveKafkaOffset(ctx context.Context, offset int64) error {
	_, err := s.db.ExecContext(ctx, "UPDATE "+s.table+" SET kafka_offset=? WHERE task_id=? AND target_id=?", offset, s.task, s.checkpointID)
	return err
}

func (s *replicaTarget) saveWithKafka(ctx context.Context, tx *sql.Tx, p mysql.Position, g string, offset int64) error {
	_, err := tx.ExecContext(ctx, "INSERT INTO "+s.table+" (task_id,target_id,plan,bin_file,bin_pos,gtid,kafka_offset) VALUES (?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE plan=VALUES(plan),bin_file=VALUES(bin_file),bin_pos=VALUES(bin_pos),gtid=VALUES(gtid),kafka_offset=VALUES(kafka_offset)",
		s.task, s.checkpointID, s.version, p.Name, p.Pos, g, offset)
	return err
}

func (s *replicaTarget) readKafka(ctx context.Context, topic string) error {
	ks := s.run.svc.kafka
	lastPos, lastGTID, err := s.load(ctx)
	if err != nil {
		return err
	}
	offset, err := s.loadKafkaOffset(ctx)
	if err != nil {
		return fmt.Errorf("读取 Kafka 消费位点失败: %w", err)
	}
	earliest, err := func() (int64, error) {
		var lastErr error
		for i := 0; i < 20; i++ {
			if off, err := ks.EarliestOffset(ctx, topic); err == nil {
				return off, nil
			} else {
				lastErr = err
			}
			select {
			case <-ctx.Done():
				return 0, ctx.Err()
			case <-time.After(300 * time.Millisecond):
			}
		}
		return 0, lastErr
	}()
	if err != nil {
		return fmt.Errorf("查询 Kafka topic 位点失败: %w", err)
	}
	if offset < earliest {
		return fmt.Errorf("Kafka 保留期不足：需要 offset %d，最早可用 %d，请重新建立基线", offset, earliest)
	}
	cl, err := ks.NewConsumer(topic, offset)
	if err != nil {
		return err
	}
	defer cl.Close()
	var buf []*BinlogEvent
	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			return fmt.Errorf("Kafka 消费失败: %w", errs[0].Err)
		}
		records := fetches.Records()
		for _, rec := range records {
			var env kafkaEnvelope
			if err := json.Unmarshal(rec.Value, &env); err != nil {
				return fmt.Errorf("Kafka 消息解析失败 offset=%d: %w", rec.Offset, err)
			}
			nextOffset := rec.Offset + 1
			switch env.Kind {
			case "row":
				buf = append(buf, env.Events...)
			case "commit":
				if env.Pos == nil {
					return fmt.Errorf("Kafka 提交标记缺少位点")
				}
				pos := mysql.Position{Name: env.Pos.Name, Pos: env.Pos.Pos}
				skipped, rows, err := s.applyKafkaTx(ctx, buf, pos, env.GTID, nextOffset, lastPos, lastGTID)
				buf = buf[:0]
				if err != nil {
					return err
				}
				if skipped {
					// 重复事务：仅推进 Kafka 消费位点，不重复写目标库（位点不后退）
					if err := s.saveKafkaOffset(ctx, nextOffset); err != nil {
						return err
					}
					ks.RecordConsumed(topic, nextOffset, 0, s.task, s.id, s.checkpointID)
					continue
				}
				lastPos = pos
				if env.GTID != "" {
					lastGTID = env.GTID
				}
				s.observe(pos)
				ks.RecordConsumed(topic, nextOffset, int(rows), s.task, s.id, s.checkpointID)
			}
		}
	}
}

func kafkaTxApplied(pos mysql.Position, gtid string, lastPos mysql.Position, lastGTID string, useGTID bool) bool {
	if useGTID && gtid != "" && lastGTID != "" {
		saved, err1 := mysql.ParseGTIDSet(mysql.MySQLFlavor, lastGTID)
		tx, err2 := mysql.ParseGTIDSet(mysql.MySQLFlavor, gtid)
		if err1 == nil && err2 == nil && saved.Contain(tx) {
			return true
		}
	}
	return pos.Compare(lastPos) <= 0
}

// applyKafkaTx 应用一个 Kafka 缓冲事务；返回是否重复跳过、行数与错误。
func (s *replicaTarget) applyKafkaTx(ctx context.Context, events []*BinlogEvent, pos mysql.Position, gtid string, nextOffset int64, lastPos mysql.Position, lastGTID string) (duplicate bool, rows int64, err error) {
	if kafkaTxApplied(pos, gtid, lastPos, lastGTID, s.useGTID) {
		return true, 0, nil
	}
	var bytes int64
	for _, ev := range events {
		bytes += rowBytes(ev.Data)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, 0, err
	}
	var skipErr error
	rollback := func() {
		if tx != nil {
			tx.Rollback()
			tx = nil
		}
	}
	handle := func(err error, r route) error {
		if err == nil || skipErr != nil {
			return nil
		}
		if !s.allowSkip(err) {
			return fmt.Errorf("%s.%s: %w", r.db, r.table, err)
		}
		rollback()
		skipErr = err
		return nil
	}
	var batchRows [][]any
	var batchNames []string
	var batchRoute route
	var batchSrc string
	flush := func() error {
		if len(batchRows) == 0 {
			return nil
		}
		rowsToInsert, names, r := batchRows, batchNames, batchRoute
		batchRows = nil
		if skipErr != nil {
			return nil
		}
		w := MySQLWriter{tx: tx}
		if err := w.BatchInsert(ctx, r.db, r.table, names, rowsToInsert); err != nil {
			return handle(err, r)
		}
		return nil
	}
	for _, ev := range events {
		rows++
		key := TableKey(ev.Database, ev.Table)
		r, ok := s.mapper.routes[key]
		if !ok || skipErr != nil {
			continue
		}
		if ev.Type == "insert" {
			names := sortedNames(ev.Data)
			if batchSrc != key || !slices.Equal(names, batchNames) {
				if err := flush(); err != nil {
					return false, 0, err
				}
				batchSrc, batchRoute, batchNames = key, r, names
			}
			row := make([]any, len(names))
			for j, n := range names {
				row[j] = ev.Data[n]
			}
			batchRows = append(batchRows, row)
			continue
		}
		if err := flush(); err != nil {
			return false, 0, err
		}
		h := EventSQLHandler{tx, ctx}
		if err := handle(h.ApplyEvent(ev, r.db, r.table), r); err != nil {
			return false, 0, err
		}
	}
	if err := flush(); err != nil {
		return false, 0, err
	}
	if tx == nil {
		tx, err = s.db.BeginTx(ctx, nil)
		if err != nil {
			return false, 0, err
		}
	}
	if err = s.saveWithKafka(ctx, tx, pos, gtid, nextOffset); err != nil {
		rollback()
		return false, 0, err
	}
	if err = tx.Commit(); err != nil {
		rollback()
		return false, 0, err
	}
	s.report(ctx, pos, rows, bytes, skipErr)
	return false, rows, nil
}
