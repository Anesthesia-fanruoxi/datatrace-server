package services

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"datatrace/models"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/twmb/franz-go/pkg/kgo"
)

// kafkaEnvelope 是写入 Kafka 的消息格式：
//   - kind=row    ：一条或多条已按目标映射投影后的行变更
//   - kind=commit ：事务提交标记，携带源库提交位点与 GTID
//
// 消费端只应用已收到 commit 的完整事务。连续的纯 INSERT 事务可合并写入，
// 与批末断点原子提交，重放时仍逐个校验源事务位点。
type kafkaEnvelope struct {
	RowCount   *int64         `json:"row_count,omitempty"`
	Previous   *kafkaPos      `json:"previous,omitempty"`
	SourceTime uint32         `json:"source_time,omitempty"`
	First      bool           `json:"first,omitempty"`
	Kind       string         `json:"kind"`
	Events     []*BinlogEvent `json:"events,omitempty"`
	Pos        *kafkaPos      `json:"pos,omitempty"`
	GTID       string         `json:"gtid,omitempty"`
}

type kafkaPos struct {
	Name string `json:"name"`
	Pos  uint32 `json:"pos"`
}

const kafkaRowRecordLimit = 512 << 10
const kafkaMergeRows = 1024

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
	ctx      context.Context
	sink     *replicaTarget
	ks       *KafkaService
	topic    string
	xid      bool
	queue    chan kafkaWrite
	previous mysql.Position
	rows     int64
	bytes    int64
	last     time.Time
}

func (l *kafkaProducerListener) OnTableNotFound(_ *replication.EventHeader, e *replication.RowsEvent) error {
	if _, ok := l.sink.mapper.routes[TableKey(string(e.Table.Schema), string(e.Table.Table))]; ok {
		return fmt.Errorf("无法获取同步表结构")
	}
	return nil
}

func (l *kafkaProducerListener) publishRows(events []*BinlogEvent, first bool) error {
	if len(events) == 0 {
		return nil
	}
	payload, err := json.Marshal(kafkaEnvelope{Kind: "row", Events: events, First: first})
	if err != nil {
		return err
	}
	if len(payload) > kafkaRowRecordLimit && len(events) > 1 {
		mid := len(events) / 2
		if err := l.publishRows(events[:mid], first); err != nil {
			return err
		}
		return l.publishRows(events[mid:], false)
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
	return l.enqueue(kafkaWrite{payload: payload, rows: rows, bytes: bytes, table: table})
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
	started := s.pipe.begin(capture)
	if err := decodeRows(e, r, func(ev *BinlogEvent) error {
		events = append(events, ev)
		l.rows++
		l.bytes += rowBytes(ev.Data)
		return nil
	}); err != nil {
		s.pipe.end(capture, started, 0, 0, err)
		return err
	}
	s.pipe.end(capture, started, int64(len(events)), 1, nil)
	s.run.svc.metrics.analytics().read(s.task, s.id, int64(len(events)))
	return l.publishRows(events, l.rows == int64(len(events)))
}

func (l *kafkaProducerListener) OnXID(_ *replication.EventHeader, _ mysql.Position) error {
	l.xid = true
	return nil
}

func (l *kafkaProducerListener) OnPosSynced(header *replication.EventHeader, p mysql.Position, set mysql.GTIDSet, force bool) error {
	if header == nil {
		return nil
	}
	if !l.xid {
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
	payload, err := json.Marshal(kafkaEnvelope{Kind: "commit", RowCount: &l.rows, Previous: &kafkaPos{l.previous.Name, l.previous.Pos}, SourceTime: header.Timestamp, Pos: &kafkaPos{Name: p.Name, Pos: p.Pos}, GTID: g})
	if err != nil {
		return err
	}
	if err := l.enqueue(kafkaWrite{payload: payload, pos: p, gtid: g, rows: int(l.rows)}); err != nil {
		return err
	}
	l.previous = p
	l.last = time.Now()
	l.rows = 0
	l.bytes = 0
	return nil
}

type kafkaWrite struct {
	payload     []byte
	rows, bytes int
	table, gtid string
	pos         mysql.Position // 仅 commit 有位点
}

func (l *kafkaProducerListener) enqueue(w kafkaWrite) error {
	p := l.sink.pipe
	start := p.begin(enqueue)
	select {
	case l.queue <- w:
		p.end(enqueue, start, 0, 1, nil)
		return nil
	case <-l.ctx.Done():
		p.end(enqueue, start, 0, 0, l.ctx.Err())
		return l.ctx.Err()
	}
}

// 每个单分区 topic 只有一个写协程。无缓冲通道将背压传回 canal。
func (l *kafkaProducerListener) writeBatches() error {
	var batch []kafkaWrite
	for {
		var first kafkaWrite
		select {
		case <-l.ctx.Done():
			return l.ctx.Err()
		case w, ok := <-l.queue:
			if !ok {
				return nil
			}
			first = w
		}
		batch = append(batch[:0], first)
		size := len(first.payload)
		timer := time.NewTimer(5 * time.Millisecond)
	collect:
		for len(batch) < 512 && size < kafkaRowRecordLimit {
			select {
			case w, ok := <-l.queue:
				if !ok {
					break collect
				}
				batch = append(batch, w)
				size += len(w.payload)
			case <-timer.C:
				break collect
			case <-l.ctx.Done():
				timer.Stop()
				return l.ctx.Err()
			}
		}
		timer.Stop()
		if err := l.flushWrites(batch); err != nil {
			return err
		}
		clear(batch)
	}
}

func (l *kafkaProducerListener) flushWrites(batch []kafkaWrite) error {
	records := make([]*kgo.Record, len(batch))
	var rows int64
	for i, w := range batch {
		if w.pos.Name == "" {
			rows += int64(w.rows)
		}
		records[i] = &kgo.Record{Topic: l.topic, Value: w.payload}
	}
	start := l.sink.pipe.begin(produce)
	err := l.ks.admin.ProduceSync(l.ctx, records...).FirstErr()
	l.sink.pipe.end(produce, start, rows, int64(len(batch)), err)
	if err != nil {
		return fmt.Errorf("批量写入 Kafka 失败: %w", err)
	}
	// 尾部可能是未提交的大事务片段，只持久化已确认的最后一个完整事务。
	s := l.sink
	var last kafkaWrite
	for i, w := range batch {
		offset := records[i].Offset
		if w.pos.Name == "" {
			l.ks.RecordProduced(l.topic, s.task, s.id, s.checkpointID, w.rows, w.bytes, offset, w.table)
		} else {
			last = w
			l.ks.RecordCommit(l.topic, s.task, s.id, s.checkpointID, offset, w.pos.String(), w.rows)
		}
	}
	if last.pos.Name != "" {
		start = s.pipe.begin(checkpoint)
		err := s.saveProducerState(l.ctx, l.topic, last.pos, last.gtid)
		s.pipe.end(checkpoint, start, 0, 0, err)
		if err != nil {
			return err
		}
		s.observe(last.pos)
	}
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
		s.retryBI()
		s.run.svc.log(s.task, "error", fmt.Sprintf("目标 %s Kafka 采集重试 (第 %d 次): %v", s.id, attempt+1, err))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second << min(attempt, 5)):
		}
	}
}

func (s *replicaTarget) produceOnceKafka(ctx context.Context, topic string, ks *KafkaService) (result error) {
	p, g, err := s.loadProducerStart(ctx, topic)
	if err != nil {
		return err
	}
	c, err := canal.NewCanal(s.config)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	l := &kafkaProducerListener{ctx: ctx, sink: s, ks: ks, topic: topic, last: time.Now(), previous: p, queue: make(chan kafkaWrite)}
	c.SetEventHandler(l)
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { defer close(done); c.Close() })
	writer := make(chan error, 1)
	go func() { err := l.writeBatches(); writer <- err; cancel() }()
	defer func() {
		close(l.queue)
		if err := <-writer; err != nil {
			result = err
		}
		cancel()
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
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if s.run.svc.metrics.analytics() != nil {
		d := BIDim{TaskID: s.task, SourceID: s.run.sourceID, TargetID: s.id, Phase: "incremental"}
		if err = queueBI(ctx, tx, s.database, []biBucket{{Stamp: time.Now().UnixMilli(), BIDim: d, BICount: BICount{Duplicates: 1}}}); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, "UPDATE "+s.table+" SET kafka_offset=? WHERE task_id=? AND target_id=?", offset, s.task, s.checkpointID)
	if err != nil {
		return err
	}
	return tx.Commit()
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
	ks.flowMu.Lock()
	flow := ks.flowLocked(topic, s.task, s.id, s.checkpointID)
	flow.ConsumedOffset = offset
	if s.pipe != nil {
		s.pipe.next.Store(offset)
	}
	calcLag(flow)
	ks.flowMu.Unlock()
	q := s.newInsertQueue(ctx)
	cl, err := ks.NewConsumer(topic, offset, q != nil)
	if err != nil {
		return err
	}
	defer cl.Close()
	var buf []*BinlogEvent
	var bufBytes int
	var pending []kafkaInsert
	var pendingBytes, pendingRows int
	complete := func(end kafkaInsert, count int, rows int64, dup bool) error {
		if dup {
			if err := s.saveKafkaOffset(ctx, end.offset); err != nil {
				return err
			}
		} else {
			lastPos = end.pos
			if end.gtid != "" {
				lastGTID = end.gtid
			}
			s.observe(end.pos)
		}
		if s.pipe != nil {
			s.pipe.next.Store(end.offset)
		}
		ks.recordConsumed(topic, end.offset, int(rows), s.task, s.id, s.checkpointID, count)
		return nil
	}
	apply := func(events []*BinlogEvent, end kafkaInsert, count int) error {
		dup, rows, err := s.applyKafkaTx(ctx, events, end.pos, end.gtid, end.offset, lastPos, lastGTID, end.source, count)
		if err != nil {
			return err
		}
		return complete(end, count, rows, dup)
	}
	if q != nil {
		q.complete = complete
		q.serial = apply
		defer q.abort()
	}
	flush := func() error {
		if len(pending) == 0 {
			return nil
		}
		var err error
		if q != nil {
			err = q.submit(pending, pendingRows)
		} else {
			err = flushKafkaInserts(pending, apply)
		}
		clear(pending)
		pending = pending[:0]
		pendingBytes = 0
		pendingRows = 0
		return err
	}
	for {
		start := s.pipe.begin(poll)
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			s.pipe.end(poll, start, 0, 0, nil)
			return ctx.Err()
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			s.pipe.end(poll, start, 0, 0, errs[0].Err)
			return fmt.Errorf("Kafka 消费失败: %w", errs[0].Err)
		}
		if s.pipe != nil {
			fetches.EachPartition(func(p kgo.FetchTopicPartition) { s.pipe.watermark.Store(p.HighWatermark) })
		}
		records := fetches.Records()
		s.pipe.end(poll, start, 0, int64(len(records)), nil)
		for _, rec := range records {
			var env kafkaEnvelope
			start := s.pipe.begin(consume)
			err := json.Unmarshal(rec.Value, &env)
			s.pipe.end(consume, start, int64(len(env.Events)), 1, err)
			if err != nil {
				return fmt.Errorf("Kafka 消息解析失败 offset=%d: %w", rec.Offset, err)
			}
			nextOffset := rec.Offset + 1
			switch env.Kind {
			case "row":
				if env.First {
					bufBytes = 0
				}
				bufBytes += len(rec.Value)
				buf = env.appendRows(buf)
			case "commit":
				if env.Pos == nil {
					return fmt.Errorf("Kafka 提交标记缺少位点")
				}
				pos := mysql.Position{Name: env.Pos.Name, Pos: env.Pos.Pos}
				end := kafkaInsert{pos: pos, gtid: env.GTID, offset: nextOffset, source: env.SourceTime}
				prev, g := lastPos, lastGTID
				if q != nil && len(q.jobs) > 0 {
					tail := q.jobs[len(q.jobs)-1].end()
					prev, g = tail.pos, tail.gtid
				}
				if n := len(pending); n > 0 {
					prev, g = pending[n-1].pos, pending[n-1].gtid
				}
				// 重放时空事务也要清除未提交片段。
				if env.RowCount != nil && *env.RowCount == 0 {
					buf = buf[:0]
				}
				if err := env.validateCommit(prev, len(buf)); err != nil {
					return fmt.Errorf("Kafka offset=%d: %w", rec.Offset, err)
				}
				if !ks.cfg.StrictTransactions && bufBytes <= kafkaRowRecordLimit && mergeableInserts(buf) &&
					!kafkaTxApplied(pos, env.GTID, prev, g, s.useGTID) {
					// buf 的底层数组会被下一笔事务复用，保留独立的源事务边界。
					end.events = slices.Clone(buf)
					if len(pending) > 0 && (len(pending) >= 256 || pendingRows+len(buf) > kafkaMergeRows || pendingBytes+bufBytes > kafkaRowRecordLimit || !pending[0].compatible(end)) {
						if err := flush(); err != nil {
							return err
						}
					}
					pending = append(pending, end)
					pendingBytes += bufBytes
					pendingRows += len(buf)
				} else {
					if err := flush(); err != nil {
						return err
					}
					if err := q.drain(); err != nil {
						return err
					}
					if err := apply(buf, end, 1); err != nil {
						return err
					}
				}
				buf = buf[:0]
				bufBytes = 0
			default:
				return fmt.Errorf("未知 Kafka 消息类型 %q offset=%d", env.Kind, rec.Offset)
			}
		}
		if err := flush(); err != nil {
			return err
		}
		if err := q.drain(); err != nil {
			return err
		}
	}
}

func (env kafkaEnvelope) validateCommit(prev mysql.Position, rows int) error {
	if env.RowCount != nil && int64(rows) != *env.RowCount {
		return fmt.Errorf("事务行数不匹配，收到 %d，期望 %d", rows, *env.RowCount)
	}
	if p := env.Previous; p != nil && (mysql.Position{Name: p.Name, Pos: p.Pos}).Compare(prev) > 0 {
		return fmt.Errorf("事务位点不连续，当前 %s，前序 %s:%d", prev, p.Name, p.Pos)
	}
	return nil
}

type kafkaInsert struct {
	events []*BinlogEvent
	pos    mysql.Position
	gtid   string
	offset int64
	source uint32
}

func sameInsertShape(a, b *BinlogEvent) bool {
	if a.Database != b.Database || a.Table != b.Table || len(a.Data) != len(b.Data) {
		return false
	}
	for key := range a.Data {
		if _, ok := b.Data[key]; !ok {
			return false
		}
	}
	return true
}

func mergeableInserts(events []*BinlogEvent) bool {
	if len(events) == 0 || len(events) > kafkaMergeRows {
		return false
	}
	for i, ev := range events {
		if ev == nil || ev.Type != "insert" || len(ev.Data) == 0 || (i > 0 && !sameInsertShape(events[0], ev)) {
			return false
		}
	}
	return true
}

func (a kafkaInsert) compatible(b kafkaInsert) bool {
	return a.source == b.source && sameInsertShape(a.events[0], b.events[0])
}

type batchInsertFailure struct{ error }

func (e batchInsertFailure) Unwrap() error { return e.error }

func flushKafkaInserts(batch []kafkaInsert, apply func([]*BinlogEvent, kafkaInsert, int) error) error {
	if len(batch) == 1 {
		return apply(batch[0].events, batch[0], 1)
	}
	var n int
	for _, t := range batch {
		n += len(t.events)
	}
	events := make([]*BinlogEvent, 0, n)
	for _, t := range batch {
		events = append(events, t.events...)
	}
	err := apply(events, batch[len(batch)-1], len(batch))
	// 只在 INSERT 失败且整批回滚后逐事务重试。提交结果不明时不能盲目重放。
	var failure batchInsertFailure
	if !errors.As(err, &failure) {
		return err
	}
	for _, t := range batch {
		if err := apply(t.events, t, 1); err != nil {
			return err
		}
	}
	return nil
}

// 重启时从上次提交位置重读，丢弃 Kafka 中尚无提交标记的旧事务片段。
func (env kafkaEnvelope) appendRows(buf []*BinlogEvent) []*BinlogEvent {
	if env.First {
		buf = buf[:0]
	}
	return append(buf, env.Events...)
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
func (s *replicaTarget) applyKafkaTx(ctx context.Context, events []*BinlogEvent, pos mysql.Position, gtid string, nextOffset int64, lastPos mysql.Position, lastGTID string, sourceTime uint32, transactions int) (duplicate bool, rows int64, err error) {
	if kafkaTxApplied(pos, gtid, lastPos, lastGTID, s.useGTID) {
		return true, 0, nil
	}
	applyStart := s.pipe.begin(apply)
	var skipErr error
	defer func() { s.pipe.end(apply, applyStart, rows, 0, errors.Join(err, skipErr)) }()
	var bytes int64
	for _, ev := range events {
		bytes += rowBytes(ev.Data)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, 0, err
	}
	rollback := func() {
		if tx != nil {
			tx.Rollback()
			tx = nil
		}
	}
	defer rollback()
	ops := make(transactionOps)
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
		start := s.pipe.begin(targetSQL)
		err := w.BatchInsert(ctx, r.db, r.table, names, rowsToInsert)
		s.pipe.end(targetSQL, start, int64(len(rowsToInsert)), 0, err)
		if err != nil {
			if transactions > 1 {
				return batchInsertFailure{err}
			}
			return handle(err, r)
		}
		return nil
	}
	for _, ev := range events {
		rows++
		key := TableKey(ev.Database, ev.Table)
		r, ok := s.mapper.routes[key]
		if !ok {
			continue
		}
		ops.record(r, ev.Type)
		ops.payload(r, ev)
		if skipErr != nil {
			continue
		}
		if ev.Type == "insert" {
			// 合批前已逐行校验字段集合，沿用首行的列顺序。
			names := batchNames
			if transactions == 1 || names == nil {
				names = sortedNames(ev.Data)
			}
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
		if skipErr != nil {
			continue
		}
		h := EventSQLHandler{tx, ctx}
		start := s.pipe.begin(targetSQL)
		e := h.ApplyEvent(ev, r.db, r.table)
		s.pipe.end(targetSQL, start, 1, 0, e)
		if err := handle(e, r); err != nil {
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
	err = s.commitKafkaTx(ctx, tx, pos, gtid, nextOffset, sourceTime, transactions, ops, skipErr, rows, bytes)
	if err != nil {
		return false, 0, err
	}
	return false, rows, nil
}

func (s *replicaTarget) commitKafkaTx(ctx context.Context, tx *sql.Tx, pos mysql.Position, gtid string, nextOffset int64, sourceTime uint32, transactions int, ops transactionOps, skipErr error, rows, bytes int64) error {
	stateStart := s.pipe.begin(targetState)
	err := s.saveWithKafka(ctx, tx, pos, gtid, nextOffset)
	s.pipe.end(targetState, stateStart, 0, 0, err)
	if err != nil {
		return err
	}
	biStart := s.pipe.begin(outbox)
	err = s.stageBI(ctx, tx, ops, skipErr, "", int64(transactions))
	s.pipe.end(outbox, biStart, 0, 0, err)
	if err != nil {
		return err
	}
	start := time.Now()
	commitStart := s.pipe.begin(commit)
	err = tx.Commit()
	s.pipe.end(commit, commitStart, 0, 0, err)
	if err != nil {
		return err
	}
	s.measure(ops, skipErr, start, sourceTime, int64(transactions))
	ops.finish(s.run.svc.metrics, skipErr)
	s.report(ctx, pos, rows, bytes, skipErr)
	return nil
}
