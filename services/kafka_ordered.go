package services

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"time"
)

// Only the consumer owns jobs and advances the checkpoint. Workers execute
// independent INSERTs in open transactions and never commit them.
type insertQueue struct {
	ctx      context.Context
	s        *replicaTarget
	route    route
	pk       string
	limit    int
	jobs     []*insertJob
	serial   func([]*BinlogEvent, kafkaInsert, int) error
	complete func(kafkaInsert, int, int64, bool) error
}
type insertJob struct {
	batch   []kafkaInsert
	keys    map[int64]struct{}
	rows    int
	tx      *sql.Tx
	started time.Time
	done    chan struct{}
	bytes   int64
	err     error
}

func (j *insertJob) end() kafkaInsert { return j.batch[len(j.batch)-1] }

func (s *replicaTarget) newInsertQueue(ctx context.Context) *insertQueue {
	cfg := s.run.svc.kafka.cfg
	// A bounded shared pool could have all its connections pinned by pending jobs.
	if cfg.StrictTransactions || cfg.InsertWorkers < 2 || len(s.mapper.routes) != 1 || s.db.Stats().MaxOpenConnections != 0 {
		return nil
	}
	var r route
	for _, r = range s.mapper.routes {
	}
	if cfg.ParallelTarget != TableKey(r.db, r.table) {
		return nil
	}
	const probe = `SELECT c.column_name FROM information_schema.columns c
 JOIN information_schema.tables t USING(table_schema,table_name)
 WHERE c.table_schema=? AND c.table_name=? AND t.engine='InnoDB'
 AND c.column_key='PRI' AND c.data_type IN ('tinyint','smallint','mediumint','int')
 AND (SELECT COUNT(*) FROM information_schema.statistics i WHERE i.table_schema=c.table_schema AND i.table_name=c.table_name AND i.non_unique=0)=1
 AND NOT EXISTS (SELECT 1 FROM information_schema.columns x WHERE x.table_schema=c.table_schema AND x.table_name=c.table_name AND x.extra LIKE '%auto_increment%')
 AND NOT EXISTS (SELECT 1 FROM information_schema.key_column_usage k WHERE k.table_schema=c.table_schema AND k.table_name=c.table_name AND k.referenced_table_name IS NOT NULL)
 AND NOT EXISTS (SELECT 1 FROM information_schema.triggers tr WHERE tr.event_object_schema=c.table_schema AND tr.event_object_table=c.table_name)
 AND EXISTS (SELECT 1 FROM information_schema.user_privileges u WHERE u.privilege_type='TRIGGER' AND u.grantee=CONCAT(QUOTE(SUBSTRING_INDEX(CURRENT_USER(),'@',1)),'@',QUOTE(SUBSTRING_INDEX(CURRENT_USER(),'@',-1))))`
	var pk string
	if err := s.db.QueryRowContext(ctx, probe, r.db, r.table).Scan(&pk); err != nil {
		return nil
	}
	return &insertQueue{ctx: ctx, s: s, route: r, pk: pk, limit: min(8, cfg.InsertWorkers)}
}

func (q *insertQueue) keys(batch []kafkaInsert, n int) map[int64]struct{} {
	ids := make(map[int64]struct{}, n)
	for _, t := range batch {
		for _, e := range t.events {
			// Kafka JSON numbers are decoded as float64. INT keys are exact.
			x, ok := e.Data[q.pk].(float64)
			id := int64(x)
			if !ok || float64(id) != x || id < 1 || id > 2147483647 {
				return nil
			}
			if _, dup := ids[id]; dup {
				return nil
			}
			ids[id] = struct{}{}
			for _, j := range q.jobs {
				if _, overlap := j.keys[id]; overlap {
					return nil
				}
			}
		}
	}
	return ids
}

func (q *insertQueue) submit(batch []kafkaInsert, n int) error {
	if len(q.jobs) == q.limit {
		if err := q.finish(); err != nil {
			return err
		}
	}
	first := batch[0].events[0]
	_, mapped := q.s.mapper.routes[TableKey(first.Database, first.Table)]
	ids := q.keys(batch, n)
	if !mapped || ids == nil || len(batch) < 2 {
		if err := q.drain(); err != nil {
			return err
		}
		return flushKafkaInserts(batch, q.serial)
	}
	j := &insertJob{batch: slices.Clone(batch), keys: ids, rows: n, done: make(chan struct{}), started: q.s.pipe.begin(apply)}
	q.jobs = append(q.jobs, j)
	go func() {
		defer close(j.done)
		j.tx, j.err = q.s.db.BeginTx(q.ctx, nil)
		if j.err != nil {
			return
		}
		names := sortedNames(first.Data)
		rows := make([][]any, 0, n)
		for _, t := range j.batch {
			for _, e := range t.events {
				row := make([]any, len(names))
				for i, k := range names {
					row[i] = e.Data[k]
				}
				rows = append(rows, row)
				j.bytes += rowBytes(e.Data)
			}
		}
		w := MySQLWriter{tx: j.tx}
		start := q.s.pipe.begin(targetSQL)
		j.err = w.BatchInsert(q.ctx, q.route.db, q.route.table, names, rows)
		q.s.pipe.end(targetSQL, start, int64(n), 0, j.err)
	}()
	return nil
}

func (q *insertQueue) abort() {
	// Roll back jobs before serial replay, including jobs that finished out of order.
	for _, j := range q.jobs {
		<-j.done
		if j.tx != nil {
			_ = j.tx.Rollback()
		}
		q.s.pipe.end(apply, j.started, 0, 0, errors.New("未提交并行批次"))
	}
	q.jobs = nil
}
func (q *insertQueue) finish() error {
	j := q.jobs[0]
	<-j.done
	if j.err != nil {
		pending := q.jobs
		q.abort()
		if q.ctx.Err() != nil || j.tx == nil {
			return j.err
		}
		for _, job := range pending {
			if err := flushKafkaInserts(job.batch, q.serial); err != nil {
				return err
			}
		}
		return nil
	}
	end := j.end()
	n := int64(j.rows)
	ops := transactionOps{TableKey(q.route.db, q.route.table): {Insert: n, Bytes: j.bytes}}
	err := q.s.commitKafkaTx(q.ctx, j.tx, end.pos, end.gtid, end.offset, end.source, len(j.batch), ops, nil, n, j.bytes)
	q.s.pipe.end(apply, j.started, n, 0, err)
	q.jobs = q.jobs[1:]
	if err != nil {
		_ = j.tx.Rollback()
		return err
	} // Never replay an ambiguous COMMIT.
	return q.complete(end, len(j.batch), n, false)
}
func (q *insertQueue) drain() error {
	for q != nil && len(q.jobs) > 0 {
		if err := q.finish(); err != nil {
			return err
		}
	}
	return nil
}
