// Command shop 在本地回环测试源库 (127.0.0.1:23306) 的 shop 库中，
// 为每张表随机生成指定行数（默认每表 2000 万行）。
//
// 仅用于本机回环测试环境，使用 dt_seed 账号批量重建并写入。
package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

const defaultDSN = "dt_seed:DtSeed_local_245@tcp(127.0.0.1:23306)/?charset=utf8mb4&timeout=10s&readTimeout=600s&writeTimeout=600s&interpolateParams=true&maxAllowedPacket=67108864"

const (
	letterSet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789__"
	datePoolN = 16384
)

var letterMap [64]byte

func init() {
	for i := 0; i < 64; i++ {
		letterMap[i] = letterSet[i]
	}
}

type rowGen struct {
	r   *rand.Rand
	src [8192]byte
	pos int
}

func newRowGen(seed int64) *rowGen {
	g := &rowGen{r: rand.New(rand.NewSource(seed))}
	g.pos = len(g.src)
	return g
}

func (g *rowGen) nextByte() byte {
	if g.pos >= len(g.src) {
		g.r.Read(g.src[:])
		g.pos = 0
	}
	b := g.src[g.pos]
	g.pos++
	return b
}

func (g *rowGen) randStr(n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = letterMap[g.nextByte()&63]
	}
	return string(b)
}

var (
	datePool []string

	cities    = []string{"Shanghai", "Beijing", "Hangzhou", "Shenzhen", "Guangzhou", "Chengdu", "Wuhan", "Nanjing", "Suzhou", "Chongqing", "Xian", "Tianjin", "Qingdao", "Xiamen", "Changsha", "Zhengzhou"}
	statuses  = []string{"paid", "pending", "shipped", "completed", "cancelled", "refunded"}
	countries = []string{"CN", "CN", "CN", "US", "DE", "JP", "VN", "SG"}
	channels  = []string{"app", "web", "mini", "pos"}
	methods   = []string{"alipay", "wechat", "card", "cash"}
	tagPool   = []string{"new", "active", "vip", "churn", "web", "app", "store", "promo"}
)

func initDatePool() {
	r := rand.New(rand.NewSource(20260101))
	base := time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC)
	const span = 4 * 365 * 24 * 3600
	datePool = make([]string, datePoolN)
	for i := range datePool {
		datePool[i] = base.Add(time.Duration(r.Intn(span)) * time.Second).Format("2006-01-02 15:04:05")
	}
}

func appInt(b []byte, v int64) []byte {
	return strconv.AppendInt(append(b, ','), v, 10)
}

func appLit(b []byte, s string) []byte {
	b = append(b, ',', '\'')
	b = append(b, s...)
	return append(b, '\'')
}

func appMoney(b []byte, cents int64) []byte {
	b = append(b, ',')
	if cents < 0 {
		b = append(b, '-')
		cents = -cents
	}
	b = strconv.AppendInt(b, cents/100, 10)
	b = append(b, '.')
	f := cents % 100
	return append(b, byte('0'+f/10), byte('0'+f%10))
}

func appDate(b []byte, r *rand.Rand) []byte {
	b = append(b, ',', '\'')
	b = append(b, datePool[r.Intn(len(datePool))]...)
	return append(b, '\'')
}

func appDateOnly(b []byte, r *rand.Rand) []byte {
	b = append(b, ',', '\'')
	b = append(b, datePool[r.Intn(len(datePool))][:10]...)
	return append(b, '\'')
}

func appPrefixed(b []byte, g *rowGen, prefix string, n int) []byte {
	b = append(b, ',', '\'')
	b = append(b, prefix...)
	for i := 0; i < n; i++ {
		b = append(b, letterMap[g.nextByte()&63])
	}
	return append(b, '\'')
}

func appDigits(b []byte, g *rowGen, prefix string, n int) []byte {
	b = append(b, ',', '\'')
	b = append(b, prefix...)
	for i := 0; i < n; i++ {
		b = append(b, byte('0'+g.nextByte()%10))
	}
	return append(b, '\'')
}

func appEmail(b []byte, g *rowGen) []byte {
	b = append(b, ',', '\'')
	b = append(b, "user"...)
	for i := 0; i < 12; i++ {
		b = append(b, byte('a'+g.nextByte()%26))
	}
	return append(b, "@example.com'"...)
}

func pick(r *rand.Rand, s []string) string { return s[r.Intn(len(s))] }

func appJSONMeta(b []byte, g *rowGen, r *rand.Rand, id int64) []byte {
	b = append(b, ',', '\'', '{')
	b = append(b, `"channel":"`...)
	b = append(b, pick(r, channels)...)
	b = append(b, `","risk":`...)
	b = strconv.AppendInt(b, id%10, 10)
	b = append(b, '}')
	return append(b, '\'')
}

func appJSONTags(b []byte, g *rowGen, r *rand.Rand) []byte {
	b = append(b, ',', '\'', '[')
	b = append(b, '"')
	b = append(b, pick(r, tagPool)...)
	b = append(b, '"', ',', '"')
	b = append(b, pick(r, tagPool)...)
	b = append(b, '"', ']')
	return append(b, '\'')
}

// ---------- 表定义 ----------

type tableSpec struct {
	Table   string
	Columns string
	DDL     string
	Row     func([]byte, *rowGen, *rand.Rand, int64, int64) []byte
}

var specs = []tableSpec{
	{
		Table:   "customers",
		Columns: "id,name,city",
		DDL: `CREATE TABLE shop.customers (
  id INT NOT NULL,
  name VARCHAR(80) DEFAULT NULL,
  city VARCHAR(32) DEFAULT NULL,
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		Row: func(b []byte, g *rowGen, r *rand.Rand, id, rows int64) []byte {
			b = append(b, '(')
			b = strconv.AppendInt(b, id, 10)
			b = appPrefixed(b, g, "Customer ", 10)
			b = appLit(b, pick(r, cities))
			return append(b, ')')
		},
	},
	{
		Table:   "orders",
		Columns: "id,customer_id,amount,status,created_at",
		DDL: `CREATE TABLE shop.orders (
  id INT NOT NULL,
  customer_id INT DEFAULT NULL,
  amount DECIMAL(12,2) DEFAULT NULL,
  status VARCHAR(16) DEFAULT NULL,
  created_at DATETIME DEFAULT NULL,
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		Row: func(b []byte, g *rowGen, r *rand.Rand, id, rows int64) []byte {
			b = append(b, '(')
			b = strconv.AppendInt(b, id, 10)
			b = appInt(b, r.Int63n(rows)+1)
			b = appMoney(b, r.Int63n(2_000_000)+100)
			b = appLit(b, pick(r, statuses))
			b = appDate(b, r)
			return append(b, ')')
		},
	},
	{
		Table:   "products",
		Columns: "id,sku,stock",
		DDL: `CREATE TABLE shop.products (
  id INT NOT NULL,
  sku VARCHAR(20) DEFAULT NULL,
  stock INT DEFAULT NULL,
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		Row: func(b []byte, g *rowGen, r *rand.Rand, id, rows int64) []byte {
			b = append(b, '(')
			b = strconv.AppendInt(b, id, 10)
			b = appPrefixed(b, g, "SKU-", 12)
			b = appInt(b, int64(r.Intn(100_000)))
			return append(b, ')')
		},
	},
	{
		Table:   "suppliers",
		Columns: "id,name,contact_name,phone,country,created_at",
		DDL: `CREATE TABLE shop.suppliers (
  id INT NOT NULL,
  name VARCHAR(100) NOT NULL,
  contact_name VARCHAR(60) DEFAULT NULL,
  phone VARCHAR(32) DEFAULT NULL,
  country VARCHAR(32) NOT NULL DEFAULT 'CN',
  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		Row: func(b []byte, g *rowGen, r *rand.Rand, id, rows int64) []byte {
			b = append(b, '(')
			b = strconv.AppendInt(b, id, 10)
			b = appPrefixed(b, g, "Supplier ", 16)
			if r.Intn(10) == 0 {
				b = append(b, ",NULL"...)
			} else {
				b = appPrefixed(b, g, "Contact ", 8)
			}
			if r.Intn(10) == 0 {
				b = append(b, ",NULL"...)
			} else {
				b = appDigits(b, g, "138", 8)
			}
			b = appLit(b, pick(r, countries))
			b = appDate(b, r)
			return append(b, ')')
		},
	},
	{
		Table:   "categories",
		Columns: "id,parent_id,name,sort_no",
		DDL: `CREATE TABLE shop.categories (
  id INT NOT NULL,
  parent_id INT DEFAULT NULL,
  name VARCHAR(80) NOT NULL,
  sort_no INT NOT NULL DEFAULT 0,
  PRIMARY KEY (id),
  KEY idx_categories_parent (parent_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		Row: func(b []byte, g *rowGen, r *rand.Rand, id, rows int64) []byte {
			b = append(b, '(')
			b = strconv.AppendInt(b, id, 10)
			if id%100 == 0 {
				b = append(b, ",NULL"...)
			} else {
				b = appInt(b, r.Int63n(rows)+1)
			}
			b = appPrefixed(b, g, "Category ", 12)
			b = appInt(b, int64(r.Intn(10_000)))
			return append(b, ')')
		},
	},
	{
		Table:   "order_items",
		Columns: "order_id,line_no,product_id,quantity,unit_price,discount",
		DDL: `CREATE TABLE shop.order_items (
  order_id INT NOT NULL,
  line_no INT NOT NULL,
  product_id INT NOT NULL,
  quantity INT NOT NULL,
  unit_price DECIMAL(12,2) NOT NULL,
  discount DECIMAL(12,2) NOT NULL DEFAULT 0.00,
  PRIMARY KEY (order_id, line_no),
  KEY idx_order_items_product (product_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		Row: func(b []byte, g *rowGen, r *rand.Rand, id, rows int64) []byte {
			b = append(b, '(')
			b = strconv.AppendInt(b, (id+1)/2, 10)
			b = appInt(b, (id-1)%2+1)
			b = appInt(b, r.Int63n(rows)+1)
			b = appInt(b, int64(r.Intn(10)+1))
			b = appMoney(b, r.Int63n(1_000_000)+100)
			b = appMoney(b, r.Int63n(5_000))
			return append(b, ')')
		},
	},
	{
		Table:   "payments",
		Columns: "id,order_id,method,amount,paid_at,extra",
		DDL: `CREATE TABLE shop.payments (
  id BIGINT NOT NULL,
  order_id INT NOT NULL,
  method ENUM('alipay','wechat','card','cash') NOT NULL,
  amount DECIMAL(12,2) NOT NULL,
  paid_at DATETIME DEFAULT NULL,
  extra JSON DEFAULT NULL,
  PRIMARY KEY (id),
  UNIQUE KEY uk_payments_order (order_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		Row: func(b []byte, g *rowGen, r *rand.Rand, id, rows int64) []byte {
			b = append(b, '(')
			b = strconv.AppendInt(b, id, 10)
			b = appInt(b, id)
			b = appLit(b, pick(r, methods))
			b = appMoney(b, r.Int63n(2_000_000)+100)
			if r.Intn(15) == 0 {
				b = append(b, ",NULL"...)
			} else {
				b = appDate(b, r)
			}
			b = appJSONMeta(b, g, r, id)
			return append(b, ')')
		},
	},
	{
		Table:   "customer_profiles",
		Columns: "customer_id,email,phone,birth_date,vip_level,tags,updated_at",
		DDL: `CREATE TABLE shop.customer_profiles (
  customer_id INT NOT NULL,
  email VARCHAR(120) DEFAULT NULL,
  phone VARCHAR(32) DEFAULT NULL,
  birth_date DATE DEFAULT NULL,
  vip_level TINYINT NOT NULL DEFAULT 0,
  tags JSON DEFAULT NULL,
  updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (customer_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		Row: func(b []byte, g *rowGen, r *rand.Rand, id, rows int64) []byte {
			b = append(b, '(')
			b = strconv.AppendInt(b, id, 10)
			if r.Intn(20) == 0 {
				b = append(b, ",NULL"...)
			} else {
				b = appEmail(b, g)
			}
			if r.Intn(20) == 0 {
				b = append(b, ",NULL"...)
			} else {
				b = appDigits(b, g, "139", 8)
			}
			b = appDateOnly(b, r)
			b = appInt(b, int64(r.Intn(6)))
			b = appJSONTags(b, g, r)
			b = appDate(b, r)
			return append(b, ')')
		},
	},
}

func runTable(ctx context.Context, db *sql.DB, spec tableSpec, rows int64, batchSize int, progress *atomic.Int64) (int64, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Close()

	for _, q := range []string{
		"SET SESSION sql_log_bin=0",
		"SET SESSION unique_checks=0",
		"SET SESSION foreign_key_checks=0",
	} {
		if _, err := conn.ExecContext(ctx, q); err != nil {
			log.Printf("[warn] shop.%s %s: %v", spec.Table, q, err)
		}
	}
	if _, err := conn.ExecContext(ctx, "DROP TABLE IF EXISTS shop."+spec.Table); err != nil {
		return 0, fmt.Errorf("drop table shop.%s: %w", spec.Table, err)
	}
	if _, err := conn.ExecContext(ctx, spec.DDL); err != nil {
		return 0, fmt.Errorf("create table shop.%s: %w", spec.Table, err)
	}

	prefix := "INSERT INTO shop." + spec.Table + " (" + spec.Columns + ") VALUES "
	g := newRowGen(int64(len(spec.Table))*7919 + rows)
	buf := make([]byte, 0, batchSize*320+len(prefix)+256)
	start := time.Now()
	var written int64
	for id := int64(1); id <= rows; {
		if err := ctx.Err(); err != nil {
			return written, err
		}
		n := batchSize
		if rem := rows - id + 1; int64(n) > rem {
			n = int(rem)
		}
		buf = buf[:0]
		buf = append(buf, prefix...)
		for i := 0; i < n; i++ {
			if i > 0 {
				buf = append(buf, ',')
			}
			buf = spec.Row(buf, g, g.r, id, rows)
			id++
		}
		if _, err := conn.ExecContext(ctx, string(buf)); err != nil {
			return written, fmt.Errorf("insert shop.%s near id=%d: %w", spec.Table, id, err)
		}
		written += int64(n)
		progress.Add(int64(n))
	}
	log.Printf("[done] shop.%s rows=%d elapsed=%s (%.0f rows/s)", spec.Table, written, time.Since(start).Round(time.Second), float64(written)/max(1, time.Since(start).Seconds()))
	return written, nil
}

func main() {
	dsn := flag.String("dsn", defaultDSN, "源库 DSN")
	rows := flag.Int64("rows", 20_000_000, "每张表生成的行数")
	batch := flag.Int("batch", 1000, "每批 INSERT 行数")
	workers := flag.Int("workers", 4, "并发写入的表数量上限")
	rebuild := flag.Bool("rebuild", false, "删除并重建 shop 的八张测试表，清空原有数据")
	flag.Parse()
	if !*rebuild || *batch < 1 || *rows > 2147483647 {
		log.Fatal("重建会清空原表，需指定 -rebuild，且 batch 必须为正，rows 不得超过 INT 上限")
	}
	if *rows < 1 {
		log.Fatalf("-rows 必须大于 0")
	}
	if *workers < 1 {
		*workers = 1
	}

	initDatePool()
	db, err := sql.Open("mysql", *dsn)
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(len(specs) + 4)
	db.SetMaxIdleConns(len(specs) + 4)
	db.SetConnMaxLifetime(0)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		log.Fatalf("ping source db: %v", err)
	}

	total := int64(len(specs)) * *rows
	var progress atomic.Int64
	start := time.Now()
	writerDone := make(chan struct{})
	go func() {
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		last := int64(0)
		lastAt := time.Now()
		for {
			select {
			case <-writerDone:
				return
			case now := <-t.C:
				cur := progress.Load()
				rate := float64(cur-last) / now.Sub(lastAt).Seconds()
				last, lastAt = cur, now
				log.Printf("[progress] %d / %d (%.2f%%) %.0f rows/s elapsed=%s", cur, total, float64(cur)*100/float64(total), rate, time.Since(start).Round(time.Second))
			}
		}
	}()

	var wg sync.WaitGroup
	errCh := make(chan error, len(specs))
	sem := make(chan struct{}, *workers)
	for _, spec := range specs {
		spec := spec
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			if _, err := runTable(ctx, db, spec, *rows, *batch, &progress); err != nil {
				errCh <- err
				cancel()
			}
		}()
	}
	wg.Wait()
	close(writerDone)

	select {
	case err := <-errCh:
		log.Fatalf("[failed] %v (written=%d)", err, progress.Load())
	default:
	}
	if progress.Load() != total {
		log.Fatalf("[incomplete] written=%d total=%d", progress.Load(), total)
	}
	log.Printf("[all done] rows=%d elapsed=%s avg=%.0f rows/s", total, time.Since(start).Round(time.Second), float64(total)/max(1, time.Since(start).Seconds()))
}
