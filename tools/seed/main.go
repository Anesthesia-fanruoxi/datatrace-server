// Command seed 在本地回环测试源库 (127.0.0.1:23306) 中生成多库多表随机测试数据。
//
// 默认生成 4 个库、16 张表、合计 100,000,000 行：
//   mall_order : orders / order_items / payments / refunds
//   mall_user  : users / user_address / user_login_log / user_points
//   mall_goods : goods / goods_sku / goods_stock / goods_price_history
//   mall_log   : event_log / api_access_log / message_queue_log / audit_log
//
// 仅用于本机回环测试环境，使用 dt_seed 账号对源库进行批量写入。
package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"log"
	"math"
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

type rowGen struct {
	r   *rand.Rand
	src [8192]byte
	pos int
}

func newRowGen(seed int64) *rowGen { return &rowGen{r: rand.New(rand.NewSource(seed))} }

const letterSet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789__"

var letterMap [64]byte

func init() {
	for i := 0; i < 64; i++ {
		letterMap[i] = letterSet[i]
	}
}

// nextByte 批量从 math/rand 读取随机字节，避免逐字符调用 Rand.Intn 的开销。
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

// ---------- 随机值池 ----------

var (
	datePool []string

	cities    = []string{"Shanghai", "Beijing", "Hangzhou", "Shenzhen", "Guangzhou", "Chengdu", "Wuhan", "Nanjing", "Suzhou", "Chongqing", "Xian", "Tianjin", "Qingdao", "Xiamen", "Changsha", "Zhengzhou", "Jinan", "Hefei", "Fuzhou", "Kunming"}
	provinces = []string{"Shanghai", "Beijing", "Zhejiang", "Guangdong", "Sichuan", "Hubei", "Jiangsu", "Chongqing", "Shaanxi", "Shandong", "Fujian", "Hunan", "Henan", "Anhui", "Yunnan"}
	statuses  = []string{"pending", "paid", "shipped", "completed", "cancelled", "refunding"}
	channels  = []string{"alipay", "wechat", "card", "balance", "applepay", "unionpay"}
	operators = []string{"admin", "system", "op_zhang", "op_li", "op_wang", "service_bot", "warehouse_01"}
	devices   = []string{"iPhone15", "iPhone14", "Pixel8", "Mate60", "Mi14", "iPadAir", "Windows11", "MacBookPro", "Ubuntu22"}
	oses      = []string{"iOS", "Android", "Windows", "macOS", "Linux", "HarmonyOS"}
	categories = []string{"electronics", "clothing", "home", "books", "sports", "beauty", "food", "toys", "auto", "outdoor"}
	brands    = []string{"Aurora", "Nova", "Vertex", "Lumen", "Kite", "Orbit", "Pulse", "Zenith", "Atlas", "Echo"}
	suppliers = []string{"HangzhouSupply", "ShenzhenTech", "ShanghaiTrade", "ChengduGoods", "GuangzhouParts", "WuhanLogistics"}
	warehouses = []string{"WH-SH-01", "WH-BJ-02", "WH-SZ-03", "WH-CD-04", "WH-WH-05", "WH-HZ-06"}
	colors    = []string{"black", "white", "silver", "blue", "red", "green", "gray", "gold", "purple", "orange"}
	sizes     = []string{"S", "M", "L", "XL", "XXL", "128G", "256G", "512G", "1T"}
	eventTypes = []string{"page_view", "add_cart", "checkout", "pay_success", "search", "share", "comment", "login", "logout", "coupon"}
	pointSources = []string{"order_reward", "signin", "promo", "review", "refund", "invite", "exchange", "compensate"}
	methods   = []string{"GET", "POST", "PUT", "DELETE", "PATCH"}
	resources = []string{"orders", "users", "goods", "carts", "coupons", "payments", "refunds", "addresses", "comments", "search"}
	codes     = []int{200, 200, 200, 201, 204, 400, 401, 403, 404, 429, 500}
	uaList    = []string{"Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/131.0", "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_5) Safari/605.1.15", "Mozilla/5.0 (iPhone; CPU iPhone OS 18_1) Mobile/15E148", "Mozilla/5.0 (Linux; Android 15; Pixel 8) Chrome/130.0", "Dalvik/2.1.0 (Linux; U; Android 14; Mi14)", "curl/8.12.1"}
	topics    = []string{"order.created", "order.paid", "order.shipped", "order.cancelled", "user.registered", "goods.stock.changed", "coupon.issued", "payment.refunded"}
	msgStatus = []string{"pending", "sent", "consumed", "failed", "retry"}
	actions   = []string{"create", "update", "delete", "export", "login", "approve", "reject", "grant", "revoke"}
)

func initDatePool() {
	r := rand.New(rand.NewSource(20260101))
	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	const span = 3 * 365 * 24 * 3600
	datePool = make([]string, 16384)
	for i := range datePool {
		datePool[i] = base.Add(time.Duration(r.Intn(span)) * time.Second).Format("2006-01-02 15:04:05")
	}
}

// ---------- 行字段拼接工具（均带前导逗号） ----------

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

// appChars 写入带引号的随机字符串（长度 n）。
func appChars(b []byte, g *rowGen, n int) []byte {
	b = append(b, ',', '\'')
	for i := 0; i < n; i++ {
		b = append(b, letterMap[g.nextByte()&63])
	}
	return append(b, '\'')
}

// appPrefixed 写入 "前缀 + n 位随机字母数字"。
func appPrefixed(b []byte, g *rowGen, prefix string, n int) []byte {
	b = append(b, ',', '\'')
	b = append(b, prefix...)
	for i := 0; i < n; i++ {
		b = append(b, letterMap[g.nextByte()&63])
	}
	return append(b, '\'')
}

// appDigits 写入带前缀随机数字串。
func appDigits(b []byte, g *rowGen, prefix string, n int) []byte {
	b = append(b, ',', '\'')
	b = append(b, prefix...)
	for i := 0; i < n; i++ {
		b = append(b, byte('0'+g.nextByte()%10))
	}
	return append(b, '\'')
}

func appIP(b []byte, g *rowGen) []byte {
	b = append(b, ',', '\'')
	b = append(b, "10."...)
	b = strconv.AppendInt(b, int64(g.nextByte()%255), 10)
	b = append(b, '.')
	b = strconv.AppendInt(b, int64(g.nextByte()%255), 10)
	b = append(b, '.')
	b = strconv.AppendInt(b, int64(g.nextByte()%255), 10)
	return append(b, '\'')
}

func appEmail(b []byte, g *rowGen) []byte {
	b = append(b, ',', '\'')
	for i := 0; i < 12; i++ {
		b = append(b, byte('a'+g.nextByte()%26))
	}
	return append(b, "@example.com'"...)
}

func pick(r *rand.Rand, s []string) string { return s[r.Intn(len(s))] }

// ---------- 表定义 ----------

type tableSpec struct {
	DB, Table string
	Rows      int64
	Columns   string
	DDL       string
	Row       func([]byte, *rowGen, int64) []byte
}

var specs = []tableSpec{
	// ---------------- mall_order ----------------
	{
		DB: "mall_order", Table: "orders", Rows: 17_000_000,
		Columns: "id,order_no,user_id,goods_id,quantity,amount,discount,status,city,remark,created_at,updated_at",
		DDL: `CREATE TABLE orders (
  id BIGINT NOT NULL,
  order_no CHAR(20) NOT NULL,
  user_id INT NOT NULL,
  goods_id INT NOT NULL,
  quantity INT NOT NULL,
  amount DECIMAL(12,2) NOT NULL,
  discount DECIMAL(10,2) NOT NULL,
  status VARCHAR(16) NOT NULL,
  city VARCHAR(32) NOT NULL,
  remark VARCHAR(120) NOT NULL,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		Row: func(b []byte, g *rowGen, id int64) []byte {
			r := g.r
			b = append(b, '(')
			b = strconv.AppendInt(b, id, 10)
			b = appPrefixed(b, g, "ORD", 17)
			b = appInt(b, int64(r.Intn(3_000_000)+1))
			b = appInt(b, int64(r.Intn(2_000_000)+1))
			b = appInt(b, int64(r.Intn(10)+1))
			b = appMoney(b, r.Int63n(2_000_000)+100)
			b = appMoney(b, r.Int63n(5_000))
			b = appLit(b, pick(r, statuses))
			b = appLit(b, pick(r, cities))
			b = appChars(b, g, 20+r.Intn(50))
			b = appDate(b, r)
			b = appDate(b, r)
			return append(b, ')')
		},
	},
	{
		DB: "mall_order", Table: "order_items", Rows: 14_000_000,
		Columns: "id,order_id,sku_id,goods_name,category,price,quantity,status,created_at",
		DDL: `CREATE TABLE order_items (
  id BIGINT NOT NULL,
  order_id BIGINT NOT NULL,
  sku_id INT NOT NULL,
  goods_name VARCHAR(80) NOT NULL,
  category VARCHAR(32) NOT NULL,
  price DECIMAL(10,2) NOT NULL,
  quantity INT NOT NULL,
  status VARCHAR(16) NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		Row: func(b []byte, g *rowGen, id int64) []byte {
			r := g.r
			b = append(b, '(')
			b = strconv.AppendInt(b, id, 10)
			b = appInt(b, r.Int63n(17_000_000)+1)
			b = appInt(b, int64(r.Intn(5_000_000)+1))
			b = appPrefixed(b, g, "Product-", 36+r.Intn(20))
			b = appLit(b, pick(r, categories))
			b = appMoney(b, r.Int63n(500_000)+100)
			b = appInt(b, int64(r.Intn(5)+1))
			b = appLit(b, pick(r, statuses))
			b = appDate(b, r)
			return append(b, ')')
		},
	},
	{
		DB: "mall_order", Table: "payments", Rows: 6_000_000,
		Columns: "id,payment_no,order_id,user_id,channel,amount,fee,status,trade_no,paid_at,created_at",
		DDL: `CREATE TABLE payments (
  id BIGINT NOT NULL,
  payment_no CHAR(20) NOT NULL,
  order_id BIGINT NOT NULL,
  user_id INT NOT NULL,
  channel VARCHAR(16) NOT NULL,
  amount DECIMAL(12,2) NOT NULL,
  fee DECIMAL(10,2) NOT NULL,
  status VARCHAR(16) NOT NULL,
  trade_no VARCHAR(40) NOT NULL,
  paid_at DATETIME NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		Row: func(b []byte, g *rowGen, id int64) []byte {
			r := g.r
			b = append(b, '(')
			b = strconv.AppendInt(b, id, 10)
			b = appPrefixed(b, g, "PAY", 17)
			b = appInt(b, r.Int63n(17_000_000)+1)
			b = appInt(b, int64(r.Intn(3_000_000)+1))
			b = appLit(b, pick(r, channels))
			b = appMoney(b, r.Int63n(2_000_000)+100)
			b = appMoney(b, r.Int63n(2_000))
			b = appLit(b, pick(r, []string{"success", "success", "pending", "failed", "closed"}))
			b = appPrefixed(b, g, "TXN", 32)
			b = appDate(b, r)
			b = appDate(b, r)
			return append(b, ')')
		},
	},
	{
		DB: "mall_order", Table: "refunds", Rows: 3_000_000,
		Columns: "id,refund_no,order_id,user_id,reason,amount,status,operator,created_at,updated_at",
		DDL: `CREATE TABLE refunds (
  id BIGINT NOT NULL,
  refund_no CHAR(20) NOT NULL,
  order_id BIGINT NOT NULL,
  user_id INT NOT NULL,
  reason VARCHAR(100) NOT NULL,
  amount DECIMAL(12,2) NOT NULL,
  status VARCHAR(16) NOT NULL,
  operator VARCHAR(24) NOT NULL,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		Row: func(b []byte, g *rowGen, id int64) []byte {
			r := g.r
			b = append(b, '(')
			b = strconv.AppendInt(b, id, 10)
			b = appPrefixed(b, g, "REF", 17)
			b = appInt(b, r.Int63n(17_000_000)+1)
			b = appInt(b, int64(r.Intn(3_000_000)+1))
			b = appPrefixed(b, g, "reason-", 30+r.Intn(30))
			b = appMoney(b, r.Int63n(1_000_000)+100)
			b = appLit(b, pick(r, []string{"pending", "approved", "rejected", "completed"}))
			b = appLit(b, pick(r, operators))
			b = appDate(b, r)
			b = appDate(b, r)
			return append(b, ')')
		},
	},

	// ---------------- mall_user ----------------
	{
		DB: "mall_user", Table: "users", Rows: 3_000_000,
		Columns: "id,username,nickname,email,phone,gender,age,city,level,registered_at,last_login",
		DDL: `CREATE TABLE users (
  id BIGINT NOT NULL,
  username VARCHAR(32) NOT NULL,
  nickname VARCHAR(40) NOT NULL,
  email VARCHAR(60) NOT NULL,
  phone CHAR(11) NOT NULL,
  gender TINYINT NOT NULL,
  age TINYINT NOT NULL,
  city VARCHAR(32) NOT NULL,
  level TINYINT NOT NULL,
  registered_at DATETIME NOT NULL,
  last_login DATETIME NOT NULL,
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		Row: func(b []byte, g *rowGen, id int64) []byte {
			r := g.r
			b = append(b, '(')
			b = strconv.AppendInt(b, id, 10)
			b = appDigits(b, g, "user_", 10)
			b = appPrefixed(b, g, "nick-", 10+r.Intn(15))
			b = appEmail(b, g)
			b = appDigits(b, g, "1", 10)
			b = appInt(b, int64(r.Intn(3)))
			b = appInt(b, int64(r.Intn(53)+18))
			b = appLit(b, pick(r, cities))
			b = appInt(b, int64(r.Intn(5)+1))
			b = appDate(b, r)
			b = appDate(b, r)
			return append(b, ')')
		},
	},
	{
		DB: "mall_user", Table: "user_address", Rows: 5_000_000,
		Columns: "id,user_id,receiver,phone,province,city,detail,zip,is_default,created_at",
		DDL: `CREATE TABLE user_address (
  id BIGINT NOT NULL,
  user_id INT NOT NULL,
  receiver VARCHAR(30) NOT NULL,
  phone CHAR(11) NOT NULL,
  province VARCHAR(24) NOT NULL,
  city VARCHAR(24) NOT NULL,
  detail VARCHAR(100) NOT NULL,
  zip CHAR(6) NOT NULL,
  is_default TINYINT NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		Row: func(b []byte, g *rowGen, id int64) []byte {
			r := g.r
			b = append(b, '(')
			b = strconv.AppendInt(b, id, 10)
			b = appInt(b, int64(r.Intn(3_000_000)+1))
			b = appPrefixed(b, g, "Recv-", 6)
			b = appDigits(b, g, "1", 10)
			b = appLit(b, pick(r, provinces))
			b = appLit(b, pick(r, cities))
			b = appPrefixed(b, g, "street-", 30+r.Intn(30))
			b = appDigits(b, g, "", 6)
			b = appInt(b, int64(r.Intn(2)))
			b = appDate(b, r)
			return append(b, ')')
		},
	},
	{
		DB: "mall_user", Table: "user_login_log", Rows: 8_000_000,
		Columns: "id,user_id,ip,device,os,app_version,city,success,created_at",
		DDL: `CREATE TABLE user_login_log (
  id BIGINT NOT NULL,
  user_id INT NOT NULL,
  ip VARCHAR(40) NOT NULL,
  device VARCHAR(24) NOT NULL,
  os VARCHAR(16) NOT NULL,
  app_version VARCHAR(12) NOT NULL,
  city VARCHAR(24) NOT NULL,
  success TINYINT NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		Row: func(b []byte, g *rowGen, id int64) []byte {
			r := g.r
			b = append(b, '(')
			b = strconv.AppendInt(b, id, 10)
			b = appInt(b, int64(r.Intn(3_000_000)+1))
			b = appIP(b, g)
			b = appLit(b, pick(r, devices))
			b = appLit(b, pick(r, oses))
			major := r.Intn(4) + 2
			minor := r.Intn(20)
			patch := r.Intn(10)
			b = appLit(b, fmt.Sprintf("v%d.%d.%d", major, minor, patch))
			b = appLit(b, pick(r, cities))
			b = appInt(b, int64(r.Intn(10)/9))
			b = appDate(b, r)
			return append(b, ')')
		},
	},
	{
		DB: "mall_user", Table: "user_points", Rows: 4_000_000,
		Columns: "id,user_id,change_amount,balance,source,remark,created_at",
		DDL: `CREATE TABLE user_points (
  id BIGINT NOT NULL,
  user_id INT NOT NULL,
  change_amount INT NOT NULL,
  balance INT NOT NULL,
  source VARCHAR(32) NOT NULL,
  remark VARCHAR(80) NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		Row: func(b []byte, g *rowGen, id int64) []byte {
			r := g.r
			b = append(b, '(')
			b = strconv.AppendInt(b, id, 10)
			b = appInt(b, int64(r.Intn(3_000_000)+1))
			b = appInt(b, int64(r.Intn(600)-100))
			b = appInt(b, int64(r.Intn(50_000)))
			b = appLit(b, pick(r, pointSources))
			b = appChars(b, g, 20+r.Intn(30))
			b = appDate(b, r)
			return append(b, ')')
		},
	},

	// ---------------- mall_goods ----------------
	{
		DB: "mall_goods", Table: "goods", Rows: 2_000_000,
		Columns: "id,goods_no,name,category,brand,supplier,status,created_at,updated_at",
		DDL: `CREATE TABLE goods (
  id BIGINT NOT NULL,
  goods_no CHAR(16) NOT NULL,
  name VARCHAR(80) NOT NULL,
  category VARCHAR(32) NOT NULL,
  brand VARCHAR(32) NOT NULL,
  supplier VARCHAR(40) NOT NULL,
  status TINYINT NOT NULL,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		Row: func(b []byte, g *rowGen, id int64) []byte {
			r := g.r
			b = append(b, '(')
			b = strconv.AppendInt(b, id, 10)
			b = appDigits(b, g, "G", 15)
			b = appPrefixed(b, g, "Goods ", 24+r.Intn(20))
			b = appLit(b, pick(r, categories))
			b = appLit(b, pick(r, brands))
			b = appLit(b, pick(r, suppliers))
			b = appInt(b, int64(r.Intn(2)))
			b = appDate(b, r)
			b = appDate(b, r)
			return append(b, ')')
		},
	},
	{
		DB: "mall_goods", Table: "goods_sku", Rows: 5_000_000,
		Columns: "id,goods_id,sku_code,spec,barcode,price,cost,weight,status,created_at",
		DDL: `CREATE TABLE goods_sku (
  id BIGINT NOT NULL,
  goods_id INT NOT NULL,
  sku_code CHAR(16) NOT NULL,
  spec VARCHAR(60) NOT NULL,
  barcode CHAR(14) NOT NULL,
  price DECIMAL(10,2) NOT NULL,
  cost DECIMAL(10,2) NOT NULL,
  weight INT NOT NULL,
  status TINYINT NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		Row: func(b []byte, g *rowGen, id int64) []byte {
			r := g.r
			b = append(b, '(')
			b = strconv.AppendInt(b, id, 10)
			b = appInt(b, int64(r.Intn(2_000_000)+1))
			b = appDigits(b, g, "SKU", 13)
			b = appLit(b, pick(r, colors)+"/"+pick(r, sizes))
			b = appDigits(b, g, "", 14)
			price := r.Int63n(1_000_000) + 500
			b = appMoney(b, price)
			b = appMoney(b, price*60/100)
			b = appInt(b, int64(100+r.Intn(4_900)))
			b = appInt(b, int64(r.Intn(2)))
			b = appDate(b, r)
			return append(b, ')')
		},
	},
	{
		DB: "mall_goods", Table: "goods_stock", Rows: 3_000_000,
		Columns: "id,sku_id,warehouse,batch_no,stock,locked,available,updated_at",
		DDL: `CREATE TABLE goods_stock (
  id BIGINT NOT NULL,
  sku_id INT NOT NULL,
  warehouse VARCHAR(24) NOT NULL,
  batch_no VARCHAR(24) NOT NULL,
  stock INT NOT NULL,
  locked INT NOT NULL,
  available INT NOT NULL,
  updated_at DATETIME NOT NULL,
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		Row: func(b []byte, g *rowGen, id int64) []byte {
			r := g.r
			b = append(b, '(')
			b = strconv.AppendInt(b, id, 10)
			b = appInt(b, int64(r.Intn(5_000_000)+1))
			b = appLit(b, pick(r, warehouses))
			b = appPrefixed(b, g, "B", 16)
			stock := r.Intn(10_000)
			locked := r.Intn(500)
			avail := stock - locked
			if avail < 0 {
				avail = 0
			}
			b = appInt(b, int64(stock))
			b = appInt(b, int64(locked))
			b = appInt(b, int64(avail))
			b = appDate(b, r)
			return append(b, ')')
		},
	},
	{
		DB: "mall_goods", Table: "goods_price_history", Rows: 5_000_000,
		Columns: "id,goods_id,sku_id,old_price,new_price,operator,reason,created_at",
		DDL: `CREATE TABLE goods_price_history (
  id BIGINT NOT NULL,
  goods_id INT NOT NULL,
  sku_id INT NOT NULL,
  old_price DECIMAL(10,2) NOT NULL,
  new_price DECIMAL(10,2) NOT NULL,
  operator VARCHAR(24) NOT NULL,
  reason VARCHAR(80) NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		Row: func(b []byte, g *rowGen, id int64) []byte {
			r := g.r
			b = append(b, '(')
			b = strconv.AppendInt(b, id, 10)
			b = appInt(b, int64(r.Intn(2_000_000)+1))
			b = appInt(b, int64(r.Intn(5_000_000)+1))
			oldPrice := r.Int63n(1_000_000) + 500
			b = appMoney(b, oldPrice)
			b = appMoney(b, oldPrice+r.Int63n(20_000)-10_000)
			b = appLit(b, pick(r, operators))
			b = appChars(b, g, 20+r.Intn(30))
			b = appDate(b, r)
			return append(b, ')')
		},
	},

	// ---------------- mall_log ----------------
	{
		DB: "mall_log", Table: "event_log", Rows: 10_000_000,
		Columns: "id,event_type,user_id,goods_id,ip,payload,created_at",
		DDL: `CREATE TABLE event_log (
  id BIGINT NOT NULL,
  event_type VARCHAR(24) NOT NULL,
  user_id INT NOT NULL,
  goods_id INT NOT NULL,
  ip VARCHAR(40) NOT NULL,
  payload VARCHAR(200) NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		Row: func(b []byte, g *rowGen, id int64) []byte {
			r := g.r
			b = append(b, '(')
			b = strconv.AppendInt(b, id, 10)
			b = appLit(b, pick(r, eventTypes))
			b = appInt(b, int64(r.Intn(3_000_000)+1))
			b = appInt(b, int64(r.Intn(2_000_000)+1))
			b = appIP(b, g)
			b = appPrefixed(b, g, "{\"page\":\"/p/\",\"ref\":\"", 70+r.Intn(60))
			b = appDate(b, r)
			return append(b, ')')
		},
	},
	{
		DB: "mall_log", Table: "api_access_log", Rows: 6_000_000,
		Columns: "id,method,path,status_code,latency_ms,ip,ua,request_id,created_at",
		DDL: `CREATE TABLE api_access_log (
  id BIGINT NOT NULL,
  method VARCHAR(8) NOT NULL,
  path VARCHAR(100) NOT NULL,
  status_code INT NOT NULL,
  latency_ms INT NOT NULL,
  ip VARCHAR(40) NOT NULL,
  ua VARCHAR(90) NOT NULL,
  request_id CHAR(32) NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		Row: func(b []byte, g *rowGen, id int64) []byte {
			r := g.r
			b = append(b, '(')
			b = strconv.AppendInt(b, id, 10)
			b = appLit(b, pick(r, methods))
			b = appLit(b, fmt.Sprintf("/api/v1/%s/%d", pick(r, resources), r.Intn(10_000_000)))
			b = appInt(b, int64(codes[r.Intn(len(codes))]))
			b = appInt(b, int64(r.Intn(2_000)+1))
			b = appIP(b, g)
			b = appLit(b, pick(r, uaList))
			b = appChars(b, g, 32)
			b = appDate(b, r)
			return append(b, ')')
		},
	},
	{
		DB: "mall_log", Table: "message_queue_log", Rows: 6_000_000,
		Columns: "id,topic,msg_id,payload,status,retry_count,created_at",
		DDL: `CREATE TABLE message_queue_log (
  id BIGINT NOT NULL,
  topic VARCHAR(40) NOT NULL,
  msg_id CHAR(32) NOT NULL,
  payload VARCHAR(180) NOT NULL,
  status VARCHAR(12) NOT NULL,
  retry_count INT NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		Row: func(b []byte, g *rowGen, id int64) []byte {
			r := g.r
			b = append(b, '(')
			b = strconv.AppendInt(b, id, 10)
			b = appLit(b, pick(r, topics))
			b = appChars(b, g, 32)
			b = appPrefixed(b, g, "{\"id\":", 90+r.Intn(50))
			b = appLit(b, pick(r, msgStatus))
			b = appInt(b, int64(r.Intn(6)))
			b = appDate(b, r)
			return append(b, ')')
		},
	},
	{
		DB: "mall_log", Table: "audit_log", Rows: 3_000_000,
		Columns: "id,operator,action,target,detail,ip,created_at",
		DDL: `CREATE TABLE audit_log (
  id BIGINT NOT NULL,
  operator VARCHAR(24) NOT NULL,
  action VARCHAR(32) NOT NULL,
  target VARCHAR(60) NOT NULL,
  detail VARCHAR(160) NOT NULL,
  ip VARCHAR(40) NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		Row: func(b []byte, g *rowGen, id int64) []byte {
			r := g.r
			b = append(b, '(')
			b = strconv.AppendInt(b, id, 10)
			b = appLit(b, pick(r, operators))
			b = appLit(b, pick(r, actions))
			b = appPrefixed(b, g, "order:", 12)
			b = appPrefixed(b, g, "detail-", 45+r.Intn(50))
			b = appIP(b, g)
			b = appDate(b, r)
			return append(b, ')')
		},
	},
}

func totalRows() int64 {
	var n int64
	for _, s := range specs {
		n += s.Rows
	}
	return n
}

func runTable(ctx context.Context, db *sql.DB, spec tableSpec, batchSize int, progress *atomic.Int64) (int64, error) {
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
			log.Printf("[warn] %s.%s %s: %v", spec.DB, spec.Table, q, err)
		}
	}
	if _, err := conn.ExecContext(ctx, "CREATE DATABASE IF NOT EXISTS "+spec.DB+" DEFAULT CHARSET utf8mb4"); err != nil {
		return 0, fmt.Errorf("create database %s: %w", spec.DB, err)
	}
	if _, err := conn.ExecContext(ctx, "DROP TABLE IF EXISTS "+spec.DB+"."+spec.Table); err != nil {
		return 0, fmt.Errorf("drop table %s.%s: %w", spec.DB, spec.Table, err)
	}
	ddl := "CREATE TABLE " + spec.DB + "." + spec.Table + spec.DDL[len("CREATE TABLE "+spec.Table):]
	if _, err := conn.ExecContext(ctx, ddl); err != nil {
		return 0, fmt.Errorf("create table %s.%s: %w", spec.DB, spec.Table, err)
	}

	prefix := "INSERT INTO " + spec.DB + "." + spec.Table + " (" + spec.Columns + ") VALUES "
	g := newRowGen(int64(len(spec.Table))*7919 + spec.Rows)
	buf := make([]byte, 0, batchSize*360+len(prefix)+256)
	start := time.Now()
	var written int64
	for id := int64(1); id <= spec.Rows; {
		if err := ctx.Err(); err != nil {
			return written, err
		}
		n := batchSize
		if rem := spec.Rows - id + 1; int64(n) > rem {
			n = int(rem)
		}
		buf = buf[:0]
		buf = append(buf, prefix...)
		for i := 0; i < n; i++ {
			if i > 0 {
				buf = append(buf, ',')
			}
			buf = spec.Row(buf, g, id)
			id++
		}
		if _, err := conn.ExecContext(ctx, string(buf)); err != nil {
			return written, fmt.Errorf("insert %s.%s near id=%d: %w", spec.DB, spec.Table, id, err)
		}
		written += int64(n)
		progress.Add(int64(n))
	}
	log.Printf("[done] %s.%s rows=%d elapsed=%s (%.0f rows/s)", spec.DB, spec.Table, written, time.Since(start).Round(time.Second), float64(written)/max(1, time.Since(start).Seconds()))
	return written, nil
}

func main() {
	dsn := flag.String("dsn", defaultDSN, "源库 DSN")
	batch := flag.Int("batch", 1000, "每批 INSERT 行数")
	scale := flag.Float64("scale", 0.1, "数据规模倍率：0.1=1000万行（本地默认），1=1亿行（服务器）")
	genWorkers := flag.Int("gen-workers", 4, "并发写入的表数量上限")
	flag.Parse()
	if *scale <= 0 {
		log.Fatalf("-scale 必须大于 0")
	}
	if *genWorkers < 1 {
		*genWorkers = 1
	}
	for i := range specs {
		n := int64(math.Round(float64(specs[i].Rows) * *scale))
		if n < 1 {
			n = 1
		}
		specs[i].Rows = n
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

	total := totalRows()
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
				log.Printf("[progress] %d / %d (%.1f%%) %.0f rows/s elapsed=%s", cur, total, float64(cur)*100/float64(total), rate, time.Since(start).Round(time.Second))
			}
		}
	}()

	var wg sync.WaitGroup
	errCh := make(chan error, len(specs))
	sem := make(chan struct{}, *genWorkers)
	for _, spec := range specs {
		spec := spec
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			if _, err := runTable(ctx, db, spec, *batch, &progress); err != nil {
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
