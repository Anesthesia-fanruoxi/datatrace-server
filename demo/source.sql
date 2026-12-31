USE shop;
CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(80), city VARCHAR(32));
CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT, amount DECIMAL(12,2), status VARCHAR(16), created_at DATETIME);
CREATE TABLE products (id INT PRIMARY KEY, sku VARCHAR(20), stock INT);
SET SESSION cte_max_recursion_depth = 11000;
INSERT INTO customers
WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<1000)
SELECT n, CONCAT('Customer ', n), ELT(1+n%4,'Shanghai','Beijing','Hangzhou','Shenzhen') FROM seq;
INSERT INTO orders
WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<10000)
SELECT n, 1+n%1000, n*0.75, ELT(1+n%3,'paid','pending','shipped'), NOW() - INTERVAL n MINUTE FROM seq;
INSERT INTO products SELECT id, CONCAT('SKU-', id), 100+id FROM customers WHERE id<=200;
REVOKE ALL PRIVILEGES ON shop.* FROM 'dt_demo'@'%';
GRANT SELECT, SHOW VIEW, INSERT, UPDATE, DELETE ON shop.* TO 'dt_demo'@'%';
GRANT REPLICATION CLIENT, REPLICATION SLAVE ON *.* TO 'dt_demo'@'%';

-- 追加业务表：供应商、类目、订单明细、支付、客户档案

CREATE TABLE suppliers (
  id INT PRIMARY KEY,
  name VARCHAR(100) NOT NULL,
  contact_name VARCHAR(60),
  phone VARCHAR(32),
  country VARCHAR(32) NOT NULL DEFAULT 'CN',
  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE categories (
  id INT PRIMARY KEY,
  parent_id INT NULL,
  name VARCHAR(80) NOT NULL,
  sort_no INT NOT NULL DEFAULT 0,
  KEY idx_categories_parent (parent_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE order_items (
  order_id INT NOT NULL,
  line_no INT NOT NULL,
  product_id INT NOT NULL,
  quantity INT NOT NULL,
  unit_price DECIMAL(12,2) NOT NULL,
  discount DECIMAL(12,2) NOT NULL DEFAULT 0.00,
  PRIMARY KEY (order_id, line_no),
  KEY idx_order_items_product (product_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE payments (
  id BIGINT PRIMARY KEY,
  order_id INT NOT NULL,
  method ENUM('alipay','wechat','card','cash') NOT NULL,
  amount DECIMAL(12,2) NOT NULL,
  paid_at DATETIME,
  extra JSON,
  UNIQUE KEY uk_payments_order (order_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE customer_profiles (
  customer_id INT PRIMARY KEY,
  email VARCHAR(120),
  phone VARCHAR(32),
  birth_date DATE,
  vip_level TINYINT NOT NULL DEFAULT 0,
  tags JSON,
  updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

INSERT INTO suppliers
WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<30)
SELECT n,
       CONCAT('Supplier ', LPAD(n, 2, '0')),
       CONCAT('Contact ', n),
       CONCAT('1380000', LPAD(n, 4, '0')),
       ELT(1+n%3, 'CN', 'CN', 'HK'),
       NOW() - INTERVAL n DAY
FROM seq;

INSERT INTO categories VALUES
  (1, NULL, 'Electronics', 1),
  (2, NULL, 'Home & Living', 2),
  (3, NULL, 'Fashion', 3),
  (4, NULL, 'Sports', 4);

INSERT INTO categories
WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<16)
SELECT 100 + n,
       1 + (n % 4),
       CONCAT('Category ', LPAD(n, 2, '0')),
       n
FROM seq;

INSERT INTO order_items
WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<4000),
line_nos(line_no) AS (SELECT 1 UNION ALL SELECT 2)
SELECT o.id,
       l.line_no,
       1 + ((o.id + l.line_no) % 200),
       1 + ((o.id * l.line_no) % 4),
       ROUND(o.amount / 2, 2),
       ROUND(IF(o.id % 5 = 0, o.amount * 0.05, 0), 2)
FROM seq
JOIN orders o ON o.id = seq.n
JOIN line_nos l
ORDER BY o.id, l.line_no;

INSERT INTO payments
WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<5000)
SELECT o.id,
       o.id,
       ELT(1 + o.id % 4, 'alipay', 'wechat', 'card', 'cash'),
       o.amount,
       CASE WHEN o.status = 'pending' AND o.id % 7 = 0 THEN NULL ELSE o.created_at + INTERVAL 5 MINUTE END,
       JSON_OBJECT('channel', ELT(1 + o.id % 4, 'app', 'web', 'mini', 'pos'), 'risk', o.id % 10)
FROM seq
JOIN orders o ON o.id = seq.n;

INSERT INTO customer_profiles (customer_id, email, phone, birth_date, vip_level, tags)
WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<1000)
SELECT c.id,
       CASE WHEN c.id % 11 = 0 THEN NULL ELSE CONCAT('user', c.id, '@example.com') END,
       CASE WHEN c.id % 13 = 0 THEN NULL ELSE CONCAT('139', LPAD(c.id, 8, '0')) END,
       DATE_SUB('2000-01-01', INTERVAL (c.id % 3650) DAY),
       c.id % 5,
       JSON_ARRAY(ELT(1 + c.id % 4, 'new', 'active', 'vip', 'churn'), ELT(1 + c.id % 3, 'web', 'app', 'store'))
FROM seq
JOIN customers c ON c.id = seq.n;
