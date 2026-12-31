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
