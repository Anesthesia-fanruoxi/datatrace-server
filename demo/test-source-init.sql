-- 本地回环测试库：造数账号 + 给同步账号授予新测试库的只读权限
CREATE USER IF NOT EXISTS 'dt_seed'@'%' IDENTIFIED BY 'DtSeed_local_245';
GRANT ALL PRIVILEGES ON *.* TO 'dt_seed'@'%';

-- dt_demo 在 source.sql 中已拥有 shop.* 的 DML 权限与全局复制权限；
-- 这里补充 1 亿行测试库（mall_order / mall_user / mall_goods / mall_log）的读取权限。
GRANT SELECT, SHOW VIEW ON `mall_order`.* TO 'dt_demo'@'%';
GRANT SELECT, SHOW VIEW ON `mall_user`.* TO 'dt_demo'@'%';
GRANT SELECT, SHOW VIEW ON `mall_goods`.* TO 'dt_demo'@'%';
GRANT SELECT, SHOW VIEW ON `mall_log`.* TO 'dt_demo'@'%';

FLUSH PRIVILEGES;
