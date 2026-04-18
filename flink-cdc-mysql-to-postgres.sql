-- ============================================
-- Flink SQL CDC 实时同步范例
-- 源数据库: MySQL 5.7
-- 目标数据库: PostgreSQL 15
-- Flink版本: 1.20.3
-- ============================================

-- ============================================
-- 第一部分: 创建MySQL CDC源表
-- ============================================

-- 1.1 用户表 (users) - 全字段同步示例
CREATE TABLE mysql_users (
    id BIGINT,
    username STRING,
    email STRING,
    phone STRING,
    status STRING,
    created_at TIMESTAMP(3),
    updated_at TIMESTAMP(3),
    -- CDC元数据列 (可选)
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'mysql-cdc',
    'hostname' = 'mysql-host',
    'port' = '3306',
    'username' = 'flink_user',
    'password' = 'flink_password',
    'database-name' = 'source_db',
    'table-name' = 'users',
    -- MySQL CDC配置
    'server-id' = '5400-5404',
    'scan.startup.mode' = 'initial',  -- 可选: initial, latest-offset, specific-offset, timestamp
    'server-time-zone' = 'Asia/Shanghai',
    -- Debezium配置
    'debezium.snapshot.mode' = 'initial',
    'debezium.min.row.count.to.stream.results' = '0'
);

-- 1.2 订单表 (orders) - 全字段同步示例
CREATE TABLE mysql_orders (
    order_id BIGINT,
    user_id BIGINT,
    product_name STRING,
    amount DECIMAL(10, 2),
    order_status STRING,
    order_date TIMESTAMP(3),
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
    'connector' = 'mysql-cdc',
    'hostname' = 'mysql-host',
    'port' = '3306',
    'username' = 'flink_user',
    'password' = 'flink_password',
    'database-name' = 'source_db',
    'table-name' = 'orders',
    'server-id' = '5405-5409',
    'scan.startup.mode' = 'initial',
    'server-time-zone' = 'Asia/Shanghai'
);

-- 1.3 产品表 (products) - 全字段同步示例
CREATE TABLE mysql_products (
    product_id BIGINT,
    product_name STRING,
    category STRING,
    price DECIMAL(10, 2),
    stock INT,
    description STRING,
    created_at TIMESTAMP(3),
    PRIMARY KEY (product_id) NOT ENFORCED
) WITH (
    'connector' = 'mysql-cdc',
    'hostname' = 'mysql-host',
    'port' = '3306',
    'username' = 'flink_user',
    'password' = 'flink_password',
    'database-name' = 'source_db',
    'table-name' = 'products',
    'server-id' = '5410-5414',
    'scan.startup.mode' = 'initial',
    'server-time-zone' = 'Asia/Shanghai'
);

-- ============================================
-- 第二部分: 创建PostgreSQL目标表
-- ============================================

-- 2.1 用户表目标端
CREATE TABLE pg_users (
    id BIGINT,
    username STRING,
    email STRING,
    phone STRING,
    status STRING,
    created_at TIMESTAMP(3),
    updated_at TIMESTAMP(3),
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres-host:5432/target_db',
    'table-name' = 'users',
    'username' = 'postgres_user',
    'password' = 'postgres_password',
    -- 写入配置
    'sink.buffer-flush.max-rows' = '1000',
    'sink.buffer-flush.interval' = '1s',
    'sink.max-retries' = '3',
    -- 支持UPSERT (INSERT + UPDATE)
    'sink.parallelism' = '1'
);

-- 2.2 订单表目标端
CREATE TABLE pg_orders (
    order_id BIGINT,
    user_id BIGINT,
    product_name STRING,
    amount DECIMAL(10, 2),
    order_status STRING,
    order_date TIMESTAMP(3),
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres-host:5432/target_db',
    'table-name' = 'orders',
    'username' = 'postgres_user',
    'password' = 'postgres_password',
    'sink.buffer-flush.max-rows' = '1000',
    'sink.buffer-flush.interval' = '1s',
    'sink.max-retries' = '3'
);

-- 2.3 产品表目标端
CREATE TABLE pg_products (
    product_id BIGINT,
    product_name STRING,
    category STRING,
    price DECIMAL(10, 2),
    stock INT,
    description STRING,
    created_at TIMESTAMP(3),
    PRIMARY KEY (product_id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres-host:5432/target_db',
    'table-name' = 'products',
    'username' = 'postgres_user',
    'password' = 'postgres_password',
    'sink.buffer-flush.max-rows' = '1000',
    'sink.buffer-flush.interval' = '1s',
    'sink.max-retries' = '3'
);

-- ============================================
-- 第三部分: 字段过滤示例 - 部分字段同步
-- ============================================

-- 3.1 用户表 - 只同步部分字段 (排除phone字段)
CREATE TABLE mysql_users_filtered (
    id BIGINT,
    username STRING,
    email STRING,
    status STRING,
    created_at TIMESTAMP(3),
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'mysql-cdc',
    'hostname' = 'mysql-host',
    'port' = '3306',
    'username' = 'flink_user',
    'password' = 'flink_password',
    'database-name' = 'source_db',
    'table-name' = 'users',
    'server-id' = '5415-5419',
    'scan.startup.mode' = 'initial',
    'server-time-zone' = 'Asia/Shanghai'
);

CREATE TABLE pg_users_filtered (
    id BIGINT,
    username STRING,
    email STRING,
    status STRING,
    created_at TIMESTAMP(3),
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres-host:5432/target_db',
    'table-name' = 'users_filtered',
    'username' = 'postgres_user',
    'password' = 'postgres_password',
    'sink.buffer-flush.max-rows' = '1000',
    'sink.buffer-flush.interval' = '1s',
    'sink.max-retries' = '3'
);

-- 3.2 订单表 - 敏感信息脱敏示例
CREATE TABLE pg_orders_masked (
    order_id BIGINT,
    user_id BIGINT,
    product_name STRING,
    amount DECIMAL(10, 2),
    order_status STRING,
    order_date TIMESTAMP(3),
    -- 新增脱敏字段
    amount_range STRING,  -- 金额范围代替精确金额
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres-host:5432/target_db',
    'table-name' = 'orders_masked',
    'username' = 'postgres_user',
    'password' = 'postgres_password',
    'sink.buffer-flush.max-rows' = '1000',
    'sink.buffer-flush.interval' = '1s',
    'sink.max-retries' = '3'
);

-- ============================================
-- 第四部分: 实时同步任务 (INSERT/UPDATE/DELETE)
-- ============================================

-- 4.1 用户表全量实时同步
INSERT INTO pg_users
SELECT * FROM mysql_users;

-- 4.2 订单表全量实时同步
INSERT INTO pg_orders
SELECT * FROM mysql_orders;

-- 4.3 产品表全量实时同步
INSERT INTO pg_products
SELECT * FROM mysql_products;

-- 4.4 用户表部分字段同步 (过滤phone字段)
INSERT INTO pg_users_filtered
SELECT 
    id,
    username,
    email,
    status,
    created_at
FROM mysql_users_filtered;

-- 4.5 订单表数据脱敏同步
INSERT INTO pg_orders_masked
SELECT 
    order_id,
    user_id,
    product_name,
    amount,
    order_status,
    order_date,
    CASE 
        WHEN amount < 100 THEN '0-100'
        WHEN amount < 500 THEN '100-500'
        WHEN amount < 1000 THEN '500-1000'
        ELSE '1000+'
    END AS amount_range
FROM mysql_orders;

-- ============================================
-- 第五部分: 条件过滤同步 (只同步部分数据)
-- ============================================

-- 5.1 只同步状态为active的用户
CREATE TABLE pg_users_active (
    id BIGINT,
    username STRING,
    email STRING,
    status STRING,
    created_at TIMESTAMP(3),
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres-host:5432/target_db',
    'table-name' = 'users_active',
    'username' = 'postgres_user',
    'password' = 'postgres_password',
    'sink.buffer-flush.max-rows' = '1000',
    'sink.buffer-flush.interval' = '1s',
    'sink.max-retries' = '3'
);

INSERT INTO pg_users_active
SELECT 
    id,
    username,
    email,
    status,
    created_at
FROM mysql_users
WHERE status = 'active';

-- 5.2 只同步最近30天的订单
CREATE TABLE pg_orders_recent (
    order_id BIGINT,
    user_id BIGINT,
    product_name STRING,
    amount DECIMAL(10, 2),
    order_status STRING,
    order_date TIMESTAMP(3),
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres-host:5432/target_db',
    'table-name' = 'orders_recent',
    'username' = 'postgres_user',
    'password' = 'postgres_password',
    'sink.buffer-flush.max-rows' = '1000',
    'sink.buffer-flush.interval' = '1s',
    'sink.max-retries' = '3'
);

INSERT INTO pg_orders_recent
SELECT 
    order_id,
    user_id,
    product_name,
    amount,
    order_status,
    order_date
FROM mysql_orders
WHERE order_date >= NOW() - INTERVAL '30' DAY;

-- ============================================
-- 第六部分: 多表关联同步 (JOIN场景)
-- ============================================

-- 6.1 订单详情视图 (订单+用户信息)
CREATE TABLE pg_order_details (
    order_id BIGINT,
    user_id BIGINT,
    username STRING,
    email STRING,
    product_name STRING,
    amount DECIMAL(10, 2),
    order_status STRING,
    order_date TIMESTAMP(3),
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres-host:5432/target_db',
    'table-name' = 'order_details',
    'username' = 'postgres_user',
    'password' = 'postgres_password',
    'sink.buffer-flush.max-rows' = '1000',
    'sink.buffer-flush.interval' = '1s',
    'sink.max-retries' = '3'
);

INSERT INTO pg_order_details
SELECT 
    o.order_id,
    o.user_id,
    u.username,
    u.email,
    o.product_name,
    o.amount,
    o.order_status,
    o.order_date
FROM mysql_orders o
LEFT JOIN mysql_users u ON o.user_id = u.id;

-- ============================================
-- 第七部分: 聚合同步 (实时统计)
-- ============================================

-- 7.1 用户订单统计 (使用窗口聚合)
CREATE TABLE pg_user_order_stats (
    user_id BIGINT,
    order_count BIGINT,
    total_amount DECIMAL(18, 2),
    stat_date STRING,
    PRIMARY KEY (user_id, stat_date) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres-host:5432/target_db',
    'table-name' = 'user_order_stats',
    'username' = 'postgres_user',
    'password' = 'postgres_password',
    'sink.buffer-flush.max-rows' = '1000',
    'sink.buffer-flush.interval' = '1s',
    'sink.max-retries' = '3'
);

INSERT INTO pg_user_order_stats
SELECT 
    user_id,
    COUNT(*) AS order_count,
    SUM(amount) AS total_amount,
    DATE_FORMAT(order_date, 'yyyy-MM-dd') AS stat_date
FROM mysql_orders
GROUP BY 
    user_id,
    DATE_FORMAT(order_date, 'yyyy-MM-dd');
