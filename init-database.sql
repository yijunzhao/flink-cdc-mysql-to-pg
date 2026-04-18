-- ============================================
-- MySQL 5.7 源数据库初始化脚本
-- ============================================

-- 创建源数据库
CREATE DATABASE IF NOT EXISTS source_db CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE source_db;

-- 创建用户表
CREATE TABLE IF NOT EXISTS users (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    username VARCHAR(100) NOT NULL,
    email VARCHAR(200) NOT NULL,
    phone VARCHAR(20),
    status VARCHAR(20) DEFAULT 'active',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_status (status),
    INDEX idx_created_at (created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 创建订单表
CREATE TABLE IF NOT EXISTS orders (
    order_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    user_id BIGINT NOT NULL,
    product_name VARCHAR(200) NOT NULL,
    amount DECIMAL(10, 2) NOT NULL,
    order_status VARCHAR(50) DEFAULT 'pending',
    order_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_user_id (user_id),
    INDEX idx_order_date (order_date),
    INDEX idx_order_status (order_status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 创建产品表
CREATE TABLE IF NOT EXISTS products (
    product_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    product_name VARCHAR(200) NOT NULL,
    category VARCHAR(100),
    price DECIMAL(10, 2) NOT NULL,
    stock INT DEFAULT 0,
    description TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_category (category),
    INDEX idx_price (price)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 插入测试数据
INSERT INTO users (username, email, phone, status) VALUES
('zhangsan', 'zhangsan@example.com', '13800138001', 'active'),
('lisi', 'lisi@example.com', '13800138002', 'active'),
('wangwu', 'wangwu@example.com', '13800138003', 'inactive'),
('zhaoliu', 'zhaoliu@example.com', '13800138004', 'active'),
('qianqi', 'qianqi@example.com', '13800138005', 'active');

INSERT INTO orders (user_id, product_name, amount, order_status, order_date) VALUES
(1, 'iPhone 15 Pro', 8999.00, 'completed', DATE_SUB(NOW(), INTERVAL 1 DAY)),
(1, 'MacBook Pro', 18999.00, 'completed', DATE_SUB(NOW(), INTERVAL 2 DAY)),
(2, 'AirPods Pro', 1999.00, 'completed', DATE_SUB(NOW(), INTERVAL 5 DAY)),
(3, 'iPad Air', 4799.00, 'pending', DATE_SUB(NOW(), INTERVAL 10 DAY)),
(4, 'Apple Watch', 2999.00, 'completed', DATE_SUB(NOW(), INTERVAL 15 DAY)),
(5, 'Magic Mouse', 699.00, 'cancelled', DATE_SUB(NOW(), INTERVAL 30 DAY)),
(1, 'USB-C Cable', 149.00, 'completed', DATE_SUB(NOW(), INTERVAL 35 DAY));

INSERT INTO products (product_name, category, price, stock, description) VALUES
('iPhone 15 Pro', '手机', 8999.00, 100, '最新款iPhone'),
('iPhone 15', '手机', 6999.00, 150, '标准版iPhone'),
('MacBook Pro 14', '笔记本', 18999.00, 50, '专业级笔记本'),
('MacBook Air', '笔记本', 9999.00, 80, '轻薄笔记本'),
('AirPods Pro', '耳机', 1999.00, 200, '降噪耳机'),
('iPad Air', '平板', 4799.00, 120, '轻薄平板'),
('Apple Watch Series 9', '手表', 2999.00, 90, '智能手表'),
('Magic Mouse', '配件', 699.00, 300, '无线鼠标');

-- 开启MySQL Binlog (需要MySQL配置文件my.cnf中配置)
-- 在my.cnf中添加以下配置:
-- [mysqld]
-- server-id=1
-- log-bin=mysql-bin
-- binlog-format=ROW
-- binlog-row-image=FULL
-- expire-logs-days=7

-- 创建Flink CDC专用用户
CREATE USER IF NOT EXISTS 'flink_user'@'%' IDENTIFIED BY 'flink_password';
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'flink_user'@'%';
FLUSH PRIVILEGES;

-- ============================================
-- PostgreSQL 15 目标数据库初始化脚本
-- ============================================

-- 连接到PostgreSQL执行以下命令
-- createdb target_db

-- \c target_db

-- 创建目标表结构
CREATE TABLE IF NOT EXISTS users (
    id BIGINT PRIMARY KEY,
    username VARCHAR(100) NOT NULL,
    email VARCHAR(200) NOT NULL,
    phone VARCHAR(20),
    status VARCHAR(20) DEFAULT 'active',
    created_at TIMESTAMP,
    updated_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS orders (
    order_id BIGINT PRIMARY KEY,
    user_id BIGINT NOT NULL,
    product_name VARCHAR(200) NOT NULL,
    amount DECIMAL(10, 2) NOT NULL,
    order_status VARCHAR(50) DEFAULT 'pending',
    order_date TIMESTAMP
);

CREATE TABLE IF NOT EXISTS products (
    product_id BIGINT PRIMARY KEY,
    product_name VARCHAR(200) NOT NULL,
    category VARCHAR(100),
    price DECIMAL(10, 2) NOT NULL,
    stock INT DEFAULT 0,
    description TEXT,
    created_at TIMESTAMP
);

-- 字段过滤示例表
CREATE TABLE IF NOT EXISTS users_filtered (
    id BIGINT PRIMARY KEY,
    username VARCHAR(100) NOT NULL,
    email VARCHAR(200) NOT NULL,
    status VARCHAR(20) DEFAULT 'active',
    created_at TIMESTAMP
);

-- 数据脱敏示例表
CREATE TABLE IF NOT EXISTS orders_masked (
    order_id BIGINT PRIMARY KEY,
    user_id BIGINT NOT NULL,
    product_name VARCHAR(200) NOT NULL,
    amount DECIMAL(10, 2) NOT NULL,
    order_status VARCHAR(50) DEFAULT 'pending',
    order_date TIMESTAMP,
    amount_range VARCHAR(20)
);

-- 条件过滤示例表
CREATE TABLE IF NOT EXISTS users_active (
    id BIGINT PRIMARY KEY,
    username VARCHAR(100) NOT NULL,
    email VARCHAR(200) NOT NULL,
    status VARCHAR(20) DEFAULT 'active',
    created_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS orders_recent (
    order_id BIGINT PRIMARY KEY,
    user_id BIGINT NOT NULL,
    product_name VARCHAR(200) NOT NULL,
    amount DECIMAL(10, 2) NOT NULL,
    order_status VARCHAR(50) DEFAULT 'pending',
    order_date TIMESTAMP
);

-- 多表关联示例表
CREATE TABLE IF NOT EXISTS order_details (
    order_id BIGINT PRIMARY KEY,
    user_id BIGINT NOT NULL,
    username VARCHAR(100),
    email VARCHAR(200),
    product_name VARCHAR(200) NOT NULL,
    amount DECIMAL(10, 2) NOT NULL,
    order_status VARCHAR(50) DEFAULT 'pending',
    order_date TIMESTAMP
);

-- 统计聚合示例表
CREATE TABLE IF NOT EXISTS user_order_stats (
    user_id BIGINT,
    stat_date VARCHAR(10),
    order_count BIGINT,
    total_amount DECIMAL(18, 2),
    PRIMARY KEY (user_id, stat_date)
);

-- 创建目标数据库用户
CREATE USER flink_user WITH PASSWORD 'flink_password';
GRANT ALL PRIVILEGES ON DATABASE target_db TO flink_user;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO flink_user;
