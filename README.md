# Flink CDC MySQL 到 PostgreSQL 实时同步范例

本项目演示了如何使用 Flink SQL CDC 实现从 MySQL 5.7 到 PostgreSQL 15 的实时数据同步，支持部分表同步和字段过滤功能。

## 项目结构

```
FlinkDemo/
├── flink-cdc-mysql-to-postgres.sql  # 主Flink SQL文件
├── init-database.sql                # 数据库初始化脚本
├── submit-job.sh                    # Flink作业提交脚本
├── sql-client-defaults.yaml         # SQL Client配置
├── docker-compose.yml               # Docker本地开发环境
└── DEPLOY.md                        # 详细部署文档
```

## 功能特性

- ✅ **全量+增量同步**: 支持初始全量加载和实时增量同步
- ✅ **多表同步**: 支持同时同步多个表
- ✅ **字段过滤**: 支持只同步部分字段
- ✅ **数据脱敏**: 支持同步过程中对敏感数据处理
- ✅ **条件过滤**: 支持只同步满足条件的数据
- ✅ **多表关联**: 支持JOIN操作后同步
- ✅ **实时聚合**: 支持流式聚合统计

## 快速开始

### 方式一: Docker本地环境 (推荐)

1. **启动环境**
```bash
docker-compose up -d
```

2. **下载依赖JAR包**
```bash
mkdir -p lib
cd lib
wget https://repo1.maven.org/maven2/com/ververica/flink-sql-connector-mysql-cdc/3.0.1/flink-sql-connector-mysql-cdc-3.0.1.jar
wget https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.1/postgresql-42.7.1.jar
wget https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/3.1.2-1.18/flink-connector-jdbc-3.1.2-1.18.jar
cd ..
```

3. **初始化数据库**
```bash
# MySQL
docker exec -i mysql-source mysql -uflink_user -pflink_password source_db < init-database.sql

# PostgreSQL
docker exec -i postgres-target psql -U postgres -d target_db < init-database.sql
```

4. **进入Flink SQL Client**
```bash
docker exec -it jobmanager ./bin/sql-client.sh
```

5. **执行SQL**
```sql
-- 在SQL Client中
SOURCE /opt/flink/sql/flink-cdc-mysql-to-postgres.sql;
```

### 方式二: 现有Flink集群部署

参考 [DEPLOY.md](DEPLOY.md) 获取详细的部署指南。

## 核心SQL说明

### 1. MySQL CDC源表定义

```sql
CREATE TABLE mysql_users (
    id BIGINT,
    username STRING,
    email STRING,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'mysql-cdc',
    'hostname' = 'mysql-host',
    'port' = '3306',
    'username' = 'flink_user',
    'password' = 'flink_password',
    'database-name' = 'source_db',
    'table-name' = 'users',
    'server-id' = '5400-5404'
);
```

### 2. PostgreSQL目标表定义

```sql
CREATE TABLE pg_users (
    id BIGINT,
    username STRING,
    email STRING,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres-host:5432/target_db',
    'table-name' = 'users',
    'username' = 'postgres_user',
    'password' = 'postgres_password'
);
```

### 3. 实时同步语句

```sql
-- 全字段同步
INSERT INTO pg_users SELECT * FROM mysql_users;

-- 字段过滤同步
INSERT INTO pg_users_filtered
SELECT id, username, email, status, created_at 
FROM mysql_users;

-- 条件过滤同步
INSERT INTO pg_users_active
SELECT * FROM mysql_users WHERE status = 'active';
```

## 配置说明

### MySQL CDC 关键参数

| 参数 | 说明 | 示例 |
|------|------|------|
| `scan.startup.mode` | 启动模式 | `initial`(全量+增量), `latest-offset`(仅增量) |
| `server-id` | 唯一服务器ID | `5400-5404` |
| `server-time-zone` | 服务器时区 | `Asia/Shanghai` |

### JDBC Sink 关键参数

| 参数 | 说明 | 默认值 |
|------|------|--------|
| `sink.buffer-flush.max-rows` | 批量写入条数 | 100 |
| `sink.buffer-flush.interval` | 批量写入间隔 | 1s |
| `sink.max-retries` | 失败重试次数 | 3 |

## 验证同步

1. **在MySQL中插入数据**
```sql
INSERT INTO users (username, email) VALUES ('test', 'test@example.com');
```

2. **在PostgreSQL中查询**
```sql
SELECT * FROM users WHERE username = 'test';
```

3. **更新数据**
```sql
UPDATE users SET email = 'new@example.com' WHERE username = 'test';
```

4. **删除数据**
```sql
DELETE FROM users WHERE username = 'test';
```

## 监控

访问 Flink Web UI: http://localhost:8081

查看指标:
- 数据吞吐量 (Records Received/Sent)
- Checkpoint状态
- 延迟情况

## 常见问题

### Q: 如何只同步增量数据?
A: 设置 `scan.startup.mode` = `'latest-offset'`

### Q: 如何同步多个数据库?
A: 创建多个CDC表，使用不同的 `database-name` 参数

### Q: 如何处理大表?
A: 调整 `scan.split.size` 参数控制分片大小

### Q: 同步延迟高怎么办?
A: 
1. 增加并行度
2. 调整批量写入参数
3. 优化网络连接

## 技术栈

- Apache Flink 1.20.3
- Flink CDC Connector 3.0.1
- MySQL 5.7
- PostgreSQL 15
- Docker & Docker Compose

## 参考文档

- [Flink CDC官方文档](https://ververica.github.io/flink-cdc-connectors/)
- [Flink SQL官方文档](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/table/sql/)

## License

MIT License
