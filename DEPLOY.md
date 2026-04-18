# Flink CDC MySQL 到 PostgreSQL 实时同步部署指南

## 环境要求

- Flink 1.20.3 集群
- MySQL 5.7 (开启Binlog)
- PostgreSQL 15
- JDK 11 或更高版本

## 1. 依赖包准备

### 1.1 下载必要JAR包

将以下JAR包放入 Flink 的 `lib` 目录:

| JAR包 | 下载地址 | 说明 |
|-------|----------|------|
| flink-sql-connector-mysql-cdc-3.0.1.jar | [Maven Central](https://repo1.maven.org/maven2/com/ververica/flink-sql-connector-mysql-cdc/3.0.1/flink-sql-connector-mysql-cdc-3.0.1.jar) | MySQL CDC Connector |
| postgresql-42.7.1.jar | [Maven Central](https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.1/postgresql-42.7.1.jar) | PostgreSQL JDBC驱动 |
| flink-connector-jdbc-3.1.2-1.18.jar | [Maven Central](https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/3.1.2-1.18/flink-connector-jdbc-3.1.2-1.18.jar) | Flink JDBC Connector |

```bash
# 下载命令示例
cd $FLINK_HOME/lib
wget https://repo1.maven.org/maven2/com/ververica/flink-sql-connector-mysql-cdc/3.0.1/flink-sql-connector-mysql-cdc-3.0.1.jar
wget https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.1/postgresql-42.7.1.jar
wget https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/3.1.2-1.18/flink-connector-jdbc-3.1.2-1.18.jar
```

## 2. MySQL 5.7 配置

### 2.1 修改 my.cnf 配置

```ini
[mysqld]
# 服务器唯一ID
server-id=1

# 开启Binlog
log-bin=mysql-bin

# Binlog格式 (ROW格式是CDC必需)
binlog-format=ROW

# 记录完整行数据
binlog-row-image=FULL

# Binlog过期时间(天)
expire-logs-days=7

# 其他推荐配置
max_binlog_size=1G
```

### 2.2 重启MySQL

```bash
sudo systemctl restart mysqld
```

### 2.3 验证Binlog开启

```sql
SHOW VARIABLES LIKE 'log_bin';
SHOW VARIABLES LIKE 'binlog_format';
```

### 2.4 创建CDC用户

```sql
CREATE USER 'flink_user'@'%' IDENTIFIED BY 'flink_password';
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'flink_user'@'%';
FLUSH PRIVILEGES;
```

## 3. PostgreSQL 15 配置

### 3.1 创建数据库和用户

```sql
-- 创建数据库
CREATE DATABASE target_db;

-- 创建用户
CREATE USER flink_user WITH PASSWORD 'flink_password';

-- 授权
GRANT ALL PRIVILEGES ON DATABASE target_db TO flink_user;
```

### 3.2 初始化目标表

执行 `init-database.sql` 中的 PostgreSQL 部分创建目标表。

## 4. Flink 集群配置

### 4.1 flink-conf.yaml 关键配置

```yaml
# JobManager配置
jobmanager.memory.process.size: 2048m

# TaskManager配置
taskmanager.memory.process.size: 4096m
taskmanager.numberOfTaskSlots: 4

# 状态后端 (推荐使用RocksDB)
state.backend: rocksdb
state.checkpoints.dir: hdfs://namenode:8020/flink/checkpoints
state.savepoints.dir: hdfs://namenode:8020/flink/savepoints

# Checkpoint配置
execution.checkpointing.interval: 60s
execution.checkpointing.mode: EXACTLY_ONCE
execution.checkpointing.timeout: 10m
execution.checkpointing.min-pause: 30s
execution.checkpointing.max-concurrent-checkpoints: 1

# 重启策略
restart-strategy: fixed-delay
restart-strategy.fixed-delay.attempts: 3
restart-strategy.fixed-delay.delay: 10s
```

### 4.2 启动Flink集群

```bash
# 启动集群
$FLINK_HOME/bin/start-cluster.sh

# 验证集群状态
$FLINK_HOME/bin/flink list
```

## 5. 部署方式

### 方式一: SQL Client 交互模式 (推荐测试使用)

```bash
# 1. 复制配置文件
cp sql-client-defaults.yaml $FLINK_HOME/conf/

# 2. 启动SQL Client
$FLINK_HOME/bin/sql-client.sh \
    --jar $FLINK_HOME/lib/flink-sql-connector-mysql-cdc-3.0.1.jar \
    --jar $FLINK_HOME/lib/postgresql-42.7.1.jar \
    --jar $FLINK_HOME/lib/flink-connector-jdbc-3.1.2-1.18.jar

# 3. 在SQL Client中执行SQL
Flink SQL> SOURCE flink-cdc-mysql-to-postgres.sql;
```

### 方式二: 使用脚本提交 (推荐生产使用)

```bash
# 1. 修改submit-job.sh中的配置
vim submit-job.sh

# 2. 提交作业
./submit-job.sh submit

# 3. 查看作业状态
./submit-job.sh status

# 4. 停止作业
./submit-job.sh stop
```

### 方式三: 使用 Flink SQL Gateway

```bash
# 1. 启动SQL Gateway
$FLINK_HOME/bin/sql-gateway.sh start

# 2. 使用Beeline或JDBC客户端连接
beeline -u jdbc:flink://localhost:8083 -n username -p password
```

## 6. 监控与运维

### 6.1 Flink Web UI

访问 `http://jobmanager-host:8081` 查看:
- 作业运行状态
- Checkpoint状态
- 数据延迟情况
- 吞吐量指标

### 6.2 常用监控命令

```bash
# 查看运行中的作业
flink list

# 查看作业详情
flink info <job-id>

# 触发保存点
flink savepoint <job-id> hdfs://namenode:8020/flink/savepoints

# 从保存点恢复
flink run -s <savepoint-path> ...

# 取消作业
flink cancel <job-id>
```

### 6.3 日志查看

```bash
# JobManager日志
tail -f $FLINK_HOME/log/flink-*-standalonesession-*.log

# TaskManager日志
tail -f $FLINK_HOME/log/flink-*-taskexecutor-*.log
```

## 7. 常见问题处理

### 7.1 MySQL连接失败

**问题**: `Communications link failure`

**解决**:
- 检查MySQL服务是否运行
- 检查防火墙设置
- 验证用户名密码
- 确认用户有REPLICATION权限

### 7.2 Binlog不兼容

**问题**: `The MySQL server is not configured to use a ROW binlog_format`

**解决**:
```sql
-- 检查并修改Binlog格式
SET GLOBAL binlog_format = 'ROW';
-- 重启MySQL生效
```

### 7.3 状态过大

**问题**: Checkpoint超时或状态过大

**解决**:
- 调整 `table.exec.state.ttl` 减少状态保留时间
- 增加TaskManager内存
- 使用增量Checkpoint

### 7.4 数据不一致

**问题**: 源库和目标库数据不一致

**解决**:
- 检查是否有主键冲突
- 确认PostgreSQL表有主键定义
- 查看Flink日志中的异常信息

## 8. 性能优化建议

### 8.1 源端优化

- 使用 `server-id` 范围避免冲突
- 调整 `scan.split.size` 控制分片大小
- 使用 `scan.startup.mode=latest-offset` 跳过历史数据

### 8.2 目标端优化

- 调整 `sink.buffer-flush.max-rows` 和 `sink.buffer-flush.interval`
- 增加并行度
- 使用批量写入

### 8.3 Flink优化

- 合理设置并行度
- 使用RocksDB状态后端
- 启用增量Checkpoint
- 调整网络缓冲区大小

## 9. 安全注意事项

- 生产环境使用SSL连接数据库
- 定期更换数据库密码
- 限制CDC用户权限(最小权限原则)
- 监控异常访问

## 10. 参考文档

- [Flink CDC官方文档](https://ververica.github.io/flink-cdc-connectors/)
- [Flink SQL官方文档](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/table/sql/)
- [Debezium文档](https://debezium.io/documentation/)
