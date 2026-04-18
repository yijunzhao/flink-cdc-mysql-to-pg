#!/bin/bash
# ============================================
# Flink SQL 作业提交脚本
# 用于在Flink 1.20.3集群上部署CDC同步任务
# ============================================

# 配置参数
FLINK_HOME="/opt/flink-1.20.3"
JOB_NAME="mysql-to-postgres-cdc-sync"
SQL_FILE="flink-cdc-mysql-to-postgres.sql"

# 依赖JAR包路径 (根据实际部署环境调整)
# 需要下载以下依赖包到lib目录或指定路径
MYSQL_CDC_JAR="${FLINK_HOME}/lib/flink-sql-connector-mysql-cdc-3.0.1.jar"
POSTGRES_JDBC_JAR="${FLINK_HOME}/lib/postgresql-42.7.1.jar"
FLINK_JDBC_JAR="${FLINK_HOME}/lib/flink-connector-jdbc-3.1.2-1.18.jar"

# 检查依赖包是否存在
check_dependencies() {
    echo "检查依赖包..."
    
    if [ ! -f "$MYSQL_CDC_JAR" ]; then
        echo "错误: MySQL CDC Connector JAR不存在: $MYSQL_CDC_JAR"
        echo "请下载: https://repo1.maven.org/maven2/com/ververica/flink-sql-connector-mysql-cdc/3.0.1/flink-sql-connector-mysql-cdc-3.0.1.jar"
        exit 1
    fi
    
    if [ ! -f "$POSTGRES_JDBC_JAR" ]; then
        echo "错误: PostgreSQL JDBC Driver不存在: $POSTGRES_JDBC_JAR"
        echo "请下载: https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.1/postgresql-42.7.1.jar"
        exit 1
    fi
    
    if [ ! -f "$FLINK_JDBC_JAR" ]; then
        echo "错误: Flink JDBC Connector不存在: $FLINK_JDBC_JAR"
        echo "请下载对应版本的Flink JDBC Connector"
        exit 1
    fi
    
    echo "依赖包检查通过"
}

# 提交SQL作业到Flink集群
submit_job() {
    echo "正在提交Flink SQL作业: $JOB_NAME"
    echo "SQL文件: $SQL_FILE"
    
    ${FLINK_HOME}/bin/sql-client.sh \
        --environment ${FLINK_HOME}/conf/sql-client-defaults.yaml \
        --jar ${MYSQL_CDC_JAR} \
        --jar ${POSTGRES_JDBC_JAR} \
        --jar ${FLINK_JDBC_JAR} \
        --file ${SQL_FILE}
}

# 使用SQL Client交互模式
start_interactive() {
    echo "启动Flink SQL Client交互模式..."
    
    ${FLINK_HOME}/bin/sql-client.sh \
        --jar ${MYSQL_CDC_JAR} \
        --jar ${POSTGRES_JDBC_JAR} \
        --jar ${FLINK_JDBC_JAR}
}

# 停止作业
stop_job() {
    echo "正在停止作业..."
    JOB_ID=$(${FLINK_HOME}/bin/flink list | grep "$JOB_NAME" | awk '{print $4}')
    if [ -n "$JOB_ID" ]; then
        ${FLINK_HOME}/bin/flink cancel $JOB_ID
        echo "作业已停止: $JOB_ID"
    else
        echo "未找到运行中的作业: $JOB_NAME"
    fi
}

# 查看作业状态
status() {
    echo "当前运行的Flink作业:"
    ${FLINK_HOME}/bin/flink list
}

# 主函数
main() {
    case "$1" in
        submit)
            check_dependencies
            submit_job
            ;;
        interactive)
            check_dependencies
            start_interactive
            ;;
        stop)
            stop_job
            ;;
        status)
            status
            ;;
        *)
            echo "用法: $0 {submit|interactive|stop|status}"
            echo "  submit      - 提交SQL作业到集群"
            echo "  interactive - 启动交互式SQL Client"
            echo "  stop        - 停止正在运行的作业"
            echo "  status      - 查看作业状态"
            exit 1
            ;;
    esac
}

main "$@"
