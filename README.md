# VM Kafka PostgreSQL 监控数据收集器

本项目用于从 Kafka 消费节点监控数据并存储到 PostgreSQL 数据库。

## 项目结构

```
vm-kafka-postgres/
├── config.example.py      # 配置文件示例
├── .env.example           # 环境变量示例
├── docker-compose.yml     # Docker Compose 配置
├── docker-compose.example.yml # Docker Compose 示例
├── consumer_to_pg.py      # 主程序
├── requirements.txt       # Python 依赖
├── .gitignore            # Git 忽略规则
└── README.md             # 项目说明
```

## 快速开始

### 1. 安装依赖

```bash
pip install -r requirements.txt
```

### 2. 配置环境

1. 复制配置文件示例：
   ```bash
   cp config.example.py config.py
   cp .env.example .env
   ```

2. 编辑配置文件，修改为实际配置：
   - `config.py` - Python 配置文件
   - `.env` - 环境变量文件

### 3. 启动 Kafka (使用 Docker)

```bash
docker-compose up -d
```

### 4. 运行消费者

```bash
python consumer_to_pg.py
```

## 配置说明

### 配置文件优先级

1. 环境变量（最高优先级）
2. `config.py` 中的配置
3. 默认值（最低优先级）

### 主要配置项

- **PostgreSQL**: 数据库连接信息
- **Kafka**: 消息队列连接信息
- **应用配置**: 消费者行为配置

## 环境变量

在 `.env` 文件中设置以下环境变量：

```bash
# PostgreSQL 配置
PG_HOST=localhost
PG_PORT=5432
PG_DB=mydatabase
PG_USER=myuser
PG_PASSWORD=mypassword

# Kafka 配置
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC=node_monitor
KAFKA_GROUP_ID=node-monitor-to-pg
KAFKA_ADVERTISED_HOST=localhost

# 应用配置
AUTO_OFFSET_RESET=earliest
ENABLE_AUTO_COMMIT=true
POLL_TIMEOUT_MS=1000
```

## 注意事项

- Git 只跟踪示例文件（`*.example.*`）
- 实际配置文件（`config.py`, `.env`）已被添加到 `.gitignore`
- 部署时请确保复制并配置正确的配置文件