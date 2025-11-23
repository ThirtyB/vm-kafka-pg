# VM Kafka PostgreSQL 监控数据收集器

本项目用于从 Kafka 消费节点监控数据并存储到 PostgreSQL 数据库。

## 🚀 Git 克隆后快速开始

### 第 1 步：克隆项目并进入目录

```bash
git clone <repository-url>
cd vm-kafka-postgres
```

### 第 2 步：创建并激活 Python 虚拟环境

**Windows PowerShell:**
```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
```

**Linux/Mac:**
```bash
python -m venv .venv
source .venv/bin/activate
```

### 第 3 步：安装 Python 依赖

```bash
pip install -r requirements.txt
```

### 第 4 步：配置环境文件

1. **复制配置文件示例：**
   ```bash
   # Windows
   copy config.example.py config.py
   copy .env.example .env
   
   # Linux/Mac
   cp config.example.py config.py
   cp .env.example .env
   ```

2. **编辑配置文件：**
   - 打开 `config.py` 文件，修改其中的配置项
   - 打开 `.env` 文件，修改环境变量

### 第 5 步：启动 Kafka 服务（使用 Docker）

```bash
docker-compose up -d
```

等待 Kafka 服务启动完成（约 10-20 秒）：
```bash
docker ps  # 检查容器状态
docker logs kafka-demo --since 1m  # 查看启动日志
```

### 第 6 步：运行消费者程序

```bash
python consumer_to_pg.py
```

如果一切正常，你将看到类似输出：
```
Consuming from 'node_monitor' at 'localhost:9092', writing into Postgres localhost
```

## 📁 项目结构

```
vm-kafka-postgres/
├── config.example.py      # 配置文件示例（Git 跟踪）
├── config.py              # 实际配置文件（.gitignore 忽略）
├── .env.example           # 环境变量示例（Git 跟踪）
├── .env                   # 实际环境变量（.gitignore 忽略）
├── docker-compose.yml     # Docker Compose 配置
├── docker-compose.example.yml # Docker Compose 示例
├── consumer_to_pg.py      # 主程序 - Kafka 消费者
├── requirements.txt       # Python 依赖
├── .gitignore            # Git 忽略规则
└── README.md             # 项目说明
```

## ⚙️ 配置说明

### 配置文件优先级（从高到低）
1. 环境变量（`.env` 文件）
2. `config.py` 中的配置
3. 默认值

### 必须配置的项目

**PostgreSQL 数据库配置：**
- `PG_HOST` - 数据库主机地址
- `PG_PORT` - 数据库端口
- `PG_DB` - 数据库名称
- `PG_USER` - 用户名
- `PG_PASSWORD` - 密码

**Kafka 消息队列配置：**
- `KAFKA_BOOTSTRAP_SERVERS` - Kafka 服务器地址
- `KAFKA_TOPIC` - 要消费的主题名称
- `KAFKA_GROUP_ID` - 消费者组 ID
- `KAFKA_ADVERTISED_HOST` - Kafka 对外服务地址

### 配置示例

**`.env` 文件内容示例：**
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

# 心跳配置
HEARTBEAT_ENABLED=true
HEARTBEAT_URL=http://127.0.0.1:8000/heartbeat/report
HEARTBEAT_INTERVAL=60
SERVICE_NAME=kafka
```

## 🔧 常见问题排查

### 1. 导入错误：找不到 CONFIG
确保已正确复制配置文件：
```bash
cp config.example.py config.py
```

### 2. Kafka 连接失败
检查 Kafka 服务状态：
```bash
docker ps
docker logs kafka-demo
```

### 3. PostgreSQL 连接失败
确保 PostgreSQL 服务正在运行，并且配置信息正确。

### 4. 权限问题（Windows）
如果遇到执行策略限制：
```powershell
Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope CurrentUser
```

## 🛠️ 开发说明

- 所有隐私配置（IP、密码等）已从代码中分离
- Git 只跟踪示例文件（`*.example.*`）
- 实际配置文件（`config.py`, `.env`）已被添加到 `.gitignore`
- 部署时请确保复制并配置正确的配置文件

## 📞 技术支持

如果遇到问题，请检查：
1. 所有配置步骤是否完成
2. 服务是否正常启动
3. 配置文件路径和内容是否正确