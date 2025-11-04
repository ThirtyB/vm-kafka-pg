# Python Kafka 生产者/消费者示例（Windows 友好）

本示例使用 `kafka-python` 实现最小可运行的生产者、消费者，并提供 `docker-compose` 在本地快速启动单节点 Kafka（KRaft，无需 Zookeeper）。

## 目录结构

- `producer.py`: 发送消息到 Kafka 主题
- `consumer.py`: 从 Kafka 主题消费消息
- `create_topic.py`: 创建主题的辅助脚本
- `docker-compose.yml`: 本地启动 Kafka（KRaft 单节点）
- `requirements.txt`: Python 依赖

## 准备环境

1) 安装依赖（建议虚拟环境）

```powershell
# 在项目根目录执行
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

2) 启动本地 Kafka（需要 Docker Desktop）

```powershell
# 在项目根目录执行
docker compose up -d
# 等待容器健康就绪（首次启动可能需要 10-20 秒）
```

> 默认对外地址为 `localhost:9092`，并开启自动创建主题。
>
> 远程访问提示：如果需要让其他机器访问该 Kafka，请在 `docker-compose.yml` 中将
> `KAFKA_CFG_ADVERTISED_LISTENERS` 的 `localhost` 替换为宿主机的实际 IP（例如 `192.168.x.x:9092`），
> 修改后需 `docker compose up -d` 重新启动。客户端应使用与之匹配的地址作为 `--bootstrap`。

3) （可选）显式创建主题

```powershell
python create_topic.py --bootstrap localhost:9092 --topic demo-topic --partitions 1 --replication-factor 1
```

## 运行消费者

先启动消费者观察消息：

```powershell
python consumer.py --bootstrap localhost:9092 --topic demo-topic --group demo-group --from-beginning
```

参数说明：
- `--bootstrap`: Kafka 地址，默认 `localhost:9092`
- `--topic`: 主题名，默认 `demo-topic`
- `--group`: 消费组，默认 `demo-group`
- `--from-beginning`: 从最早偏移量开始消费

## 运行生产者

新开一个终端（保持消费者运行），发送一些消息：

```powershell
python producer.py --bootstrap localhost:9092 --topic demo-topic --count 10 --delay-ms 300 --key demo
```

参数说明：
- `--count`: 发送消息数量（0 表示无限循环）
- `--delay-ms`: 发送间隔（毫秒）
- `--key`: 可选的固定消息 key（便于基于 key 的分区定位）

生产者会输出每条消息被写入的分区与偏移量；消费者会实时打印收到的消息。

## 环境变量支持

也可以通过环境变量配置，脚本会自动读取：

- `KAFKA_BOOTSTRAP_SERVERS`（如：`localhost:9092`）
- `KAFKA_TOPIC`（如：`demo-topic`）
- `KAFKA_GROUP_ID`（消费者使用）
- `COUNT`、`DELAY_MS`、`KEY`（生产者使用）

## 常见问题

- 如果无法连接 `localhost:9092`，请确认 Docker 已启动、容器正常运行：
  ```powershell
  docker ps
  docker logs kafka-demo --since 5m
  ```
- 如果你使用的是远程 Kafka，请将 `--bootstrap` 替换为实际地址。
- Windows PowerShell 执行脚本时若遇到执行策略限制，可在管理员权限下运行：
  ```powershell
  Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope CurrentUser
  ```

## 停止与清理

```powershell
docker compose down
```

保留数据请自行挂载卷；此示例默认不会持久化到宿主机。


