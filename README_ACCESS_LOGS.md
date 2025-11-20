# 访问日志处理说明

## 概述
现在Kafka消费者支持处理两种不同类型的数据：

1. **节点监控数据** - 存储到 `node_monitor_metrics` 表
2. **访问日志数据** - 存储到 `access_logs` 表

## 数据格式识别

### 节点监控数据
包含 `node_monitor_info` 字段的JSON数据：
```json
{
  "node_monitor_info": {
    "ip": "10.1.11.134",
    "timestamp": 1763626981,
    "cpu": {...},
    "memory": {...},
    "swap": {...},
    "disk": {...},
    "network": {...},
    "version": "2.0.43"
  }
}
```

### 访问日志数据
包含 `trace_id` 和 `logtime` 字段的JSON数据：
```json
{
  "trace_id": "1763625928.364.9a9b07ab118ab5453a00cc90feb77602",
  "logtime": "2025-11-20T16:05:28+08:00",
  "remote_addr": "10.1.11.1",
  "server_addr": "10.1.11.134",
  "server_port": "80",
  "request_method": "GET",
  "request_uri": "/login",
  "status": "404",
  ...
}
```

## 部署步骤

1. **执行SQL创建表**：
   ```bash
   psql -h your_host -U your_user -d your_db -f create_access_logs_table.sql
   ```

2. **重启消费者程序**：
   程序会自动创建 `access_logs` 表（如果不存在），并开始处理两种类型的数据。

## 表结构

### access_logs 表
- `trace_id`: 追踪ID
- `logtime`: 日志时间（带时区）
- `remote_addr`: 客户端IP地址
- `server_addr`: 服务器IP地址
- `server_port`: 服务器端口
- `request_method`: HTTP方法
- `request_uri`: 请求URI
- `status`: HTTP状态码
- `bytes_sent`: 发送字节数
- `http_user_agent`: 用户代理
- 其他字段详见表定义

## 索引
已创建以下索引以提高查询性能：
- `idx_access_logs_logtime`: 按日志时间查询
- `idx_access_logs_remote_addr`: 按客户端IP查询
- `idx_access_logs_status`: 按状态码查询
- `idx_access_logs_trace_id`: 按追踪ID查询