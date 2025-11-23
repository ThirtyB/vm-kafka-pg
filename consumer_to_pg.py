import json
import os
import signal
import sys
import threading
import time
import socket
import requests

from confluent_kafka import Consumer
import psycopg2
from psycopg2 import OperationalError, InterfaceError

from config import CONFIG


def get_pg_conn():
    return psycopg2.connect(
        host=CONFIG["PG_HOST"],
        port=CONFIG["PG_PORT"],
        dbname=CONFIG["PG_DB"],
        user=CONFIG["PG_USER"],
        password=CONFIG["PG_PASSWORD"],
    )


def ensure_table(conn) -> None:
    with conn, conn.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS node_monitor_metrics (
                id BIGSERIAL PRIMARY KEY,
                ip TEXT NOT NULL,
                ts BIGINT NOT NULL,
                -- cpu
                cpu_usr DOUBLE PRECISION,
                cpu_sys DOUBLE PRECISION,
                cpu_iow DOUBLE PRECISION,
                -- memory
                mem_total BIGINT,
                mem_free BIGINT,
                mem_buff BIGINT,
                mem_cache BIGINT,
                -- swap
                swap_total BIGINT,
                swap_used BIGINT,
                swap_in BIGINT,
                swap_out BIGINT,
                system_in BIGINT,
                system_cs BIGINT,
                -- disk
                disk_name TEXT,
                disk_total BIGINT,
                disk_used BIGINT,
                disk_used_percent DOUBLE PRECISION,
                disk_iops BIGINT,
                disk_r BIGINT,
                disk_w BIGINT,
                -- network
                net_rx_kbytes DOUBLE PRECISION,
                net_tx_kbytes DOUBLE PRECISION,
                net_rx_kbps DOUBLE PRECISION,
                net_tx_kbps DOUBLE PRECISION,
                -- misc
                version TEXT,
                inserted_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_node_monitor_metrics_ts ON node_monitor_metrics(ts);
            CREATE INDEX IF NOT EXISTS idx_node_monitor_metrics_ip ON node_monitor_metrics(ip);
            """
        )
        
        # 创建访问日志表
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS access_logs (
                id BIGSERIAL PRIMARY KEY,
                trace_id TEXT,
                logtime TIMESTAMPTZ,
                remote_addr INET,
                server_addr INET,
                server_port INTEGER,
                ssl_protocol TEXT,
                connection TEXT,
                connection_requests INTEGER,
                connection_time DOUBLE PRECISION,
                request_method TEXT,
                request_uri TEXT,
                server_protocol TEXT,
                request_body TEXT,
                request_time DOUBLE PRECISION,
                request_completion TEXT,
                status INTEGER,
                bytes_sent BIGINT,
                body_bytes_sent BIGINT,
                http_referer TEXT,
                http_user_agent TEXT,
                upstream_addr TEXT,
                upstream_bytes_received TEXT,
                upstream_bytes_sent TEXT,
                upstream_response_time TEXT,
                upstream_connect_time TEXT,
                inserted_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_access_logs_logtime ON access_logs(logtime);
            CREATE INDEX IF NOT EXISTS idx_access_logs_remote_addr ON access_logs(remote_addr);
            CREATE INDEX IF NOT EXISTS idx_access_logs_status ON access_logs(status);
            CREATE INDEX IF NOT EXISTS idx_access_logs_trace_id ON access_logs(trace_id);
            """
        )


def insert_metrics(conn, row: dict) -> None:
    with conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO node_monitor_metrics (
                ip, ts,
                cpu_usr, cpu_sys, cpu_iow,
                mem_total, mem_free, mem_buff, mem_cache,
                swap_total, swap_used, swap_in, swap_out, system_in, system_cs,
                disk_name, disk_total, disk_used, disk_used_percent, disk_iops, disk_r, disk_w,
                net_rx_kbytes, net_tx_kbytes, net_rx_kbps, net_tx_kbps,
                version
            ) VALUES (
                %(ip)s, %(ts)s,
                %(cpu_usr)s, %(cpu_sys)s, %(cpu_iow)s,
                %(mem_total)s, %(mem_free)s, %(mem_buff)s, %(mem_cache)s,
                %(swap_total)s, %(swap_used)s, %(swap_in)s, %(swap_out)s, %(system_in)s, %(system_cs)s,
                %(disk_name)s, %(disk_total)s, %(disk_used)s, %(disk_used_percent)s, %(disk_iops)s, %(disk_r)s, %(disk_w)s,
                %(net_rx_kbytes)s, %(net_tx_kbytes)s, %(net_rx_kbps)s, %(net_tx_kbps)s,
                %(version)s
            )
            """,
            row,
        )


def insert_access_log(conn, row: dict) -> None:
    with conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO access_logs (
                trace_id, logtime, remote_addr, server_addr, server_port,
                ssl_protocol, connection, connection_requests, connection_time,
                request_method, request_uri, server_protocol, request_body,
                request_time, request_completion, status, bytes_sent, body_bytes_sent,
                http_referer, http_user_agent, upstream_addr, upstream_bytes_received,
                upstream_bytes_sent, upstream_response_time, upstream_connect_time
            ) VALUES (
                %(trace_id)s, %(logtime)s, %(remote_addr)s, %(server_addr)s, %(server_port)s,
                %(ssl_protocol)s, %(connection)s, %(connection_requests)s, %(connection_time)s,
                %(request_method)s, %(request_uri)s, %(server_protocol)s, %(request_body)s,
                %(request_time)s, %(request_completion)s, %(status)s, %(bytes_sent)s, %(body_bytes_sent)s,
                %(http_referer)s, %(http_user_agent)s, %(upstream_addr)s, %(upstream_bytes_received)s,
                %(upstream_bytes_sent)s, %(upstream_response_time)s, %(upstream_connect_time)s
            )
            """,
            row,
        )


def _num(value, default=None):
    try:
        if value is None:
            return default
        return float(value)
    except Exception:
        return default


def _int(value, default=None):
    try:
        if value is None:
            return default
        return int(value)
    except Exception:
        f = _num(value, None)
        return int(f) if f is not None else default


def get_local_ip():
    """获取本机IP地址"""
    try:
        # 创建一个socket连接到远程地址来获取本地IP
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        # 连接到一个公共DNS服务器（不会实际发送数据）
        s.connect(("8.8.8.8", 80))
        local_ip = s.getsockname()[0]
        s.close()
        return local_ip
    except Exception:
        # 如果上述方法失败，尝试获取主机名对应的IP
        try:
            hostname = socket.gethostname()
            local_ip = socket.gethostbyname(hostname)
            return local_ip
        except Exception:
            return "127.0.0.1"  # 最后的备选方案


def send_heartbeat():
    """发送心跳到后端服务"""
    if not CONFIG["HEARTBEAT_ENABLED"]:
        return
    
    try:
        local_ip = get_local_ip()
        url = CONFIG["HEARTBEAT_URL"]
        
        payload = {
            "ip_address": local_ip,
            "service_name": CONFIG["SERVICE_NAME"]
        }
        
        headers = {
            "accept": "application/json",
            "Content-Type": "application/json"
        }
        
        response = requests.post(url, json=payload, headers=headers, timeout=10)
        
        if response.status_code == 200:
            print(f"Heartbeat sent successfully: {local_ip} -> {url}")
        else:
            print(f"Heartbeat failed: {response.status_code} - {response.text}")
            
    except requests.exceptions.RequestException as e:
        print(f"Heartbeat request failed: {e}")
    except Exception as e:
        print(f"Heartbeat error: {e}")


def heartbeat_worker(shutdown_flag):
    """心跳工作线程"""
    interval = CONFIG["HEARTBEAT_INTERVAL"]
    
    print(f"Heartbeat worker started, interval: {interval}s")
    
    while not shutdown_flag["flag"]:
        try:
            send_heartbeat()
        except Exception as e:
            print(f"Heartbeat worker error: {e}")
        
        # 等待指定间隔时间，但要响应关闭信号
        for _ in range(interval):
            if shutdown_flag["flag"]:
                break
            time.sleep(1)


def new_int(value, default=None):
    try:
        if value is None:
            return default
        return int(value)
    except Exception:
        f = _num(value, None)
        return int(f) if f is not None else default


def main() -> int:
    consumer = Consumer(
        {
            "bootstrap.servers": CONFIG["KAFKA_BOOTSTRAP_SERVERS"],
            "group.id": CONFIG["KAFKA_GROUP_ID"],
            "auto.offset.reset": CONFIG["AUTO_OFFSET_RESET"],
            "enable.auto.commit": CONFIG["ENABLE_AUTO_COMMIT"],
        }
    )
    consumer.subscribe([CONFIG["KAFKA_TOPIC"]])

    shutdown = {"flag": False}

    def handle_signal(_sig, _frame):
        shutdown["flag"] = True

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)
    
    # 启动心跳线程
    heartbeat_thread = None
    if CONFIG["HEARTBEAT_ENABLED"]:
        heartbeat_thread = threading.Thread(
            target=heartbeat_worker, 
            args=(shutdown,),
            daemon=True
        )
        heartbeat_thread.start()

    conn = None
    try:
        conn = get_pg_conn()
        ensure_table(conn)
        print(
            f"Consuming from '{CONFIG['KAFKA_TOPIC']}' at '{CONFIG['KAFKA_BOOTSTRAP_SERVERS']}', writing into Postgres {CONFIG['PG_HOST']}"
        )
        
        def reconnect_if_needed(exc):
            """检查错误是否为连接问题，如果是则重连"""
            # 检查是否为psycopg2的连接相关错误
            is_connection_error = (
                isinstance(exc, (OperationalError, InterfaceError)) or
                "connection already closed" in str(exc).lower() or
                "connection closed" in str(exc).lower() or
                "server closed" in str(exc).lower() or
                "connection" in str(exc).lower() and "closed" in str(exc).lower()
            )
            
            if is_connection_error:
                nonlocal conn
                print(f"Connection error detected: {exc}. Attempting to reconnect...")
                try:
                    if conn:
                        try:
                            conn.close()
                        except Exception:
                            pass
                    conn = get_pg_conn()
                    ensure_table(conn)
                    print("Successfully reconnected to Postgres")
                    return True
                except Exception as reconnect_exc:
                    print(f"Failed to reconnect: {reconnect_exc}")
                    return False
            return False
        
        while not shutdown["flag"]:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"Consumer error: {msg.error()}")
                continue

            try:
                payload_str = msg.value().decode("utf-8")
                data = json.loads(payload_str)
            except Exception as exc:  # noqa: BLE001
                # 如果直接解析失败，可能是访问日志数据包含转义字符
                try:
                    # 使用更简单的方法：直接处理十六进制转义字符
                    cleaned_str = payload_str
                    # 只处理最关键的转义字符
                    cleaned_str = cleaned_str.replace('\\x22', '"')  # "
                    cleaned_str = cleaned_str.replace('\\x5C', '\\')  # \
                    
                    # 尝试解析
                    try:
                        data = json.loads(cleaned_str)
                        print(f"Successfully parsed after basic escape character cleaning")
                    except json.JSONDecodeError as e:
                        # 如果还是失败，使用更直接的方法修复request_body
                        print(f"Basic cleaning failed, trying manual fix")
                        
                        # 直接查找和替换request_body字段
                        body_start = cleaned_str.find('"request_body":"')
                        if body_start != -1:
                            body_start += len('"request_body":"')
                            print(f"Found body_start at position: {body_start}")
                            
                            # 手动查找request_body的结束位置
                            # 我们需要找到匹配的结束引号，考虑嵌套的引号
                            i = body_start
                            brace_count = 0
                            escape_next = False
                            
                            while i < len(cleaned_str):
                                char = cleaned_str[i]
                                
                                if escape_next:
                                    escape_next = False
                                elif char == '\\':
                                    escape_next = True
                                elif char == '"':
                                    if brace_count == 0:
                                        # 找到了request_body的结束位置
                                        break
                                elif char == '{':
                                    brace_count += 1
                                elif char == '}':
                                    brace_count -= 1
                                
                                i += 1
                            
                            print(f"Found body_end at position: {i}")
                            if i < len(cleaned_str):
                                body_content = cleaned_str[body_start:i]
                                print(f"Extracted body_content: {body_content}")
                                # 对body内容进行转义
                                body_escaped = body_content.replace('"', '\\"').replace('/', '\\/')
                                print(f"Escaped body: {body_escaped}")
                                
                                # 重新构造JSON字符串
                                before = cleaned_str[:body_start]
                                after = cleaned_str[i:]
                                fixed_str = before + body_escaped + after
                                print(f"Fixed string length: {len(fixed_str)}")
                                
                                data = json.loads(fixed_str)
                                print(f"Successfully parsed after manual request_body fix")
                            else:
                                print(f"Reached end of string without finding closing quote")
                                raise e
                        else:
                            print("Could not find request_body field")
                            raise e
                except Exception as retry_exc:  # noqa: BLE001
                    print(f"Skipping malformed JSON: {exc}; retry error: {retry_exc}; value={msg.value()!r}")
                    continue

            # 检查数据类型并处理
            if isinstance(data, dict):
                # 调试信息：打印收到的数据键
                print(f"Received data keys: {list(data.keys())}")
                
                # 检查是否为节点监控数据
                if "node_monitor_info" in data:
                    info = data.get("node_monitor_info", {})
                    ip = str(info.get("ip", ""))
                    ts = int(info.get("timestamp", 0))
                    if not ip or ts <= 0:
                        print("Skipping message missing ip/timestamp")
                        continue

                    cpu = info.get("cpu", {}) or {}
                    mem = info.get("memory", {}) or {}
                    swap = info.get("swap", {}) or {}
                    disk = info.get("disk", {}) or {}
                    net = info.get("network", {}) or {}
                    row = {
                        "ip": ip,
                        "ts": _int(info.get("timestamp"), 0),
                        # cpu
                        "cpu_usr": _num(cpu.get("cpu_usr")),
                        "cpu_sys": _num(cpu.get("cpu_sys")),
                        "cpu_iow": _num(cpu.get("cpu_iow")),
                        # memory
                        "mem_total": _int(mem.get("total")),
                        "mem_free": _int(mem.get("free")),
                        "mem_buff": _int(mem.get("buff")),
                        "mem_cache": _int(mem.get("cache")),
                        # swap
                        "swap_total": _int(swap.get("total")),
                        "swap_used": _int(swap.get("used")),
                        "swap_in": _int(swap.get("swap_in")),
                        "swap_out": _int(swap.get("swap_out")),
                        "system_in": _int(swap.get("system_in")),
                        "system_cs": _int(swap.get("system_cs")),
                        # disk
                        "disk_name": str(disk.get("name")) if disk.get("name") is not None else None,
                        "disk_total": _int(disk.get("total")),
                        "disk_used": _int(disk.get("used")),
                        "disk_used_percent": _num(disk.get("used_percent")),
                        "disk_iops": _int(disk.get("iops")),
                        "disk_r": _int(disk.get("disk_r")),
                        "disk_w": _int(disk.get("disk_w")),
                        # network
                        "net_rx_kbytes": _num(net.get("rx_kbytes")),
                        "net_tx_kbytes": _num(net.get("tx_kbytes")),
                        "net_rx_kbps": _num(net.get("rx_kbps")),
                        "net_tx_kbps": _num(net.get("tx_kbps")),
                        # misc
                        "version": str(info.get("version")) if info.get("version") is not None else None,
                    }

                    try:
                        insert_metrics(conn, row)
                        print(
                            f"Inserted metrics ip={ip} ts={ts} offset={msg.offset()} partition={msg.partition()}"
                        )
                    except Exception as exc:  # noqa: BLE001
                        print(f"Failed to insert metrics into Postgres: {exc}")
                        # 尝试重连并重试
                        if reconnect_if_needed(exc):
                            try:
                                insert_metrics(conn, row)
                                print(
                                    f"Inserted metrics after reconnect ip={ip} ts={ts} offset={msg.offset()} partition={msg.partition()}"
                                )
                            except Exception as retry_exc:  # noqa: BLE001
                                print(f"Failed to insert metrics after reconnect: {retry_exc}")
                
                # 检查是否为访问日志数据
                elif "trace_id" in data and "logtime" in data:
                    # 处理访问日志数据
                    def _clean_text(value):
                        if value is None or value == "-":
                            return None
                        return str(value) if value else None
                    
                    def _clean_int(value):
                        if value is None or value == "-":
                            return None
                        try:
                            return int(value)
                        except (ValueError, TypeError):
                            return None
                    
                    def _clean_float(value):
                        if value is None or value == "-":
                            return None
                        try:
                            return float(value)
                        except (ValueError, TypeError):
                            return None
                    
                    row = {
                        "trace_id": _clean_text(data.get("trace_id")),
                        "logtime": data.get("logtime"),  # 保持原始格式，让PostgreSQL处理
                        "remote_addr": _clean_text(data.get("remote_addr")),
                        "server_addr": _clean_text(data.get("server_addr")),
                        "server_port": _clean_int(data.get("server_port")),
                        "ssl_protocol": _clean_text(data.get("ssl_protocol")),
                        "connection": _clean_text(data.get("connection")),
                        "connection_requests": _clean_int(data.get("connection_requests")),
                        "connection_time": _clean_float(data.get("connection_time")),
                        "request_method": _clean_text(data.get("request_method")),
                        "request_uri": _clean_text(data.get("request_uri")),
                        "server_protocol": _clean_text(data.get("server_protocol")),
                        "request_body": _clean_text(data.get("request_body")),
                        "request_time": _clean_float(data.get("request_time")),
                        "request_completion": _clean_text(data.get("request_completion")),
                        "status": _clean_int(data.get("status")),
                        "bytes_sent": _clean_int(data.get("bytes_sent")),
                        "body_bytes_sent": _clean_int(data.get("body_bytes_sent")),
                        "http_referer": _clean_text(data.get("http_referer")),
                        "http_user_agent": _clean_text(data.get("http_user_agent")),
                        "upstream_addr": _clean_text(data.get("upstream_addr")),
                        "upstream_bytes_received": _clean_text(data.get("upstream_bytes_received")),
                        "upstream_bytes_sent": _clean_text(data.get("upstream_bytes_sent")),
                        "upstream_response_time": _clean_text(data.get("upstream_response_time")),
                        "upstream_connect_time": _clean_text(data.get("upstream_connect_time")),
                    }

                    try:
                        print(f"About to insert access log: trace_id={row['trace_id']}")
                        insert_access_log(conn, row)
                        # 显式提交事务
                        conn.commit()
                        print(
                            f"Successfully inserted access log trace_id={row['trace_id']} logtime={row['logtime']} offset={msg.offset()} partition={msg.partition()}"
                        )
                    except Exception as exc:  # noqa: BLE001
                        print(f"Failed to insert access log into Postgres: {exc}")
                        # 回滚事务
                        try:
                            conn.rollback()
                        except Exception:
                            pass
                        # 尝试重连并重试
                        if reconnect_if_needed(exc):
                            try:
                                print(f"Retrying insert after reconnect")
                                insert_access_log(conn, row)
                                conn.commit()
                                print(
                                    f"Successfully inserted access log after reconnect trace_id={row['trace_id']} logtime={row['logtime']} offset={msg.offset()} partition={msg.partition()}"
                                )
                            except Exception as retry_exc:  # noqa: BLE001
                                print(f"Failed to insert access log after reconnect: {retry_exc}")
                                try:
                                    conn.rollback()
                                except Exception:
                                    pass
                
                else:
                    print(f"Unknown data format, skipping: {list(data.keys())}")
            else:
                print("Skipping non-dict data")

    finally:
        consumer.close()
        if conn:
            try:
                conn.close()
            except Exception:
                pass

    return 0


if __name__ == "__main__":
    sys.exit(main())


