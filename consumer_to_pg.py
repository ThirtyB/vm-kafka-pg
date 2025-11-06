import json
import os
import signal
import sys

from confluent_kafka import Consumer
import psycopg2
from psycopg2 import OperationalError, InterfaceError


def get_pg_conn():
    return psycopg2.connect(
        host=os.getenv("PG_HOST", "192.168.42.166"),
        port=int(os.getenv("PG_PORT", "5432")),
        dbname=os.getenv("PG_DB", "exampledb"),
        user=os.getenv("PG_USER", "user1"),
        password=os.getenv("PG_PASSWORD", "123456"),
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


def new_int(value, default=None):
    try:
        if value is None:
            return default
        return int(value)
    except Exception:
        f = _num(value, None)
        return int(f) if f is not None else default


def main() -> int:
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "192.168.42.56:9092")
    topic = os.getenv("KAFKA_TOPIC", "node_monitor")
    group_id = os.getenv("KAFKA_GROUP_ID", "node-monitor-to-pg")

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        }
    )
    consumer.subscribe([topic])

    shutdown = {"flag": False}

    def handle_signal(_sig, _frame):
        shutdown["flag"] = True

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    conn = None
    try:
        conn = get_pg_conn()
        ensure_table(conn)
        print(
            f"Consuming from '{topic}' at '{bootstrap}', writing into Postgres {os.getenv('PG_HOST', 'localhost')}"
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
                print(f"Skipping malformed JSON: {exc}; value={msg.value()!r}")
                continue

            # Expecting {"node_monitor_info": { ... }}
            info = data.get("node_monitor_info", {}) if isinstance(data, dict) else {}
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
                print(f"Failed to insert into Postgres: {exc}")
                # 尝试重连并重试
                if reconnect_if_needed(exc):
                    try:
                        insert_metrics(conn, row)
                        print(
                            f"Inserted metrics after reconnect ip={ip} ts={ts} offset={msg.offset()} partition={msg.partition()}"
                        )
                    except Exception as retry_exc:  # noqa: BLE001
                        print(f"Failed to insert after reconnect: {retry_exc}")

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


