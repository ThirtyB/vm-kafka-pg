"""
配置文件示例
复制此文件为 config.py 并修改为实际配置
"""

import os
from typing import Dict, Any


def load_config() -> Dict[str, Any]:
    """
    加载配置，优先使用环境变量，其次使用默认值
    """
    config = {
        # PostgreSQL 配置
        "PG_HOST": os.getenv("PG_HOST", "localhost"),
        "PG_PORT": int(os.getenv("PG_PORT", "5432")),
        "PG_DB": os.getenv("PG_DB", "mydatabase"),
        "PG_USER": os.getenv("PG_USER", "myuser"),
        "PG_PASSWORD": os.getenv("PG_PASSWORD", "mypassword"),
        
        # Kafka 配置
        "KAFKA_BOOTSTRAP_SERVERS": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        "KAFKA_TOPIC": os.getenv("KAFKA_TOPIC", "node_monitor"),
        "KAFKA_GROUP_ID": os.getenv("KAFKA_GROUP_ID", "node-monitor-to-pg"),
        
        # 应用配置
        "AUTO_OFFSET_RESET": os.getenv("AUTO_OFFSET_RESET", "earliest"),
        "ENABLE_AUTO_COMMIT": os.getenv("ENABLE_AUTO_COMMIT", "true").lower() == "true",
        "POLL_TIMEOUT_MS": int(os.getenv("POLL_TIMEOUT_MS", "1000")),
    }
    
    return config


# 全局配置对象
CONFIG = load_config()