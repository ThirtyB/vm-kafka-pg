from confluent_kafka import Producer
import json
import time

producer = Producer({'bootstrap.servers': '192.168.42.56:9092'})

def send_batch(topic, records):
    for record in records:
        producer.produce(topic, value=json.dumps(record).encode('utf-8'))
    producer.flush()

# 模拟批量推送
batch_data = [
    {'id': i, 'ts': time.time(), 'value': f"data-{i}"}
    for i in range(100)
]

send_batch('node_monitor', batch_data)
