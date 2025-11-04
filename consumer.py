from confluent_kafka import Consumer

c = Consumer({
    'bootstrap.servers': '192.168.42.56:9092',
    'group.id': 'group2',
    'auto.offset.reset': 'earliest'
})

c.subscribe(['node_monitor'])

while True:
    msg = c.poll(1.0)

    if msg is None:
        continue
    if msg.error():
        print("Consumer error: {}".format(msg.error()))
        continue

    print('Received message: {}'.format(msg.value().decode('utf-8')))

c.close()