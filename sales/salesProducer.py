import json
from confluent_kafka import Producer


producerConfig = {'bootstrap.servers': 'localhost:9092'}
producer = Producer(producerConfig)


def deliveryNotification(err, msg):
    if err:
        print(f"Failed: {err}")
    else:
        print(f"Delivered: {msg.value().decode('utf-8')}")
        print(f"Delivered to: {msg.topic()}")


order = [
    {
        'name': 'Tammy',
        'quantity': 1,
        'item': 'Mango juice'

    },
    {
        'name': 'Matt',
        'quantity': 2,
        'item': 'White Bread'

    },
    {
        'name': 'Berny',
        'quantity': 4,
        'item': 'Maize flour'

    }
]

for x in order:
    package = json.dumps(x).encode('utf-8')
    producer.produce(
        topic="sales",
        value=package,
        callback=deliveryNotification
    )

producer.flush()
