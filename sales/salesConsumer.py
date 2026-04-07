import json

from confluent_kafka import Consumer

consumer_config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'sales_tracker',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(consumer_config)
consumer.subscribe(['sales'])
print('consumer connected to kafka')

try:
    while True:
        new_msg = consumer.poll(1.0)

        if new_msg is None:
            continue
        if new_msg.error():
            print(f"Error : {new_msg.error()}")

        msg = new_msg.value().decode('utf-8')
        sale = json.loads(msg)
        print(f'New sale: {sale}')

except KeyboardInterrupt:
    print("Stopping consumer")

finally:
    consumer.close()
