from kafka import KafkaProducer
import json
import random
import time


producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

products = [
    "Laptop",
    "Mobile",
    "Headphone",
    "Monitor"
]

while True:

    order = {
        "order_id": random.randint(1000,9999),
        "product": random.choice(products),
        "amount": random.randint(1000,50000)
    }

    producer.send("orders", order)

    print(order)

    time.sleep(0.5)