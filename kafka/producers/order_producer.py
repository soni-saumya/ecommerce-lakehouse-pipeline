from kafka import KafkaProducer
from faker import Faker
import json
import random
import time
from datetime import datetime

# Initialize Faker
fake = Faker()

# Kafka Producer Configuration
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Sample Product List
products = [
    "Laptop",
    "Mobile",
    "Headphones",
    "Keyboard",
    "Mouse",
    "Monitor",
    "Smart Watch",
    "Tablet"
]

# Payment Status Options
payment_status = [
    "SUCCESS",
    "FAILED",
    "PENDING"
]

print("Starting Order Producer...\n")

while True:

    order_data = {
        "order_id": random.randint(1000, 9999),
        "customer_id": random.randint(1, 500),
        "customer_name": fake.name(),
        "product": random.choice(products),
        "quantity": random.randint(1, 5),
        "price": round(random.uniform(500, 50000), 2),
        "payment_status": random.choice(payment_status),
        "order_timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    }

    # Send Data To Kafka Topic
    producer.send('orders_topic', value=order_data)

    print(f"Order Sent: {order_data}")

    time.sleep(55)