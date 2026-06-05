from kafka import KafkaProducer
import json
import random
import time
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

products = [
    "Laptop",
    "Mobile",
    "Headphones",
    "Keyboard",
    "Mouse",
    "Monitor"
]

print("Starting Inventory Producer...\n")

while True:

    inventory_data = {
        "product_id": random.randint(100, 999),
        "product_name": random.choice(products),
        "available_stock": random.randint(0, 500),
        "warehouse_location": random.choice(["Delhi", "Mumbai", "Bangalore"]),
        "inventory_timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    }

    producer.send('inventory_topic', value=inventory_data)

    print(f"Inventory Sent: {inventory_data}")

    time.sleep(55)