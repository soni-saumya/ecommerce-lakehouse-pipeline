from kafka import KafkaProducer
from faker import Faker
import json
import random
import time
from datetime import datetime

fake = Faker()

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

payment_methods = [
    "UPI",
    "Credit Card",
    "Debit Card",
    "Net Banking",
    "Wallet"
]

payment_status = [
    "SUCCESS",
    "FAILED",
    "PENDING"
]

print("Starting Payment Producer...\n")

while True:

    payment_data = {
        "payment_id": random.randint(10000, 99999),
        "order_id": random.randint(1000, 9999),
        "customer_id": random.randint(1, 500),
        "payment_method": random.choice(payment_methods),
        "payment_amount": round(random.uniform(500, 50000), 2),
        "payment_status": random.choice(payment_status),
        "payment_timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    }

    producer.send('payments_topic', value=payment_data)

    print(f"Payment Sent: {payment_data}")

    time.sleep(55)