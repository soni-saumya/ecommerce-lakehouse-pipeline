from kafka import KafkaProducer
import json
import random
import time
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

shipment_status = [
    "Packed",
    "Shipped",
    "In Transit",
    "Out for Delivery",
    "Delivered"
]

print("Starting Shipment Producer...\n")

while True:

    shipment_data = {
        "shipment_id": random.randint(5000, 9999),
        "order_id": random.randint(1000, 9999),
        "shipment_status": random.choice(shipment_status),
        "delivery_partner": random.choice(["BlueDart", "Delhivery", "Ekart"]),
        "shipment_timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    }

    producer.send('shipments_topic', value=shipment_data)

    print(f"Shipment Sent: {shipment_data}")

    time.sleep(55)