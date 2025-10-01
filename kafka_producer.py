# kafka_producer.py
import json
import time
import random
from kafka import KafkaProducer
from datetime import datetime, date
import os

BROKER = os.environ.get("KAFKA_BROKER","localhost:9092")
TOPIC = os.environ.get("KAFKA_TOPIC","payments")

producer = KafkaProducer(
    bootstrap_servers=[BROKER],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

sample_customers = ['599000','12345','CUST01','CUST02']
def generate_payment(i):
    cust = random.choice(sample_customers)
    deposit_ref = f"DB{random.randint(100,999)}-{i}"
    dt = datetime.now().isoformat()
    return {
        "event_id": f"evt-{int(time.time()*1000)}-{i}",
        "customer_number": cust,
        "deposit_ref": deposit_ref,
        "deposit_date": dt,
        "tot_payment": round(random.uniform(10,5000),2),
        "bank_amt": round(random.uniform(10,5000),2),
        "source": "simulator"
    }

if __name__ == "__main__":
    print("Producing payment events to", BROKER, "topic:", TOPIC)
    i = 0
    try:
        while True:
            ev = generate_payment(i)
            producer.send(TOPIC, ev)
            producer.flush()
            print("sent", ev)
            time.sleep(0.5)  # adjust speed for demo
            i += 1
    except KeyboardInterrupt:
        print("Stopped producer")
