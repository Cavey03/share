# kafka_consumer.py
import json
import os
from kafka import KafkaConsumer
from pymongo import MongoClient
from datetime import datetime

BROKER = os.environ.get("KAFKA_BROKER","localhost:9092")
TOPIC = os.environ.get("KAFKA_TOPIC","payments")
MONGO_URI = os.environ.get("MONGO_URI","mongodb://localhost:27017")
DB_NAME = os.environ.get("DB_NAME","clearvue_bi")

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=[BROKER],
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='payments-group'
)

client = MongoClient(MONGO_URI)
db = client[DB_NAME]

for msg in consumer:
    ev = msg.value
    cust = ev.get('customer_number')
    ref = ev.get('deposit_ref')
    if not cust or not ref:
        print("invalid event", ev); continue
    key = f"{cust}:{ref}"
    doc = {
        "_id": key,
        "customer_number": cust,
        "deposit_ref": ref,
        "lines": [{
            "deposit_date": ev.get('deposit_date'),
            "tot_payment": ev.get('tot_payment'),
            "bank_amt": ev.get('bank_amt'),
            "source_event": ev
        }],
        "last_seen": datetime.utcnow().isoformat()
    }
    # Upsert: append to lines if exists
    db.payments.update_one({"_id": key}, {"$set": doc}, upsert=True)
    print("upserted", key)
