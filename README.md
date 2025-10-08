0) **Prerequisites (install once)**
    1. Docker Desktop (Windows) – https://www.docker.com/
    2. MongoDB Compass – GUI to browse the database - https://www.mongodb.com/try/download/compass

1) **Environment File**
    1. In terminal : Copy-Item .env.example .env

2) **Start the stack**
 
 # Build and run containers (MongoDB, Kafka, Kafka-UI, API, etc.)
    1. in terminal:   docker compose up -d --build
 
# See containers
    docker ps

- **Kafka UI** will be on http://localhost:8081
- **API** runs on http://localhost:3000.
    It wont give you anything at this point as it is not setup as a endpoint - check for endpoints in index.js
    http://localhost:3000/customer   - should work
    http://localhost:3000/products   - should work

3. **Verifying initial State**
    1. http://localhost:3000/health - You should see { ok: true, mongo: true, kafka: true }.
    2. To Browse Data in compass - 
        Open MongoDB Compass → connect with: mongodb://admin:adminpass@localhost:27017/clearvue?authSource=admin

4. **Data Loading Process**
    **IMPORTANT:** The data loading process depends on whether this is the first time or a subsequent run.
    
    **Step 1: Convert Excel to JSON**
    1. Put the Excel file into the folder data/:
    2. Convert every sheet → JSON files (written under ops/mongo/init/data/): 
         **terminal** :  docker compose run --rm ingest bash -lc "pip install -q -r ops/ingest/requirements.txt && python ops/ingest/xlsx_to_json.py --file '/work/data/Age Analysis.xlsx'"
        You should see messages like Wrote ops/mongo/init/data/<sheet>.json (NN rows).
    
    **Step 2: Import JSON into MongoDB**
    
    **🟢 FIRST TIME SETUP (Fresh Start):**
    ```bash
    docker compose down -v
    docker compose up -d
    ```
    ✅ **This will work automatically** - MongoDB initialization scripts will run and import all JSON data.
    
    **🟡 SUBSEQUENT RUNS (After Data Already Exists):**
    If you run the above commands again, MongoDB will skip initialization because it detects existing data. In this case, use this PowerShell script to manually import:
    ```powershell
    $files = Get-ChildItem .\ops\mongo\init\data\*.json
    foreach ($f in $files) {
        $coll = [System.IO.Path]::GetFileNameWithoutExtension($f.Name)
        docker exec -i mongo mongoimport `
        --username admin --password adminpass --authenticationDatabase admin `
        --db clearvue --collection $coll --drop `
        --file "/docker-entrypoint-initdb.d/data/$($f.Name)" --jsonArray
    }
    ```
    
    **Why this happens:** MongoDB initialization scripts only run on the first startup when the database is completely empty. The `-v` flag in `docker compose down -v` removes volumes for a truly clean start.

5. Using the API Examples
    Invoke-RestMethod "http://localhost:3000/customer?limit=5"
    Invoke-RestMethod "http://localhost:3000/products?limit=5"

## Payment Processing with Kafka

### Payment Consumer

The payment consumer is a Python service that processes payment events from a Kafka topic named `payments`.

#### Installing Dependencies

The payment consumer requires kafka-python. Install it by running:
```bash
docker compose run --rm ingest bash -lc "pip install -q -r ops/ingest/requirements.txt"
```

#### Running the Payment Consumer

To start consuming payment messages from Kafka:
```bash
docker compose run --rm ingest python src/services/payment_consumer.py
```

Or if you prefer to run it from your host machine (with Python and kafka-python installed):
```bash
python src/services/payment_consumer.py
```

#### Configuration

The consumer can be configured using environment variables:
- `KAFKA_BOOTSTRAP_SERVERS` - Kafka server address (default: localhost:9092)
- `KAFKA_PAYMENT_TOPIC` - Topic name to consume from (default: payments)
- `KAFKA_CONSUMER_GROUP` - Consumer group ID (default: payment-consumer-group)

#### Testing the Payment Consumer

1. Start the payment consumer in one terminal:
   ```bash
   docker compose run --rm ingest python src/services/payment_consumer.py
   ```

2. In another terminal, publish a test payment message using the API:
   ```powershell
   Invoke-RestMethod -Method Post -ContentType 'application/json' `
   -Uri http://localhost:3000/payments `
   -Body '{"payment_id":"PAY-001","customer_id":"CUST-123","amount":250.00,"currency":"USD","status":"completed","timestamp":"2025-10-08T13:00:00Z"}'
   ```

3. You should see the consumer process the payment and log the details.

**Stopping the Consumer:** Press `Ctrl+C` to gracefully stop the consumer.

### Payment Producer (Reference)

If you need to produce payment messages directly to Kafka (not through the API), here's a Python snippet:

```python
#!/usr/bin/env python3
import json
from kafka import KafkaProducer

# Create a Kafka producer
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    key_serializer=lambda k: k.encode('utf-8') if k else None
)

# Payment data
payment_data = {
    "payment_id": "PAY-002",
    "customer_id": "CUST-456",
    "amount": 500.00,
    "currency": "USD",
    "status": "completed",
    "timestamp": "2025-10-08T14:30:00Z"
}

# Send payment to Kafka
future = producer.send(
    topic='payments',
    key='PAY-002',
    value=payment_data
)

# Wait for confirmation
try:
    record_metadata = future.get(timeout=10)
    print(f"Message sent successfully!")
    print(f"  Topic: {record_metadata.topic}")
    print(f"  Partition: {record_metadata.partition}")
    print(f"  Offset: {record_metadata.offset}")
except Exception as e:
    print(f"Failed to send message: {e}")
finally:
    producer.close()
```

**Usage:** Save this as `payment_producer.py` and run:
```bash
python payment_producer.py
```

Or use it within the Docker environment:
```bash
docker compose run --rm ingest python payment_producer.py
```
