# Data Flow Explanation

## What is CONNECTOR_config?

`CONNECTOR_config` in `streaming.py` is **NOT the table data**. It's the **configuration** that tells Debezium:
- How to connect to PostgreSQL
- Which tables to monitor
- How to create Kafka topics

## The Actual Data Flow

```
PostgreSQL Tables (customer, accounts, transactions)
    ↓
Debezium Connector (uses CONNECTOR_config to setup)
    ↓
Kafka Topics (banking.public.customer, banking.public.accounts, banking.public.transactions)
    ↓
Kafka Consumer (minio_data.py reads from topics)
    ↓
MinIO Bucket (stores the actual table data)
```

## What CONNECTOR_config Contains

```python
CONNECTOR_config = {
    "name": "postgres_connector",
    "config": {
        "connector.class": "...",
        "database.hostname": "postgres",
        "database.dbname": "banking",
        # ... connection settings
    }
}
```

This is **configuration**, not data!

## What Actually Comes Through Kafka

After the connector is created, Debezium streams **actual table data** through Kafka topics:

```json
{
  "schema": {...},
  "payload": {
    "before": null,
    "after": {
      "id": 1,
      "name": "John Doe",
      "email": "john@example.com"
    },
    "op": "c",  // 'c' = create, 'u' = update, 'd' = delete
    "ts_ms": 1234567890
  }
}
```

This is the **actual table data** that should be stored in MinIO!

