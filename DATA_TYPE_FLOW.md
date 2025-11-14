# Data Type Flow: Step-by-Step

## Complete Flow with Exact Data Types

### Step 1: Debezium Creates Message
**Location:** Debezium (running in Docker)
**Action:** Detects database change, creates JSON object
**Data Type:** Python dict (in Debezium's memory)
```python
{
    "schema": {...},
    "payload": {
        "after": {"id": 1, "name": "John Doe"}
    }
}
```

### Step 2: Debezium Converts to JSON String
**Location:** Debezium
**Action:** Converts dict → JSON string
**Data Type:** `str` (JSON string)
```python
'{"schema": {...}, "payload": {"after": {"id": 1, "name": "John Doe"}}}'
```

### Step 3: Debezium Sends to Kafka Topic
**Location:** Debezium → Kafka Topic (`banking.public.customer`)
**Action:** Sends JSON string to Kafka
**Data Type:** `str` (JSON string) → Kafka converts to `bytes`
**Note:** Kafka **ALWAYS** stores messages as bytes!

### Step 4: Kafka Stores in Topic
**Location:** Kafka Topic (`banking.public.customer`)
**Action:** Kafka stores the message
**Data Type:** `bytes` (binary data, UTF-8 encoded)
```python
b'{"schema": {...}, "payload": {"after": {"id": 1, "name": "John Doe"}}}'
# ↑ Notice the 'b' prefix - this means bytes, not string
```

### Step 5: Consumer Reads from Topic
**Location:** Your code (`minio_data.py`)
**Action:** `KafkaConsumer` reads message from topic
**Data Type:** `bytes` (raw bytes from Kafka)
```python
message.value  # This is bytes: b'{"schema": {...}, ...}'
```

### Step 6: value_deserializer Processes It
**Location:** `value_deserializer=lambda m: json.loads(m.decode('utf-8'))`
**Action:** Converts bytes → dict

#### Step 6a: Input to deserializer
**Data Type:** `bytes`
```python
m = b'{"schema": {...}, "payload": {"after": {"id": 1, "name": "John Doe"}}}'
type(m)  # <class 'bytes'>
```

#### Step 6b: `m.decode('utf-8')`
**Action:** Converts bytes → string
**Data Type:** `str` (JSON string)
```python
m_decoded = m.decode('utf-8')
# Result: '{"schema": {...}, "payload": {"after": {"id": 1, "name": "John Doe"}}}'
type(m_decoded)  # <class 'str'>
```

#### Step 6c: `json.loads(m_decoded)`
**Action:** Parses JSON string → Python dict
**Data Type:** `dict` (Python dictionary)
```python
result = json.loads(m_decoded)
# Result: {"schema": {...}, "payload": {"after": {"id": 1, "name": "John Doe"}}}
type(result)  # <class 'dict'>
```

### Step 7: Your Code Uses the Dict
**Location:** `minio_data.py` line 119
**Action:** You access `message.value` (now a dict!)
**Data Type:** `dict`
```python
change_event = message.value  # This is now a dict!
op = change_event['payload']['op']  # Access like a dictionary
customer_name = change_event['payload']['after']['name']  # "John Doe"
```

### Step 8: Convert Back to JSON for MinIO
**Location:** `minio_data.py` line 131
**Action:** Convert dict → JSON string → bytes for MinIO

#### Step 8a: `json.dumps(change_event)`
**Data Type:** `str` (JSON string)
```python
data = json.dumps(change_event, indent=2)
type(data)  # <class 'str'>
```

#### Step 8b: `data.encode("utf-8")`
**Data Type:** `bytes`
```python
data_bytes = data.encode("utf-8")
type(data_bytes)  # <class 'bytes'>
```

#### Step 8c: `io.BytesIO(data_bytes)`
**Data Type:** `BytesIO` (file-like object)
```python
data_bytes_io = io.BytesIO(data_bytes)
type(data_bytes_io)  # <class '_io.BytesIO'>
```

### Step 9: Upload to MinIO
**Location:** MinIO bucket (`banking-data`)
**Action:** Store the JSON file
**Data Type:** File stored in MinIO (JSON format)

---

## Quick Reference Table

| Step | Location | Data Type | Example |
|------|----------|-----------|---------|
| 1 | Debezium | `dict` | `{"schema": {...}, "payload": {...}}` |
| 2 | Debezium | `str` | `'{"schema": {...}, ...}'` |
| 3 | Debezium → Kafka | `str` → `bytes` | Sending... |
| 4 | Kafka Topic | `bytes` | `b'{"schema": {...}, ...}'` |
| 5 | Consumer reads | `bytes` | `message.value` (bytes) |
| 6a | deserializer input | `bytes` | `m = b'{"schema": {...}, ...}'` |
| 6b | `m.decode('utf-8')` | `str` | `'{"schema": {...}, ...}'` |
| 6c | `json.loads(...)` | `dict` | `{"schema": {...}, ...}` |
| 7 | Your code | `dict` | `change_event['payload']` |
| 8a | `json.dumps(...)` | `str` | `'{"schema": {...}, ...}'` |
| 8b | `.encode("utf-8")` | `bytes` | `b'{"schema": {...}, ...}'` |
| 9 | MinIO | File | JSON file stored |

---

## Key Takeaways

1. **Debezium sends to Kafka TOPICS** (not consumers)
2. **Kafka stores everything as BYTES** (binary data)
3. **value_deserializer converts bytes → dict** for your code to use
4. **UTF-8** is the encoding standard (can represent any character)
5. **You convert back to bytes** when uploading to MinIO

