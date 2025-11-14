'''
import boto3
from kafka import kafkaConsumer
import json
import pandas as pandas
from datetime import datetime
import os
import load_dotenv
'''

from kafka import KafkaConsumer
from minio import Minio
import io #to handle bytestreams when uploading data ( MinIO accepts binary streams ), 
#hat is bytesreams and binary streams - how does it look like
#Convert JSON string to bytes eg:  b'{"name": "John"}'
import json
from datetime import datetime
from minio.error import S3Error

# Initialize MinIO client
client = Minio(
    endpoint="localhost:9000",  # MinIO server endpoint (host:port)
    access_key="minioadmin",
    secret_key="minioadmin",
    secure=False  # it uses HTTP (not HTTPS)
)
# Minio() creates a connection to the minio server.

# create a bucket
bucket_name = "banking-data" # name of the bucket must be

# Check if bucket already exists, else create
try:
    if not client.bucket_exists(bucket_name):
        client.make_bucket(bucket_name)
        print(f" Bucket '{bucket_name}' created")
    else:
        print(f" Bucket '{bucket_name}' already exists")
except S3Error as e:
    print(f" Error creating bucket: {e}")
    exit(1)

'''
#check if bucket already exists, else create
if not client.bucket_exists(bucket_name):
    client.make_bucket(bucket_name)
    print("Bucket created")
else:
    print("bucket already exists")

# populating data to the bucket
data = json.dumps(CONNECTOR_config)
data_bytes = io.BytesIO(data.encode("utf-8"))

client.put_object(
    bucket_name=bucket_name,
    object_name = "CONNECTOR_config.json", #MinIO requires a filename/key inside the bucket
    data = data_bytes,
    length = len(data_bytes.getvalue()), # what is getvalue()? returns the contents ( all bytes ) stored inside the BytesIO object.
    content_type = "application/json"
)

#checking if the upload is complete 
for obj in client.list_objects(bucket_name):
    print(obj.object_name)
    print("data uploaded successfully")
'''

# Initialize Kafka consumer to read from Debezium topics
# 
# IMPORTANT: Debezium sends data to KAFKA TOPICS (not directly to consumers)
# Flow: Debezium → Kafka Topics → Kafka Consumer → Your Code
#
# Debezium creates topics like: banking.public.customer, banking.public.accounts, banking.public.transactions
# These topics contain change events (INSERT, UPDATE, DELETE) from the database
#
# DATA FORMAT FLOW:
# 1. Debezium creates JSON string: '{"schema": {...}, "payload": {...}}'
# 2. Debezium sends to Kafka → Kafka stores as BYTES: b'{"schema": {...}, ...}'
# 3. Consumer reads from topic → Gets BYTES: b'{"schema": {...}, ...}'
# 4. value_deserializer converts BYTES → Python dict: {"schema": {...}, ...}
#
consumer = KafkaConsumer(
    'banking.public.customer',      # Topic for customer table changes
    'banking.public.accounts',      # Topic for accounts table changes
    'banking.public.transactions',  # Topic for transactions table changes
    bootstrap_servers=['localhost:29092'],  # Kafka broker (use 29092 for host machine access)
    
    # value_deserializer: Converts bytes from Kafka → Python dict
    # Step-by-step what happens:
    #   Input (m):  bytes from Kafka, e.g., b'{"schema": {...}, "payload": {...}}'
    #   Step 1:     m.decode('utf-8') → converts bytes to string: '{"schema": {...}, ...}'
    #   Step 2:     json.loads(...) → parses JSON string to Python dict: {"schema": {...}, ...}
    #   Output:     Python dictionary (now message.value is a dict, not bytes!)
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    
    auto_offset_reset='earliest',  # Start from beginning if no offset exists
    enable_auto_commit=True,  # Automatically commit offsets
    group_id='minio-consumer-group'  # Consumer group ID
)

print("starting to consume messages from Kafka and upload to MinIO...")
print("   Topics: banking.public.customer, banking.public.accounts, banking.public.transactions")
print("   Press Ctrl+C to stop\n")

# Consume messages from Kafka and upload to MinIO
message_count = 0
try:
    for message in consumer:
        try:
            # Get topic name and extract table name
            topic = message.topic  # e.g., "banking.public.customer"
            table_name = topic.split('.')[-1]  # Extract 'customer', 'accounts', or 'transactions'
            
            # Get the message value (Debezium change event)
            # IMPORTANT: message.value is now a Python dict (thanks to value_deserializer!)
            # Before deserializer: message.value would be bytes: b'{"schema": {...}, ...}'
            # After deserializer:  message.value is a dict: {"schema": {...}, "payload": {...}}
            change_event = message.value  # This is a Python dictionary now!
            
            # Create a unique filename with timestamp and offset
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
            offset = message.offset
            object_name = f"{table_name}/{timestamp}_offset_{offset}.json"
            
            # Convert message to JSON string and then to bytes for MinIO upload
            # change_event is a dict → json.dumps() → JSON string → encode() → bytes
            # Step 1: json.dumps(change_event) converts dict → JSON string
            # Step 2: .encode("utf-8") converts string → bytes
            # Step 3: io.BytesIO() wraps bytes in a file-like object for MinIO
            data = json.dumps(change_event, indent=2)  # dict → JSON string
            data_bytes = io.BytesIO(data.encode("utf-8"))  # string → bytes → BytesIO object
            
            # Upload to MinIO
            client.put_object(
                bucket_name=bucket_name,
                object_name=object_name,  # MinIO requires a filename/key inside the bucket
                data=data_bytes,
                length=len(data_bytes.getvalue()),  # getvalue() returns all bytes stored inside the BytesIO object
                content_type="application/json"
            )
            
            message_count += 1
            # Extract operation type from Debezium payload (if available)
            op = change_event.get('payload', {}).get('op', 'unknown')
            print(f"[{message_count}] Uploaded {op} event from '{topic}' → MinIO: {object_name}")
            
        except S3Error as e:
            print(f" MinIO error: {e}")
        except json.JSONDecodeError as e:
            print(f" JSON decode error: {e}")
        except Exception as e:
            print(f"Error processing message: {e}")
            continue

except KeyboardInterrupt:
    print(f"\n  Stopped by user. Processed {message_count} messages total.")
    print(" All messages have been uploaded to MinIO bucket:", bucket_name)
finally:
    consumer.close()
    print(" Kafka consumer closed")
