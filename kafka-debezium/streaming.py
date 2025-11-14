# now that database is generated, we can start the streaming process

import json # the data is in rdbms format, we need to convert it to json - what is the difference between json and rdbms? 
#son is a lightweight data interchange format, rdbms is a relational database management system. json is key-value pairs.

import requests # to send a httpt request to the server.

#json.dumps() is used to convert a dictionary to a json string.

#requests.post() is used to send a post request to the server.

# we need to send the data to the server.

#BUILD CONNECTOR JSON IN MEMORY - what does that mean? - 
#this means that we will build a json object in memory and then send it to the server.

CONNECTOR_config = {
    "name": "postgres_connector", # is this standard for everytime we convert database data to json? yes, it is.
    "config": {
        # Required: Connector class tells Debezium which connector to use
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        
        # Database connection settings
        "database.hostname": "postgres", #tgres' if connecting from within Docker network, since postgres is running on docker and not in local machine the database host is postgres container 
        "database.port": 5432,
        "database.user": "postgres",
        "database.password": "postgres",
        "database.dbname": "banking",
        
        # Required: Unique name for the database server (used in Kafka topic names)
        "database.server.name": "banking_server",
        
        # Plugin name for logical decoding (must match PostgreSQL configuration)
        "plugin.name": "pgoutput",
        
        # Topic prefix (optional, defaults to database.server.name)
        "topic.prefix": "banking",
        
        # Decimal handling
        "decimal.handling.mode": "double",  # this is to handle the decimal data type in the database.
        
        # Table include list (which tables to monitor)
        "table.include.list": "public.customer,public.accounts,public.transactions",
        
        # Slot name for logical replication
        "slot.name": "debezium_slot",
        
        # Publication name
        "publication.name": "debezium_pub",
        
        # Snapshot mode (initial snapshot of existing data) - this is to tell the connector to take a snapshot of the existing data in the database. what does taking a snapshot of the database mean? - it means that the connector will read all the data from the database and store it in memory. is it a mandatory step while writing code for connection to debezium? yes, it is.
        "snapshot.mode": "initial"
    }
}

# Send request to Debezium Connect
# IMPORTANT: CONNECTOR_config contains CONNECTION SETTINGS/INSTRUCTIONS, NOT the actual table data!
# It's like giving Debezium a "recipe" on how to connect and what to monitor.
# 
# What CONNECTOR_config contains:
# - Connection info: hostname, port, username, password, database name
# - Instructions: which tables to watch, how to start (snapshot mode)
#
# What happens:
# 1. json.dumps(CONNECTOR_config) converts the Python dictionary to a JSON string
#    (HTTP can only send text/strings, not Python objects)
# 2. requests.post() sends this JSON string to Debezium
# 3. Debezium reads the instructions and connects to PostgreSQL
# 4. Debezium starts watching the tables (customer, accounts, transactions)
# 5. When data changes in those tables, Debezium sends the ACTUAL table data to Kafka topics
#
# The ACTUAL table data (like customer records) comes later through Kafka topics,
# NOT through CONNECTOR_config. CONNECTOR_config is just the setup/configuration.

url = "http://localhost:8083/connectors"  # Debezium Connect API endpoint
headers = {"Content-Type": "application/json"}  # Tell server we're sending JSON

# Send CONNECTOR_config (connection settings) to Debezium
# json.dumps() converts Python dict → JSON string (needed for HTTP)
response = requests.post(url, headers=headers, data=json.dumps(CONNECTOR_config))

# After this succeeds, Debezium will:
# 1. Connect to PostgreSQL using the settings in CONNECTOR_config
# 2. Start monitoring the tables (customer, accounts, transactions)
# 3. Stream any changes to Kafka topics (banking.public.customer, etc.)
# 4. The ACTUAL table data will flow through those Kafka topics

#debug/output 
if response.status_code == 201:
    print("Connector created successfully")
elif response.status_code == 409:
    print("Connector already exists")
else:
    print(f"Failed to create connector: {response.status_code} {response.text}")

#all this streamed data is stored in minio-why? 
# kafka holds the streamed data for 7 days, if kafka is restarted or any other issues the data retrieved will be lost. 
# why not directly read from RDBMS ? - live tables from RDBMS are mutable - some rows could be updated deleted etc. 
# minio-storage bucket holds all these historical data in an immutable files which are useful for analytics. 

