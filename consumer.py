from kafka import KafkaConsumer
import json
import psycopg2

# Kafka Consumer
consumer = KafkaConsumer(
    'sbdl_kafka_local',
    bootstrap_servers='localhost:9092',
       auto_offset_reset='earliest',
       enable_auto_commit=True,    
       group_id='my-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Listening to Kafka topic... 🚀")

# PostgreSQL Connection
conn = psycopg2.connect(
    host="localhost",
    database="sbdl_db",
    user="postgres",
    password="1234"
)

cursor = conn.cursor()

# Clean function
def clean_data(data):
    if isinstance(data, dict):
        if "newValue" in data:
            return data["newValue"]
        return {k: clean_data(v) for k, v in data.items()}
    elif isinstance(data, list):
        return [clean_data(i) for i in data]
    return data

# Consume + Insert
for message in consumer:
    raw_data = message.value
    cleaned_data = clean_data(raw_data)

    print("Cleaned:", cleaned_data)

    cursor.execute("""
        INSERT INTO contracts (contract_id, contract_start_date, contract_title, data)
        VALUES (%s, %s, %s, %s)
    """, (
        cleaned_data.get("contractIdentifier"),
        cleaned_data.get("contractStartDateTime"),
        str(cleaned_data.get("contractTitle")),
        json.dumps(cleaned_data)
    ))

    conn.commit()