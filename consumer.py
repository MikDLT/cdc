from confluent_kafka import Consumer
import psycopg2
import json

# Kafka Consumer Config
conf = {
    'bootstrap.servers': 'localhost:9092',  # <-- change from 'kafka:9092'
    'group.id': 'python-cdc-consumer',
    'auto.offset.reset': 'earliest'
}
print("Bootstrap servers:", conf['bootstrap.servers'])


consumer = Consumer(conf)
consumer.subscribe(['postgres.school.students'])

# Connect to target DB
target_conn = psycopg2.connect(
    host="localhost",
    port=5433,
    dbname="postgres",
    user="postgres",
    password="postgres"
)
target_cur = target_conn.cursor()

target_cur.execute("""
CREATE TABLE IF NOT EXISTS transformed_students (
    id INT PRIMARY KEY,
    name TEXT,
    age INT
);
""")
target_conn.commit()

print("Listening for CDC events...")

while True:
    msg = consumer.poll(1.0)
    if msg is None or msg.error():
        continue

    try:
        value = json.loads(msg.value().decode("utf-8"))

        payload = value.get("payload", {})
        after = payload.get("after")

        if after:
            id = int(after["id"])
            name = after["name"]
            age = int(after["age"]) * 3

            target_cur.execute(
                "INSERT INTO transformed_students (id, name, age) VALUES (%s, %s, %s) ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, age = EXCLUDED.age;",
                (id, name, age)
            )
            target_conn.commit()
            print(f"Transformed record written: {name}, {age}")
    except Exception as e:
        print(f"Error processing message: {e}")
