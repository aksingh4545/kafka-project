from kafka import KafkaConsumer
import json
import pandas as pd
import os

print("Consumer started...")

def safe_json_deserializer(x):
    try:
        return json.loads(x.decode("utf-8"))
    except:
        return None

consumer = KafkaConsumer(
    "student-performance",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    group_id="student-group-1",
    value_deserializer=safe_json_deserializer
)

output_file = "data/output.csv"

for message in consumer:
    data = message.value
    
    if data is None:
        print("Skipped invalid message")
        continue

    print("Received:", data)

    df = pd.DataFrame([data])

    if not os.path.isfile(output_file):
        df.to_csv(output_file, index=False)
    else:
        df.to_csv(output_file, mode="a", header=False, index=False)
