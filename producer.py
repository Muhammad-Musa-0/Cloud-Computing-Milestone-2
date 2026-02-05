from google.cloud import pubsub_v1
import glob
import json
import os
import csv

files = glob.glob("*.json")
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = files[0]

project_id = "cloud-comp-m1"
topic_name = "smartMeterReadings"

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(project_id, topic_name)

print(f"Publishing records to {topic_path}.")

with open("Labels.csv", newline="", encoding="utf-8") as csvfile:
    reader = csv.DictReader(csvfile)

    for i, row in enumerate(reader, 1):
        msg = {
            "ID": int(row["ID"]),
            "profile_name": row["profile_name"],
            "temperature": float(row["temperature"]) if row["temperature"] else None,
            "humidity": float(row["humidity"]) if row["humidity"] else None,
            "pressure": float(row["pressure"]) if row["pressure"] else None,
            "time": int(float(row["time"]))
        }
        
        message = json.dumps(msg).encode("utf-8")
        print(f"Publishing record {i}: {msg}")
        
        try:
            future = publisher.publish(topic_path, message)
            future.result()
        except Exception as e:
            print(f"Failed to publish: {e}")

print("\nAll messages published successfully!")