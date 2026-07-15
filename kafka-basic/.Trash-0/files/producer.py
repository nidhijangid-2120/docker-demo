import json
import time
import pandas as pd
from kafka import KafkaProducer

# Initialize Kafka Producer
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

TOPIC_NAME = 'user-registrations'
CSV_FILE_PATH = 'user_table.csv'  # Path to your fraud-detection-demo data

def stream_user_data():
    try:
        # Load the CSV data shown in your JupyterLab
        df = pd.read_csv(CSV_FILE_PATH)
        print(f"Starting stream: Sending {len(df)} records to Kafka...")

        for index, row in df.iterrows():
            # Construct the payload matching your table schema
            payload = {
                "userId": int(row['userId']),
                "name": row['name'],
                "email": row['email'],
                "phone": row['phone'],
                "account_status": row['account_status']
            }
            
            # Send data to Kafka topic
            producer.send(TOPIC_NAME, value=payload)
            print(f" [x] Produced: {payload}")
            
            # Simulate real-time streaming delay (e.g., 1 second per event)
            time.sleep(1)
            
        producer.flush()
        print("All records streamed successfully.")

    except FileNotFoundError:
        print(f"Error: Could not find '{CSV_FILE_PATH}'. Please check the file path.")
    except Exception as e:
        print(f"An error occurred: {e}")

if __name__ == "__main__":
    stream_user_data()