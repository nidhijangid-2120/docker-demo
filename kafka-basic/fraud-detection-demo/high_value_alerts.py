from kafka import KafkaConsumer
import json
def listen_to_high_value_alerts():
    print("=== Fraud Alert System ===")
    print("======================================================")
    print("Waiting for high value streaming data...")
    print("======================================================\n")
    # Listen to kafka:9092
    consumer = KafkaConsumer(
    'high_value_alerts',
    bootstrap_servers=['kafka:9092'],
    auto_offset_reset='latest',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )
    for message in consumer:
        alert_data = message.value
        name = alert_data.get('name')
        user_id = alert_data.get('userId')
        amount = alert_data.get('amount')
        print("\n[CRITICAL ALERT] Transaction above 5000 is detected!")
        print(f"Message : The Transaction amount for this user exceeds $5000.")
        print(f"Name : {name}")
        print(f"User ID : {user_id}")
        print(f"Amount : {amount:,.2f}")
        print("-"*50)
            
if __name__ == "__main__":
    listen_to_high_value_alerts()