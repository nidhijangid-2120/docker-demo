import json
from kafka import KafkaConsumer

# Initialize Kafka Consumer
consumer = KafkaConsumer(
    'user-registrations',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',  # Start reading from the beginning if no offset exists
    group_id='fraud-detection-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

def analyze_for_fraud(user_data):
    """
    Fraud Detection Logic Engine
    """
    is_suspicious = False
    reasons = []

    # Rule 1: Check account status from the database
    if user_data.get('account_status') == 'under_review':
        is_suspicious = True
        reasons.append("Account status marked as 'under_review'")

    # Rule 2: Basic anomaly check (Example: tracking disposable/anonymous profiles)
    if "test" in user_data.get('email', '').lower():
        is_suspicious = True
        reasons.append("Suspicious string 'test' found in email address")

    # Action Trigger
    if is_suspicious:
        print(f"\n ALERT: Fraud Suspect Detected! ")
        print(f"User ID: {user_data['userId']} | Name: {user_data['name']}")
        print(f"Reasons: {', '.join(reasons)}")
        print("-" * 40)
    else:
        print(f"[-] Record Verified (Safe): User {user_data['userId']} ({user_data['name']})")

if __name__ == "__main__":
    print(" Fraud Detection Consumer is running. Awaiting streaming data...")
    try:
        for message in consumer:
            user_record = message.value
            analyze_for_fraud(user_record)
    except KeyboardInterrupt:
        print("\nConsumer stopped.")