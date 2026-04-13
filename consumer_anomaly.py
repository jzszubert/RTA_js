from kafka import KafkaConsumer
import json
import time

consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='broker:9092',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)
user_transactions = {}

for message in consumer:
    data = message.value
    user_id = data.get("user_id")
    current_time = time.time()
    if user_id not in user_transactions:
        user_transactions[user_id] = []
    user_transactions[user_id].append(current_time)
    user_transactions[user_id] = [
        t for t in user_transactions[user_id]
        if current_time - t <= 60
    ]

    if len(user_transactions[user_id]) >3:
        print(f"User {user_id} made over 3 transactions in 60 seconds")
        
