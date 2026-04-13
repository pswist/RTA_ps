from kafka import KafkaConsumer
from collections import Counter, defaultdict
import json

consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='broker:9092',
    auto_offset_reset='earliest',
    group_id='count-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

store_counts = Counter()
total_amount = defaultdict(float)
msg_count = 0

for message in consumer:
    data = message.value

    store = data.get("store")
    amount = float(data.get("amount", 0))

    store_counts[store] += 1
    total_amount[store] += amount

    msg_count += 1

    if msg_count % 10 == 0:
        print(f"{'Store':<15} {'Count':<10} {'Total Amount':<15}")

        for s in store_counts:
            print(f"{s:<15} {store_counts[s]:<10} {total_amount[s]:<15.2f}")
