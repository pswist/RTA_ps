from kafka import KafkaConsumer, KafkaProducer
from datetime import datetime
import json, requests

consumer = KafkaConsumer('transactions', bootstrap_servers='broker:9092',
    auto_offset_reset='earliest', group_id='ml-scoring',
    value_deserializer=lambda x: json.loads(x.decode('utf-8')))

alert_producer = KafkaProducer(bootstrap_servers='broker:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8'))

API_URL = "http://localhost:8999/score"

print("Konsument ML uruchomiony...\n")

for message in consumer:
    tx = message.value

    is_electronics = 1 if tx.get('category') == 'elektronika' else 0

    features = {
        "amount":         tx['amount'],
        "is_electronics": is_electronics,
        "tx_per_minute":  5,
        "hour":           datetime.now().hour,
        "tx_per_day":     10,
    }

    try:
        response = requests.post(API_URL, json=features, timeout=2)
        result   = response.json()
    except requests.RequestException as e:
        print(f"API niedostępne: {e}")
        continue

    if 'is_fraud' not in result:
        print(f"Nieoczekiwana odpowiedź API: {result}")
        continue

    if result['is_fraud']:
        alert = {
            **tx,
            'fraud_probability': result['fraud_probability'],
            'alert_source': 'ml_model'
        }
        alert_producer.send('alerts', value=alert)
        print(
            f"ALERT FRAUD [{result['fraud_probability']:.0%}] "
            f"{tx['tx_id']} | {tx['amount']:.2f} PLN | {tx['store']}"
        )

alert_producer.flush()
