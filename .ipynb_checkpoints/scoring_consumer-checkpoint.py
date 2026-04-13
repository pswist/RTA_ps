%%file scoring_consumer.py
from kafka import KafkaConsumer, KafkaProducer
import json

def score_transaction(tx):
    score = 0
    rules = []
    
    # R1: kwota > 3000
    if tx['amount'] > 3000:
        score += 3
        rules.append("R1: High Amount")
        
    # R2: elektronika i kwota > 1500
    if tx['category'] == 'elektronika' and tx['amount'] > 1500:
        score += 2
        rules.append("R2: Expensive Electronics")
        
    # R3: godzina nocna (0-5)
    if tx.get('hour', 0) < 6:
        score += 2
        rules.append("R3: Night Transaction")
        
    return score, rules
# --------------------------------

consumer = KafkaConsumer(
    'transactions', 
    bootstrap_servers='broker:9092',
    auto_offset_reset='earliest', 
    group_id='scoring-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

alert_producer = KafkaProducer(
    bootstrap_servers='broker:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("Scoring uruchomiony. Monitorowanie transakcji...")

for message in consumer:
    tx = message.value
    score, triggered_rules = score_transaction(tx) # Teraz Python już będzie wiedział co to jest!
    
    if score >= 3:
        alert_msg = {
            'original_tx': tx,
            'score': score,
            'rules': triggered_rules,
            'alert_type': 'FRAUD_SUSPICION'
        }
        alert_producer.send('alerts', value=alert_msg)
        print(f"[ALERT] {tx['tx_id']} | Score: {score} | Rules: {triggered_rules}")