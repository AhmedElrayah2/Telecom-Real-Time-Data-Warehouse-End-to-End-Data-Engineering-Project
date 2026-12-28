import json
import random
import time
import uuid
from datetime import datetime, timedelta
from kafka import KafkaProducer

# 1. إعدادات Kafka
KAFKA_BOOTSTRAP_SERVERS = ["localhost:9094"]
TOPIC_NAME = "cdr_topic"

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8"),
)

# 2. نفس البيانات الموجودة تماماً في ملفات dim_*.csv
CUSTOMERS = [f"CUST_{i:04d}" for i in range(1, 21)]

TOWERS = [
    {"tower_id": "TWR_001", "region": "Khartoum"},
    {"tower_id": "TWR_002", "region": "Omdurman"},
    {"tower_id": "TWR_003", "region": "Bahri"},
    {"tower_id": "TWR_004", "region": "Atbara"},
    {"tower_id": "TWR_005", "region": "Port Sudan"},
    {"tower_id": "TWR_006", "region": "Kassala"},
    {"tower_id": "TWR_007", "region": "Wad Madani"},
    {"tower_id": "TWR_008", "region": "El Obeid"},
    {"tower_id": "TWR_009", "region": "Dongola"},
    {"tower_id": "TWR_010", "region": "Shendi"},
]

CALL_TYPES = ["Voice", "SMS", "Data", "Roaming"]

RATE_PER_SEC = {
    "Voice": 0.0050,
    "SMS": 0.0500, # سعر ثابت للرسالة
    "Data": 0.0020,
    "Roaming": 0.0250,
}

def generate_call_event():
    customer_id = random.choice(CUSTOMERS)
    tower = random.choice(TOWERS)
    call_type = random.choices(CALL_TYPES, weights=[50, 20, 20, 10])[0]

    start_time = datetime.now()
    if call_type == "SMS":
        duration = 1.00
        cost = round(RATE_PER_SEC["SMS"], 4)
    else:
        duration = float(random.randint(15, 900))
        cost = round(duration * RATE_PER_SEC[call_type], 4)

    end_time = start_time + timedelta(seconds=int(duration))

    return {
        "call_id": f"CALL_{uuid.uuid4().hex[:10].upper()}",
        "customer_id": customer_id,
        "tower_id": tower["tower_id"],
        "region": tower["region"],
        "call_type": call_type,
        "event_time": start_time.strftime("%Y-%m-%d %H:%M:%S"),
        "start_time": start_time.strftime("%Y-%m-%d %H:%M:%S"),
        "end_time": end_time.strftime("%Y-%m-%d %H:%M:%S"),
        "duration": duration,
        "cost": cost,
    }

def main():
    print(f"بدء إرسال بيانات المكالمات إلى Topic: {TOPIC_NAME} ...")
    try:
        while True:
            event = generate_call_event()
            # نستخدم customer_id كـ key لضمان ترتيب مكالمات نفس العميل في نفس الـ Partition
            producer.send(TOPIC_NAME, key=event["customer_id"], value=event)
            print("تم الإرسال:", event)
            time.sleep(1) # رسالة واحدة كل ثانية (غيّرها حسب رغبتك)
    except KeyboardInterrupt:
        print("\nتم إيقاف الـ Producer.")
    finally:
        producer.flush()
        producer.close()

if __name__ == "__main__":
    main()
