import json
import time
import random
from datetime import datetime, timezone
from kafka import KafkaProducer
from kafka.errors import KafkaError


producer = None
while producer is None:
    try:
        producer = KafkaProducer(
            bootstrap_servers=['kafka:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8')
        )
        print("Úspěšně připojeno k Apache Kafka!")
    except KafkaError:
        print("Čekám na start Apache Kafka...")
        time.sleep(2)


machines = [
    {"id": "CNC-01",   "hall": "Hala A", "topic": "telemetry-hall-a"},
    {"id": "CNC-02",   "hall": "Hala A", "topic": "telemetry-hall-a"},
    {"id": "LIS-01",   "hall": "Hala A", "topic": "telemetry-hall-a"},
    {"id": "ROBOT-01", "hall": "Hala B", "topic": "telemetry-hall-b"},
    {"id": "PECE-01",  "hall": "Hala B", "topic": "telemetry-hall-b"},
]

print("Odesílám data do topiců 'telemetry-hall-a' a 'telemetry-hall-b'...")

tick = 0
while True:
    cycle = tick % 60  

    for m in machines:
        m_id = m["id"]

        
        if m_id == "ROBOT-01" and 35 <= cycle <= 57:
            continue

        
        temp = random.uniform(45.0, 62.0)
        power = random.uniform(10.0, 14.5)
        vibration = random.uniform(1.0, 2.8)
        rpm = random.randint(1200, 2200)
        status = "RUNNING"

        
        if m_id == "PECE-01" and 5 <= cycle <= 12:
            rpm = 0
            power = random.uniform(2.0, 4.0)
            vibration = random.uniform(0.1, 0.4)
            status = "IDLE"
                  
        if m_id == "CNC-01" and 10 <= cycle <= 35:
            
            temp = min(95.0, 65.0 + (cycle - 10) * 2.5) + random.uniform(-0.5, 0.5)
            status = "ERROR" if temp > 85.0 else "WARNING"

        if m_id == "CNC-02" and 20 <= cycle <= 35:
            rpm = random.randint(3600, 4200)
            vibration = random.uniform(5.8, 8.5)
            power = random.uniform(16.5, 21.0)
            status = "ERROR"

        payload = {
            "timestamp": int(datetime.now(timezone.utc).timestamp() * 1000),
            "hall": m["hall"],
            "machine_id": m_id,
            "temperature": round(temp, 2),
            "power_kw": round(power, 2),
            "vibration": round(vibration, 2),
            "rpm": rpm,
            "status": status
        }

        producer.send(m["topic"], key=m_id, value=payload)

    producer.flush()
    tick += 1
    time.sleep(1)