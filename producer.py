import json
import time
import random
from kafka import KafkaProducer

# Configuration
BOOTSTRAP_SERVERS = ['localhost:9092']
TOPIC_NAME = 'weather-readings'

def create_producer():
    try:
        producer = KafkaProducer(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        print(f"Connected to Kafka at {BOOTSTRAP_SERVERS}")
        return producer
    except Exception as e:
        print(f"Failed to connect to Kafka: {e}")
        return None

def generate_weather_data():
    return {
        'sensor_id': 'sensor-1',
        'temperature': round(random.uniform(20.0, 30.0), 2),
        'timestamp': time.time()
    }

def main():
    producer = create_producer()
    if not producer:
        return

    print(f"Starting to send data to topic '{TOPIC_NAME}'...")
    
    try:
        while True:
            data = generate_weather_data()
            producer.send(TOPIC_NAME, data)
            print(f"Sent: {data}")
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("\nStopping producer...")
    finally:
        producer.close()

if __name__ == '__main__':
    main()
