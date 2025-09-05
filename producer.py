# producer_vehicle.py
from confluent_kafka import Producer, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP = "localhost:9092"

admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
producer = Producer({
    "bootstrap.servers": BOOTSTRAP,
    "enable.idempotence": True,
    "acks": "all",
    "max.in.flight.requests.per.connection": 1,
})

def ensure_topic(topic):
    md = admin.list_topics(timeout=5)
    if topic in md.topics and not md.topics[topic].error:
        return
    # 1 partition, replication-factor 1 for local/dev
    fs = admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])

    try:
        fs[topic].result()  # wait for creation
    except Exception as e:
        # if it already exists or races, ignore topic-exists error
        if "TopicExistsException" not in str(e):
            raise

def send(vehicle_id: str, payload: bytes):
    topic = f"vehicles.{vehicle_id}"
    ensure_topic(topic)

    # One partition per vehicle topic → order guaranteed within the vehicle
    producer.produce(topic, value=payload)  # no key needed
    producer.poll(0)

    print(f'sent {payload}')

if __name__ == "__main__":
    for i in range(1, 6):
        send("A123", f"A#{i}".encode())
        send("B456", f"B#{i}".encode())
    producer.flush()
