# consumer_vehicles.py
import re

from confluent_kafka import Consumer, KafkaException, TopicPartition, KafkaError
import time

BOOTSTRAP = "localhost:9092"

c = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": "vehicles-group",
    "enable.auto.commit": False,
    "auto.offset.reset": "earliest",
    "partition.assignment.strategy": "cooperative-sticky",
    "max.poll.interval.ms": 300000,
    "session.timeout.ms": 45000,
})

# Regex to follow all vehicle topics
c.subscribe(['^vehicles.*'])

RETRY_BACKOFF = 5
blocked = {}  # {TopicPartition: {"offset": int, "next_retry_at": float, "err": str}}

def process(msg):
    txt = msg.value().decode()

    if txt == 'A#1':
        raise Exception('mofo')

    # Example: fail on first message for vehicle A
    # if msg.topic() == "vehicles.A123" and msg.offset() == 0:
    #     raise RuntimeError("simulated failure")
    print(f"[OK] {msg.topic()} p={msg.partition()} off={msg.offset()} {txt}")

try:
    while True:
        now = time.time()
        # Retry any partitions whose backoff elapsed
        to_resume = [tp for tp, st in blocked.items() if st["next_retry_at"] <= now]
        if to_resume:
            c.resume(to_resume)

        msg = c.poll(0.5)

        if msg is None:
            continue

        if msg.error():
            code = msg.error().code()
            if code in (KafkaError.UNKNOWN_TOPIC_OR_PART, KafkaError._UNKNOWN_TOPIC):
                # No topics match the regex yet. Just wait; producer will create them.
                time.sleep(0.5)
                continue
            if code == KafkaError._PARTITION_EOF:
                continue
            raise KafkaException(msg.error())

        tp = TopicPartition(msg.topic(), msg.partition())

        if tp in blocked and blocked[tp]["offset"] != msg.offset():
            # Only retry the exact failing record when we resume
            continue

        try:
            process(msg)
            c.commit(message=msg, asynchronous=False)
            blocked.pop(tp, None)  # if it was blocked, it's now clear
        except Exception as e:
            # Pause only this vehicle’s topic/partition; others keep flowing
            c.pause([tp])
            c.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))
            blocked[tp] = {"offset": msg.offset(), "next_retry_at": now + RETRY_BACKOFF, "err": str(e)}
            print(f"[BLOCKED] {msg.topic()} off={msg.offset()}: {e} (retry in {RETRY_BACKOFF}s)")

except KeyboardInterrupt:
    pass
finally:
    c.close()
