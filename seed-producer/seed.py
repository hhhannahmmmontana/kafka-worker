import json
import random
import time
import uuid
import string
from datetime import datetime, timezone
from confluent_kafka import Producer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "tasks"
STR_SYMBOLS = string.ascii_letters + string.digits
DELAY_SECONDS = 2

def delivery_callback(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(
            f"Produced to {msg.topic()} [partition {msg.partition()}] "
            f"@ offset {msg.offset()}"
        )


def generate_task():
    return {
        "eventId": str(uuid.uuid4()),
        "name": "".join(random.choices(STR_SYMBOLS, k=random.randint(5, 10))),
        "duration": random.randint(1, 10000)
    }


def main():
    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})

    try:
        while True:
            task = generate_task()
            key = str(task["eventId"]).encode("utf-8")
            value = json.dumps(task).encode("utf-8")

            producer.produce(
                topic=TOPIC,
                key=key,
                value=value,
                callback=delivery_callback,
            )
            producer.poll(0)
            time.sleep(DELAY_SECONDS)
    except KeyboardInterrupt:
        print("\nStopping producer...")
    finally:
        producer.flush()


if __name__ == "__main__":
    main()
