import os
import json
import time
import pandas as pd
from confluent_kafka import Producer

BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPIC = os.getenv("TRADE_TOPIC", "trade-data")
CSV_PATH = os.getenv("CSV_PATH", "../trades_data.csv")


def delivery_report(err, msg):
    if err is not None:
        print(f"❌ Delivery failed for record {msg.key()}: {err}")
    else:
        print(f"✅ Record produced to {msg.topic()} partition [{msg.partition()}] @ offset {msg.offset()}")


def main():
    print(f"Using broker: {BROKER}, topic: {TOPIC}, csv: {CSV_PATH}")
    df = pd.read_csv(CSV_PATH)

    p = Producer({"bootstrap.servers": BROKER})

    for idx, row in df.iterrows():
        payload = row.to_dict()
        # Convert timestamps to string if needed
        if "block_time" in payload:
            payload["block_time"] = str(payload["block_time"])
        if "ingested_at" in payload:
            payload["ingested_at"] = str(payload["ingested_at"])

        key = payload.get("token_address", "unknown")
        data = json.dumps(payload)

        p.produce(
            topic=TOPIC,
            key=key.encode("utf-8"),
            value=data.encode("utf-8"),
            callback=delivery_report,
        )
        p.poll(0)

        # small delay to simulate streaming instead of bulk flood
        time.sleep(0.01)

    p.flush()
    print("✅ Finished publishing all trades.")


if __name__ == "__main__":
    main()
