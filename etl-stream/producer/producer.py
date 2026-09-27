import csv
import json
import os
import time
from pathlib import Path

from kafka import KafkaProducer
from kafka.errors import KafkaError


BROKER = os.environ["KAFKA_BROKER"]
TOPIC = os.environ["KAFKA_TOPIC"]
DATASET_ID = os.environ["DATASET_ID"]

DATA_DIR = Path(os.getenv("DATA_DIR", "/data"))
MAX_EVENTS = int(os.getenv("MAX_EVENTS", "20"))
INTERVAL = float(os.getenv("SEND_INTERVAL_SECONDS", "2"))

REQUIRED_COLUMNS = {
    "ID",
    "Start_Time",
    "Zone_ID",
    "Severity",
    "Weather_Macro",
    "Road_Condition",
}


def connect_kafka():
    for attempt in range(1, 13):
        try:
            return KafkaProducer(
                bootstrap_servers=BROKER,
                enable_idempotence=True,
                acks="all",
                max_in_flight_requests_per_connection=1,
                request_timeout_ms=10000,
                delivery_timeout_ms=30000,
                max_block_ms=10000,
                allow_auto_create_topics=False,
                key_serializer=lambda key: key.encode("utf-8"),
                value_serializer=lambda value: json.dumps(
                    value,
                    ensure_ascii=False,
                    allow_nan=False,
                ).encode("utf-8"),
            )

        except KafkaError as error:
            print(
                f"[KAFKA-RETRY] attempt={attempt} "
                f"error={type(error).__name__}",
                flush=True,
            )

            if attempt == 12:
                raise

            time.sleep(3)


def read_records():
    files = sorted(DATA_DIR.rglob("*.csv"))

    if not files:
        raise FileNotFoundError(
            f"Tidak ada CSV pada {DATA_DIR}. "
            "Periksa volume dataset di docker-compose.yml."
        )

    for csv_file in files:
        print(f"[SOURCE] Membaca {csv_file}", flush=True)

        with csv_file.open(
            "r",
            encoding="utf-8-sig",
            newline="",
        ) as handle:
            reader = csv.DictReader(handle)

            if not reader.fieldnames:
                raise ValueError(f"Header CSV kosong: {csv_file}")

            reader.fieldnames = [
                name.strip() for name in reader.fieldnames
            ]

            if len(set(reader.fieldnames)) != len(reader.fieldnames):
                raise ValueError(f"Header duplikat: {csv_file}")

            missing = REQUIRED_COLUMNS - set(reader.fieldnames)

            if missing:
                raise ValueError(
                    f"{csv_file}: kolom belum sesuai prepared dataset: "
                    f"{sorted(missing)}"
                )

            for row in reader:
                if None in row or any(
                    value is None for value in row.values()
                ):
                    raise ValueError(
                        f"Jumlah kolom tidak sesuai pada {csv_file}"
                    )

                yield csv_file.relative_to(DATA_DIR).as_posix(), row


def main():
    if MAX_EVENTS < 0 or INTERVAL < 0:
        raise ValueError("MAX_EVENTS dan interval harus >= 0")

    producer = connect_kafka()
    sent = 0

    try:
        for source_file, row in read_records():
            if MAX_EVENTS and sent >= MAX_EVENTS:
                break

            message = {
                "schema_version": 1,
                "source_kind": "historical_replay",
                "dataset_id": DATASET_ID,
                "source_file": source_file,
                "data": row,
            }

            zone_key = row["Zone_ID"].strip() or "UNKNOWN"

            # Tunggu acknowledgment broker sebelum melanjutkan.
            result = producer.send(
                TOPIC,
                key=zone_key,
                value=message,
            ).get(timeout=40)

            sent += 1

            print(
                f"[PRODUCED] count={sent} "
                f"id={row['ID']} "
                f"partition={result.partition} "
                f"offset={result.offset}",
                flush=True,
            )

            time.sleep(INTERVAL)

        print(
            f"[REPLAY-FINISHED] total={sent}; historical_replay=true",
            flush=True,
        )

    finally:
        producer.close(timeout=5)


if __name__ == "__main__":
    main()