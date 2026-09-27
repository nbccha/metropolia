import json
import math
import os
import time
from datetime import datetime

import psycopg2
from psycopg2.extras import Json

from kafka import KafkaConsumer, TopicPartition
from kafka.errors import KafkaError
from kafka.structs import OffsetAndMetadata


BROKER = os.environ["KAFKA_BROKER"]
TOPIC = os.environ["KAFKA_TOPIC"]
GROUP_ID = os.environ["KAFKA_GROUP_ID"]

REQUIRED_COLUMNS = {
    "ID",
    "Start_Time",
    "Zone_ID",
    "Severity",
    "Weather_Macro",
    "Road_Condition",
    "Temperature(F)",
    "Visibility(mi)",
    "Wind_Speed(mph)",
    "Road_Hazard_Feature_Count",
    "Risk_Label",
}


class InvalidMessage(ValueError):
    pass


def connect_database():
    return psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=int(os.environ["POSTGRES_PORT"]),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=5,
        application_name="metropolia_manual_consumer",
        options="-c statement_timeout=15000 -c lock_timeout=5000",
    )


def connect_kafka():
    for attempt in range(1, 13):
        try:
            return KafkaConsumer(
                TOPIC,
                bootstrap_servers=BROKER,
                group_id=GROUP_ID,
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                allow_auto_create_topics=False,
                max_poll_records=1,
                max_poll_interval_ms=300000,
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


def reject_json_constant(value):
    raise InvalidMessage(f"JSON constant tidak valid: {value}")


def decode_message(raw):
    if raw is None:
        raise InvalidMessage("Message kosong/tombstone")

    try:
        message = json.loads(
            raw,
            parse_constant=reject_json_constant,
        )
    except (ValueError, UnicodeError, RecursionError) as error:
        raise InvalidMessage("Message bukan JSON UTF-8 valid") from error

    if not isinstance(message, dict):
        raise InvalidMessage("Envelope harus berupa object")

    if (
        type(message.get("schema_version")) is not int
        or message["schema_version"] != 1
    ):
        raise InvalidMessage("schema_version harus 1")

    if message.get("source_kind") != "historical_replay":
        raise InvalidMessage("source_kind harus historical_replay")

    row = message.get("data")

    if not isinstance(row, dict):
        raise InvalidMessage("data harus berupa object")

    if not all(isinstance(value, str) for value in row.values()):
        raise InvalidMessage("Field CSV harus berupa string")

    if REQUIRED_COLUMNS - set(row):
        raise InvalidMessage("Kolom prepared dataset tidak lengkap")

    for field in ("dataset_id", "source_file"):
        value = message.get(field)

        if not isinstance(value, str) or not value.strip():
            raise InvalidMessage(f"{field} kosong/tidak valid")

    if not row["ID"].strip():
        raise InvalidMessage("ID kecelakaan kosong")

    # PostgreSQL text/jsonb tidak menerima NUL atau surrogate invalid.
    values = [
        message["dataset_id"],
        message["source_file"],
        *row.keys(),
        *row.values(),
    ]

    for value in values:
        if "\x00" in value:
            raise InvalidMessage("Terdapat karakter NUL")

        try:
            value.encode("utf-8")
        except UnicodeEncodeError as error:
            raise InvalidMessage("Unicode tidak valid") from error

    return message, row


def transform(message, row):
    flags = []

    def number(field, minimum=None, maximum=None, integer=False):
        try:
            value = float(row.get(field, ""))

            if not math.isfinite(value):
                raise ValueError()

            if minimum is not None and value < minimum:
                raise ValueError()

            if maximum is not None and value > maximum:
                raise ValueError()

            if integer and not value.is_integer():
                raise ValueError()

            return int(value) if integer else value

        except (ValueError, OverflowError):
            flags.append(f"{field}:null_or_invalid")
            return None

    try:
        # Mengikuti konvensi wall-clock pada Batch ETL existing.
        event_time = datetime.strptime(
            row["Start_Time"][:19],
            "%Y-%m-%d %H:%M:%S",
        )
    except ValueError as error:
        raise InvalidMessage("Start_Time tidak valid") from error

    temperature_f = number("Temperature(F)", -80, 135)

    result = {
        "dataset_id": message["dataset_id"],
        "accident_id": row["ID"].strip(),
        "event_time_local": event_time,
        "source_start_time": row["Start_Time"],
        "zone_id": row["Zone_ID"].strip() or "UNKNOWN",

        "start_lat": number("Start_Lat", -90, 90),
        "start_lng": number("Start_Lng", -180, 180),
        "severity": number("Severity", 1, 4, integer=True),

        "weather_macro": row["Weather_Macro"].strip() or None,
        "road_condition": row["Road_Condition"].strip() or None,

        "temperature_c": (
            None
            if temperature_f is None
            else (temperature_f - 32) * 5 / 9
        ),

        "visibility_mi": number("Visibility(mi)", 0),
        "wind_speed_mph": number("Wind_Speed(mph)", 0),

        "road_hazard_count": number(
            "Road_Hazard_Feature_Count",
            0,
            12,
            integer=True,
        ),

        "historical_risk_label": (
            row["Risk_Label"].strip() or "Unknown"
        ),
    }

    if result["zone_id"] == "UNKNOWN":
        flags.append("Zone_ID:missing")

    if result["weather_macro"] not in {
        "Clear", "Rain", "Snow", "Fog", "Severe", "Other"
    }:
        flags.append("Weather_Macro:unknown")

    if result["road_condition"] not in {"Basah", "Kering"}:
        flags.append("Road_Condition:unknown")

    result["quality_flags"] = Json(flags)

    return result


def save_message(connection, kafka_message):
    try:
        message, row = decode_message(kafka_message.value)
        transformed = transform(message, row)

        # Raw dan transformed disimpan dalam satu transaksi.
        # Context manager melakukan rollback jika ada error.
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO metropolia_stream.accident_raw (
                        dataset_id,
                        accident_id,
                        source_file,
                        payload
                    )
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (dataset_id, accident_id) DO NOTHING
                    RETURNING accident_id
                    """,
                    (
                        transformed["dataset_id"],
                        transformed["accident_id"],
                        message["source_file"],
                        Json(row),
                    ),
                )

                inserted = cursor.fetchone() is not None

                if not inserted:
                    cursor.execute(
                        """
                        SELECT payload
                        FROM metropolia_stream.accident_raw
                        WHERE dataset_id = %s AND accident_id = %s
                        """,
                        (
                            transformed["dataset_id"],
                            transformed["accident_id"],
                        ),
                    )

                    previous_payload = cursor.fetchone()[0]

                    if previous_payload != row:
                        raise InvalidMessage(
                            "ID sama tetapi payload berbeda; "
                            "gunakan DATASET_ID baru untuk revisi dataset"
                        )

                cursor.execute(
                    """
                    INSERT INTO metropolia_stream.accident_transformed (
                        dataset_id,
                        accident_id,
                        event_time_local,
                        source_start_time,
                        zone_id,
                        start_lat,
                        start_lng,
                        severity,
                        weather_macro,
                        road_condition,
                        temperature_c,
                        visibility_mi,
                        wind_speed_mph,
                        road_hazard_count,
                        historical_risk_label,
                        quality_flags
                    )
                    VALUES (
                        %(dataset_id)s,
                        %(accident_id)s,
                        %(event_time_local)s,
                        %(source_start_time)s,
                        %(zone_id)s,
                        %(start_lat)s,
                        %(start_lng)s,
                        %(severity)s,
                        %(weather_macro)s,
                        %(road_condition)s,
                        %(temperature_c)s,
                        %(visibility_mi)s,
                        %(wind_speed_mph)s,
                        %(road_hazard_count)s,
                        %(historical_risk_label)s,
                        %(quality_flags)s
                    )
                    ON CONFLICT (dataset_id, accident_id) DO NOTHING
                    """,
                    transformed,
                )

        return "inserted" if inserted else "duplicate"

    except InvalidMessage as error:
        # Message invalid dipisahkan, lalu offset boleh di-commit
        # setelah transaksi karantina berhasil.
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO metropolia_stream.rejected_messages (
                        topic,
                        partition_id,
                        kafka_offset,
                        raw_message,
                        reason
                    )
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT DO NOTHING
                    """,
                    (
                        kafka_message.topic,
                        kafka_message.partition,
                        kafka_message.offset,
                        kafka_message.value,
                        str(error),
                    ),
                )

        print(f"[REJECTED] reason={error}", flush=True)
        return "rejected"


def main():
    consumer = connect_kafka()
    connection = None

    try:
        print(f"[CONSUMER-READY] topic={TOPIC}", flush=True)

        while True:
            batches = consumer.poll(
                timeout_ms=1000,
                max_records=1,
            )

            for messages in batches.values():
                for message in messages:
                    # Retry database untuk message yang sama.
                    for attempt in range(1, 4):
                        try:
                            if connection is None or connection.closed:
                                connection = connect_database()

                            outcome = save_message(connection, message)
                            break

                        except (
                            psycopg2.OperationalError,
                            psycopg2.InterfaceError,
                        ) as error:
                            if connection is not None:
                                connection.close()

                            connection = None

                            print(
                                f"[DB-RETRY] attempt={attempt} "
                                f"error={type(error).__name__}",
                                flush=True,
                            )

                            if attempt == 3:
                                raise

                            time.sleep(3)

                    # Hanya dilakukan setelah transaksi PostgreSQL sukses.
                    partition = TopicPartition(
                        message.topic,
                        message.partition,
                    )

                    consumer.commit(
                        offsets={
                            partition: OffsetAndMetadata(
                                message.offset + 1,
                                "",
                                -1,
                            )
                        }
                    )

                    print(
                        f"[ETL-SUCCESS] "
                        f"partition={message.partition} "
                        f"offset={message.offset} "
                        f"outcome={outcome}",
                        flush=True,
                    )

    finally:
        consumer.close(autocommit=False)

        if connection is not None:
            connection.close()


if __name__ == "__main__":
    main()