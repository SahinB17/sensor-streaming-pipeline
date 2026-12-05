import os


WINDOWS = {0: (30, 10), 1: (60, 30), 2: (120, 60)}


def window_settings():
    student_id = os.getenv("STUDENT_ID", "").strip()
    if student_id:
        digits = student_id.upper().removeprefix("M")
        if not digits.isascii() or not digits.isdecimal():
            raise ValueError("STUDENT_ID must contain digits, optionally prefixed with M")
        remainder = int(digits) % 3
    else:
        remainder = int(os.getenv("STUDENT_MOD", "0"))
    return WINDOWS[remainder]


def kafka_address():
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def topic_name():
    return os.getenv("KAFKA_TOPIC", "sensor-events")


def database_options():
    return {
        "host": os.getenv("PGHOST", "localhost"),
        "dbname": os.environ["POSTGRES_DB"],
        "user": os.environ["POSTGRES_USER"],
        "password": os.environ["POSTGRES_PASSWORD"],
    }
