import json
import os
from datetime import datetime
from pathlib import Path

from jsonschema import validate
from pyiceberg.catalog.sql import SqlCatalog

HERE = Path(__file__).parent
CATALOG_DB = HERE.parent / "hw8" / "catalog.db"
WAREHOUSE = "s3://hh-lake/lakehouse"
SILVER = "silver.frontend_vacancies"
ANSWERS_TABLE = "stream.answers"
BATCH = HERE / "batch.jsonl"
BOOTSTRAP = "localhost:9092"
VACANCIES = "vacancies"
ANSWERS = "answers"
SCHEMAS = {topic: json.loads((HERE / "schemas" / f"{topic}.json").read_text()) for topic in (VACANCIES, ANSWERS)}


def catalog() -> SqlCatalog:
    return SqlCatalog(
        "lakehouse",
        uri=f"sqlite:///{CATALOG_DB}",
        warehouse=WAREHOUSE,
        **{"s3.endpoint": f"http://{os.environ['S3_ENDPOINT']}", "s3.region": os.environ["AWS_DEFAULT_REGION"]},
    )


def encode(topic: str, message: dict) -> bytes:
    validate(message, SCHEMAS[topic])
    return json.dumps(message, ensure_ascii=False).encode()


def read_batch() -> list[dict]:
    return [json.loads(line) for line in BATCH.read_text().splitlines()]


def now() -> str:
    return datetime.now().isoformat(timespec="seconds")
