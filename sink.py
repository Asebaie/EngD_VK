import json

import pyarrow as pa
from confluent_kafka import Consumer, KafkaException

from pipeline import ANSWERS, ANSWERS_TABLE, BOOTSTRAP, catalog

GROUP = "iceberg-sink"
SCHEMA = pa.schema(
    [
        pa.field("vacancy_id", pa.int64(), nullable=False),
        pa.field("grade", pa.string(), nullable=False),
        pa.field("work_format", pa.string(), nullable=False),
        pa.field("model", pa.string(), nullable=False),
        pa.field("answered_at", pa.string(), nullable=False),
    ]
)


def main() -> None:
    lake = catalog()
    lake.create_namespace_if_not_exists(ANSWERS_TABLE.split(".")[0])
    table = lake.create_table_if_not_exists(ANSWERS_TABLE, schema=SCHEMA)
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": GROUP, "auto.offset.reset": "earliest", "enable.auto.commit": False})
    consumer.subscribe([ANSWERS])
    print(f"приёмник {GROUP}: читаю {ANSWERS}, дописываю в {ANSWERS_TABLE}")
    try:
        while True:
            messages = consumer.consume(num_messages=500, timeout=5.0)
            if not messages:
                continue
            for message in messages:
                if message.error():
                    raise KafkaException(message.error())
            table.append(pa.Table.from_pylist([json.loads(message.value()) for message in messages], schema=SCHEMA))
            consumer.commit(asynchronous=False)
            print(f"offset {messages[0].offset()}-{messages[-1].offset()}: дописано {len(messages)}, в таблице {table.scan().count()}")
    except KeyboardInterrupt:
        consumer.close()


if __name__ == "__main__":
    main()
