import json
import time

from confluent_kafka import Consumer, KafkaException, Producer

from model import GRADE, MODEL, WORK_FORMAT, ask, vacancy_text
from pipeline import ANSWERS, BOOTSTRAP, VACANCIES, encode, now

GROUP = "decision-service"


def main() -> None:
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": GROUP, "auto.offset.reset": "earliest", "enable.auto.commit": False})
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True})
    consumer.subscribe([VACANCIES])
    print(f"сервис {GROUP}: модель {MODEL}, читаю {VACANCIES}, пишу {ANSWERS}")
    processed, start = 0, time.perf_counter()
    try:
        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())
            vacancy = json.loads(message.value())
            answers = ask(MODEL, vacancy_text(vacancy), {"grade": GRADE, "work_format": WORK_FORMAT})
            answer = {
                "vacancy_id": vacancy["vacancy_id"],
                "grade": answers["grade"].choice,
                "work_format": answers["work_format"].choice,
                "model": MODEL,
                "answered_at": now(),
            }
            producer.produce(ANSWERS, key=message.key(), value=encode(ANSWERS, answer))
            producer.flush()
            consumer.commit(message, asynchronous=False)
            processed += 1
            speed = processed / (time.perf_counter() - start) * 60
            print(
                f"offset {message.offset()} | {answer['vacancy_id']} | {answer['grade']} | {answer['work_format']} | {processed} за запуск, {speed:.0f} в минуту"
            )
    except KeyboardInterrupt:
        consumer.close()


if __name__ == "__main__":
    main()
