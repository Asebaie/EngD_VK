from confluent_kafka import Producer

from pipeline import BOOTSTRAP, VACANCIES, encode, now, read_batch


def main() -> None:
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True})
    vacancies = read_batch()
    for vacancy in vacancies:
        message = {"vacancy_id": vacancy["vacancy_id"], "name": vacancy["name"], "description": vacancy["description"], "sent_at": now()}
        producer.produce(VACANCIES, key=str(vacancy["vacancy_id"]), value=encode(VACANCIES, message))
    producer.flush()
    print(
        f"в топик {VACANCIES} отправлено {len(vacancies)} вакансий, первая {vacancies[0]['vacancy_id']}, последняя {vacancies[-1]['vacancy_id']}"
    )


if __name__ == "__main__":
    main()
