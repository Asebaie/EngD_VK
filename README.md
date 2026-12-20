# ДЗ 7. Потоковая обработка больших данных

Вариант 8: «Программист, разработчик Frontend». Потоковый конвейер: 150 вакансий из слоя silver ДЗ 6 по одной идут через Kafka в сервис модели. Модель решений `tev1:0.8b` в Ollama определяет грейд и формат работы, а ответы дописываются в таблицу Iceberg `stream.answers` в каталоге ДЗ 6.

| Путь | Что это |
|---|---|
| [`pipeline.py`](pipeline.py) | Общее: каталог Iceberg ДЗ 6, адрес Kafka, топики, проверка сообщения по схеме |
| [`prepare.py`](prepare.py) | Этап 1: выборка 150 вакансий из silver |
| [`batch.jsonl`](batch.jsonl) | Выборка, источник отправителя |
| [`schemas/`](schemas) | JSON Schema сообщений топиков `vacancies` и `answers` |
| [`model.py`](model.py) | Модель и два вопроса к ней |
| [`models.py`](models.py) | Сравнение моделей `kev:0.8b-q8_0` и `tev1:0.8b` с полями hh.ru |
| [`longtest.py`](longtest.py) | 20 самых длинных вакансий: формат работы по целому тексту и по частям |
| [`producer.py`](producer.py) | Отправитель: вакансии в топик `vacancies` |
| [`decision.py`](decision.py) | Сервис модели, группа `decision-service`: `vacancies` → модель → `answers` |
| [`sink.py`](sink.py) | Приёмник, группа `iceberg-sink`: `answers` → таблица `stream.answers` |
| [`check.py`](check.py) | Проверка потерь и повторов, выгрузка ответов |
| [`answers.csv`](answers.csv) | Ответы модели из таблицы Iceberg |
| [`logs/`](logs) | Журналы запусков |
| [`ИнжД_лаб7.pdf`](ИнжД_лаб7.pdf) | Отчёт |

## Запуск

Нужны Docker, [uv](https://docs.astral.sh/uv/), Ollama 0.35 или новее и всё из ДЗ 6: контейнер `rustfs` и каталог `../hw8/catalog.db` с таблицей `silver.frontend_vacancies`. Команды выполняются из папки `hw10`.

```bash
uv venv --python 3.12 .venv && uv pip install --python .venv/bin/python confluent-kafka==2.16.2 "pyiceberg[pyarrow,sql-sqlite,pyiceberg-core]==0.12.0" ollama==0.6.5 jsonschema==4.26.0
```

Ollama в отдельной вкладке, в памяти не больше одной модели:

```bash
OLLAMA_MAX_LOADED_MODELS=1 OLLAMA_FLASH_ATTENTION=1 OLLAMA_KV_CACHE_TYPE=q8_0 ollama serve
```

```bash
ollama pull tev1:0.8b && ollama pull kev:0.8b-q8_0
```

Переменные для каталога в RustFS:

```bash
export S3_ENDPOINT=127.0.0.1:9000 AWS_ACCESS_KEY_ID=rustfsadmin AWS_SECRET_ACCESS_KEY=rustfsadmin AWS_DEFAULT_REGION=us-east-1
```

Выборка:

```bash
.venv/bin/python -u prepare.py 2>&1 | tee logs/prepare.txt
```

Kafka в одном контейнере и два топика:

```bash
docker run -d --name kafka -p 9092:9092 -e KAFKA_HEAP_OPTS="-Xmx512m -Xms512m" apache/kafka:4.3.1 && sleep 10 && for t in vacancies answers; do docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $t --partitions 1 --replication-factor 1; done && docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe | tee logs/topics.txt
```

Выбор модели и проверка на длинных вакансиях:

```bash
.venv/bin/python -u models.py 2>&1 | tee logs/models.txt
```

```bash
.venv/bin/python -u longtest.py 2>&1 | tee logs/longtest.txt
```

Приёмник в отдельной вкладке, с теми же переменными:

```bash
.venv/bin/python -u sink.py 2>&1 | tee logs/sink.txt
```

Сервис модели в отдельной вкладке:

```bash
.venv/bin/python -u decision.py 2>&1 | tee logs/decision-1.txt
```

Отправка вакансий и лаг. Когда сервис обработает offset 75, команда остановит его через `kill -9`:

```bash
.venv/bin/python -u producer.py 2>&1 | tee logs/producer.txt && docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group decision-service 2>/dev/null | tee logs/lag.txt && until grep -q "^offset 75 " logs/decision-1.txt; do sleep 0.2; done && pkill -9 -f decision.py && echo "сервис модели остановлен: kill -9" | tee -a logs/lag.txt && docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group decision-service 2>/dev/null | tee -a logs/lag.txt
```

Лаг через 2 минуты простоя:

```bash
sleep 120 && docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group decision-service 2>/dev/null | tee -a logs/lag.txt
```

Перезапуск сервиса модели в его вкладке:

```bash
.venv/bin/python -u decision.py 2>&1 | tee logs/decision-2.txt
```

Лаг после перезапуска и после последней вакансии:

```bash
sleep 5 && docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group decision-service 2>/dev/null | tee -a logs/lag.txt && until grep -q "^offset 149 " logs/decision-2.txt; do sleep 1; done && sleep 6 && docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups 2>/dev/null | tee -a logs/lag.txt
```

Сервис модели и приёмник останавливаются по Ctrl+C. Проверка таблицы и выгрузка ответов:

```bash
.venv/bin/python -u check.py 2>&1 | tee logs/check.txt
```
