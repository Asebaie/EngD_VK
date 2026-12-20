# ДЗ 6. Пакетная обработка больших данных

Вариант 8: «Программист, разработчик Frontend». Расчёт медианной зарплаты по навыкам, парам и тройкам навыков из ДЗ 3 перенесён на PySpark и таблицы Iceberg по медальонной схеме bronze, silver, gold. Усложнение: таблицы лежат в бакете `hh-lake` локального RustFS из ДЗ 2, каталог — локальный файл SQLite `catalog.db`, доступ к таблицам через PyIceberg, вычисления в локальном PySpark.

| Путь | Что это |
|---|---|
| [`lake.py`](lake.py) | Каталог SQLite со складом `s3://hh-lake/lakehouse`, запись таблицы, сессия Spark |
| [`bronze.py`](bronze.py) | Bronze: все IT-вакансии из CSV, все колонки строками |
| [`silver.py`](silver.py) | Silver: вариант, типы, список навыков, зарплата на руки, проверки качества, партиции по месяцу публикации |
| [`gold.py`](gold.py) | Gold: стеки из 1, 2 и 3 навыков, число вакансий и медиана при заданном пороге вакансий с зарплатой |
| [`hw3check.py`](hw3check.py) | Сравнение топ-10 с ДЗ 3 и метка `hw3` на версии витрины |
| [`versions.py`](versions.py) | История снапшотов витрины и сравнение версии `hw3` с текущей |
| [`logs/`](logs) | Журналы запусков |
| [`ИнжД_лаб6.pdf`](ИнжД_лаб6.pdf) | Отчёт |

## Запуск

Нужны Java 17, [uv](https://docs.astral.sh/uv/), исходный CSV в `~/rustfs-lab/source/it_vacancies_2024.csv` и RustFS из ДЗ 2 в Docker (контейнер `rustfs`, бакет `hh-lake` с результатами ДЗ 3, псевдоним `mc` — `rustfs`). Команды выполняются из папки `hw8`.

```bash
uv venv --python 3.12 .venv && uv pip install --python .venv/bin/python pyspark==4.3.0 "pyiceberg[pyarrow,sql-sqlite,pyiceberg-core]==0.12.0" duckdb==2.0.1
```

```bash
export S3_ENDPOINT=127.0.0.1:9000 AWS_ACCESS_KEY_ID=rustfsadmin AWS_SECRET_ACCESS_KEY=rustfsadmin AWS_DEFAULT_REGION=us-east-1
```

Слои и витрина с порогом 30 вакансий с зарплатой:

```bash
.venv/bin/python -u bronze.py 2>&1 | tee logs/bronze.txt
```

```bash
.venv/bin/python -u silver.py 2>&1 | tee logs/silver.txt
```

```bash
.venv/bin/python -u gold.py 30 2>&1 | tee logs/gold-30.txt
```

Сравнение с ДЗ 3 и метка `hw3`:

```bash
.venv/bin/python -u hw3check.py 2>&1 | tee logs/hw3check.txt
```

Порог 10, новый снапшот, история и сравнение версий:

```bash
.venv/bin/python -u gold.py 10 2>&1 | tee logs/gold-10.txt
```

```bash
.venv/bin/python -u versions.py 2>&1 | tee logs/versions.txt
```

Объекты таблиц в RustFS и каталог:

```bash
mc ls --recursive rustfs/hh-lake/lakehouse/ | tee logs/objects.txt && mc du --depth 2 rustfs/hh-lake/lakehouse/ | tee -a logs/objects.txt
```

```bash
sqlite3 -header -column catalog.db "SELECT table_namespace, table_name, metadata_location FROM iceberg_tables" | tee logs/catalog.txt
```
