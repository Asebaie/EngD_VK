# РК 1. Как Spark выполняет расчёт пар навыков из ДЗ 6

Вариант 8: «Программист, разработчик Frontend». Разбор физического плана и графа стадий Spark для расчёта пар навыков из ДЗ 6: число вакансий с обоими навыками и медианная зарплата.

| Путь | Что это |
|---|---|
| [`pairs_plan.ipynb`](pairs_plan.ipynb) | Код расчёта пар из ДЗ 6, физический план до и после выполнения, задания и стадии `toArrow()`, граф стадий и ответы на пять вопросов |
| [Скринкаст](https://drive.google.com/file/d/1UaK641M1XOx9nDU1a_h7t9OR4GNJvpks/view?usp=share_link) | Spark UI с планом и графами, ответы на пять вопросов (Google Диск) |

## Запуск

Нужны Java 17, [uv](https://docs.astral.sh/uv/) и всё из ДЗ 6: контейнер `rustfs` и каталог `../hw8/catalog.db` с таблицей `silver.frontend_vacancies`. Команды выполняются из папки `rk1`.

```bash
uv venv --python 3.12 .venv && uv pip install --python .venv/bin/python pyspark==4.3.0 "pyiceberg[pyarrow,sql-sqlite,pyiceberg-core]==0.12.0" pandas==2.3.3 jupyterlab==4.7.0
```

```bash
export S3_ENDPOINT=127.0.0.1:9000 AWS_ACCESS_KEY_ID=rustfsadmin AWS_SECRET_ACCESS_KEY=rustfsadmin AWS_DEFAULT_REGION=us-east-1 && .venv/bin/jupyter lab pairs_plan.ipynb
```

Пока ядро ноутбука работает, Spark UI открыт по адресу, который печатает первая ячейка, обычно http://127.0.0.1:4040.
