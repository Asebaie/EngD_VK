# ДЗ 8. Интерактивная обработка больших данных

Вариант 8: «Программист, разработчик Frontend». Разбор ответов модели решений `tev1:0.8b` из ДЗ 7 о грейде и формате работы и расчёт экономии вызовов модели на повторных публикациях. Анализ в pandas.

[Открыть ноутбук в Colab](https://colab.research.google.com/github/Asebaie/EngD_VK/blob/lab-8/analysis.ipynb)

| Путь | Что это |
|---|---|
| [`analysis.ipynb`](analysis.ipynb) | Ноутбук: разбор трёх вакансий, проверка гипотезы об удалёнке у senior и junior, качество данных сегмента и экономия вызовов модели |
| [`answers.csv`](answers.csv) | Ответы модели из ДЗ 7, выгрузка таблицы Iceberg `stream.answers` |
| [`silver.parquet`](silver.parquet) | Весь сегмент из ДЗ 6, выгрузка таблицы Iceberg `silver.frontend_vacancies` |
| [`export.py`](export.py) | Выгрузка silver из каталога ДЗ 6 в `silver.parquet` |

## Запуск

Ноутбук читает `answers.csv` и `silver.parquet` из этой ветки на GitHub, поэтому в Colab его достаточно выполнить целиком. Локально нужен [uv](https://docs.astral.sh/uv/), команды выполняются из папки `hw11`.

```bash
uv venv --python 3.12 .venv && uv pip install --python .venv/bin/python pandas==3.1.2 "pyiceberg[pyarrow,sql-sqlite,pyiceberg-core]==0.12.0" nbconvert==7.18.0 ipykernel==7.4.0
```

```bash
.venv/bin/jupyter nbconvert --to notebook --execute --inplace analysis.ipynb
```

Выгрузка silver заново нужна только при изменении таблицы. Для неё нужны контейнер `rustfs` и каталог `../hw8/catalog.db` из ДЗ 6:

```bash
export S3_ENDPOINT=127.0.0.1:9000 AWS_ACCESS_KEY_ID=rustfsadmin AWS_SECRET_ACCESS_KEY=rustfsadmin AWS_DEFAULT_REGION=us-east-1 && .venv/bin/python export.py
```
