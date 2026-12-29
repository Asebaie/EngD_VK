# ДЗ 9. Обработка графовых данных

Вариант 8: «Программист, разработчик Frontend». Граф совместной встречаемости навыков по десяти самым частым парам из ДЗ 3, поиск треугольников в NetworkX и сравнение с десятью самыми частыми тройками.

[Открыть ноутбук в Colab](https://colab.research.google.com/github/Asebaie/EngD_VK/blob/lab-9/skills_graph.ipynb)

| Путь | Что это |
|---|---|
| [`skills_graph.ipynb`](skills_graph.ipynb) | Ноутбук: граф навыков, треугольники, процент восстановленных троек, разбор потерянной тройки и вывод |

## Запуск

Десятки пар и троек записаны в ноутбуке. Навыки всех вакансий для разбора потерянной тройки он читает из ветки [`lab-8`](../../tree/lab-8) на GitHub, поэтому в Colab его достаточно выполнить целиком. Локально нужен [uv](https://docs.astral.sh/uv/), команды выполняются из папки `hw12`.

```bash
uv venv --python 3.12 .venv && uv pip install --python .venv/bin/python networkx==3.7 matplotlib==3.11.2 pandas==3.1.2 pyarrow==27.0.0 nbconvert==7.18.0 ipykernel==7.4.0
```

```bash
.venv/bin/jupyter nbconvert --to notebook --execute --inplace skills_graph.ipynb
```
