from collections import Counter

from pyarrow import csv

from pipeline import ANSWERS_TABLE, HERE, catalog, read_batch

EXPORT = HERE / "answers.csv"


def main() -> None:
    answers = catalog().load_table(ANSWERS_TABLE).scan().to_arrow().sort_by("answered_at")
    ids = Counter(answers["vacancy_id"].to_pylist())
    sent = {vacancy["vacancy_id"] for vacancy in read_batch()}
    print(f"{ANSWERS_TABLE}: строк {answers.num_rows}, разных vacancy_id {len(ids)}, отправлено вакансий {len(sent)}")
    print(f"потеряно: {sorted(sent - ids.keys())}")
    print(f"записано дважды: {sorted(vacancy_id for vacancy_id, count in ids.items() if count > 1)}")
    print("ответов по минутам:", dict(sorted(Counter(moment[:16] for moment in answers["answered_at"].to_pylist()).items())))
    print("грейд:", dict(Counter(answers["grade"].to_pylist()).most_common()))
    print("формат работы:", dict(Counter(answers["work_format"].to_pylist()).most_common()))
    csv.write_csv(answers, EXPORT)
    print(f"выгружено в {EXPORT.name}: {answers.num_rows} строк, колонки {', '.join(answers.column_names)}")


if __name__ == "__main__":
    main()
