import time
from collections import Counter

from model import GRADE, WORK_FORMAT, ask, vacancy_text
from pipeline import SILVER, catalog, read_batch

CANDIDATES = ("kev:0.8b-q8_0", "tev1:0.8b")
REMOTE = "Удаленная работа"
GRADES_BY_EXPERIENCE = {
    "Нет опыта": {"junior"},
    "От 1 года до 3 лет": {"junior", "middle"},
    "От 3 до 6 лет": {"middle", "senior", "lead"},
    "Более 6 лет": {"senior", "lead"},
}


def main() -> None:
    vacancies = read_batch()
    ids = {vacancy["vacancy_id"] for vacancy in vacancies}
    hh = {
        row["vacancy_id"]: row
        for row in catalog().load_table(SILVER).scan(selected_fields=("vacancy_id", "schedule", "experience")).to_arrow().to_pylist()
        if row["vacancy_id"] in ids
    }
    remote = sum(hh[vacancy_id]["schedule"] == REMOTE for vacancy_id in ids)
    print(f"{len(vacancies)} вакансий, по hh.ru с графиком «{REMOTE}»: {remote}")
    print("модель | с на вакансию | «удалённо» при удалёнке на hh.ru | грейд согласуется с опытом | грейды | форматы")
    for model in CANDIDATES:
        ask(model, "прогрев", {"grade": GRADE})
        answers, start = {}, time.perf_counter()
        for vacancy in vacancies:
            answers[vacancy["vacancy_id"]] = ask(model, vacancy_text(vacancy), {"grade": GRADE, "work_format": WORK_FORMAT})
        seconds = (time.perf_counter() - start) / len(vacancies)
        remote_hits = sum(a["work_format"].choice == "удалённо" for i, a in answers.items() if hh[i]["schedule"] == REMOTE)
        consistent = sum(a["grade"].choice in GRADES_BY_EXPERIENCE[hh[i]["experience"]] for i, a in answers.items())
        grades = Counter(a["grade"].choice for a in answers.values())
        formats = Counter(a["work_format"].choice for a in answers.values())
        print(f"{model} | {seconds:.2f} | {remote_hits} из {remote} | {consistent} из {len(vacancies)} | {dict(grades)} | {dict(formats)}")


if __name__ == "__main__":
    main()
