import re
import textwrap
import time

from model import MODEL, WORK_FORMAT, ask, vacancy_text
from pipeline import read_batch

LONGEST = 20
CHUNK_SIZE = 1000
FLEXIBLE = ("гибрид", "удалённо")
EVIDENCE = re.compile(r"удал[её]н\w*|гибрид\w*|офис\w*|remote|hybrid|office", re.IGNORECASE)


def work_format(text: str):
    return ask(MODEL, text, {"work_format": WORK_FORMAT})["work_format"]


def merge(answers: list) -> str:
    flexible = [answer for answer in answers if answer.choice in FLEXIBLE]
    if flexible:
        return max(flexible, key=lambda answer: answer.probabilities[answer.choice]).choice
    if any(answer.choice == "офис" for answer in answers):
        return "офис"
    return "не указано"


def main() -> None:
    vacancies = sorted(read_batch(), key=lambda vacancy: len(vacancy["description"]), reverse=True)[:LONGEST]
    work_format("прогрев")
    print(f"модель {MODEL}, {LONGEST} самых длинных вакансий, части по {CHUNK_SIZE} символов")
    changed = whole_time = chunks_time = 0
    for vacancy in vacancies:
        text = vacancy_text(vacancy)
        start = time.perf_counter()
        whole = work_format(text).choice
        middle = time.perf_counter()
        parts = [work_format(chunk) for chunk in textwrap.wrap(text, CHUNK_SIZE, break_long_words=False)]
        whole_time += middle - start
        chunks_time += time.perf_counter() - middle
        merged = merge(parts)
        changed += whole != merged
        evidence = ", ".join(f"{match.group(0)} {match.start() * 100 // len(text)}" for match in EVIDENCE.finditer(text))
        print(
            f"{vacancy['vacancy_id']}, {len(text)} символов: целый текст {whole}, по частям {merged} | слова о формате (% длины): {evidence}"
        )
        print("  части:", " | ".join(f"{part.choice} {part.probabilities[part.choice]:.2f}" for part in parts))
    print(f"\nответ изменился в {changed} из {LONGEST} вакансий")
    print(f"время: целый текст {whole_time:.1f} с, по частям {chunks_time:.1f} с, в {chunks_time / whole_time:.1f} раза дольше")


if __name__ == "__main__":
    main()
