import ollama

MODEL = "tev1:0.8b"
GRADE = {
    "type": "choice",
    "instructions": "Какой грейд у специалиста, которого ищут в вакансии?",
    "criteria": {
        "junior": "начинающий специалист, опыт до 1 года",
        "middle": "самостоятельный специалист, опыт от 1 до 3 лет",
        "senior": "опытный специалист, опыт от 3 лет, архитектура и наставничество",
        "lead": "руководит командой разработки",
    },
}
WORK_FORMAT = {
    "type": "choice",
    "instructions": "Какой формат работы указан в вакансии?",
    "criteria": {
        "офис": "работа в офисе",
        "гибрид": "часть дней в офисе, часть удалённо",
        "удалённо": "полностью удалённая работа",
        "не указано": "формат работы в тексте не указан",
    },
}


def vacancy_text(vacancy: dict) -> str:
    return f"{vacancy['name']}\n\n{vacancy['description']}"


def ask(model: str, text: str, questions: dict) -> dict:
    return ollama.systemone(model=model, state=text, questions=questions).answers
