from pyiceberg.transforms import MonthTransform
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from lake import BRONZE, SILVER, catalog, save, spark

ROLE = "Программист, разработчик"
FRONTEND = "frontend|front-end|front end|фронтенд"
NET_SHARE = 0.87
SALARY_MIN, SALARY_MAX = 10_000, 2_000_000
TEXT = ["name", "description", "area", "employer_name", "experience", "schedule", "employment", "currency", "url"]
COLUMNS = ("vacancy_id", "published_at", "snapshot_date", "role", "salary_from", "salary_to", "gross", "key_skills", *TEXT)


def frontend(bronze: DataFrame) -> DataFrame:
    return bronze.filter((F.col("role") == ROLE) & F.lower("name").rlike(FRONTEND))


def skills(key_skills: Column) -> Column:
    return F.array_sort(F.array_distinct(F.filter(F.transform(F.split(key_skills, ";"), lambda s: F.trim(s)), lambda s: s != "")))


def typed(df: DataFrame) -> DataFrame:
    gross = F.col("gross").try_cast("boolean")
    net = F.when(gross, NET_SHARE).otherwise(1.0)
    salary_from = F.col("salary_from").try_cast("double") * net
    salary_to = F.col("salary_to").try_cast("double") * net
    return df.select(
        F.col("vacancy_id").try_cast("long").alias("vacancy_id"),
        F.col("published_at").try_cast("date").alias("published_at"),
        F.col("snapshot_date").try_cast("date").alias("snapshot_date"),
        *(F.nullif(F.col(column), F.lit("")).alias(column) for column in TEXT),
        salary_from.alias("salary_from"),
        salary_to.alias("salary_to"),
        gross.alias("gross"),
        "key_skills",
        skills(F.col("key_skills")).alias("skills"),
        F.when(F.col("currency") == "RUR", F.coalesce((salary_from + salary_to) / 2, salary_from, salary_to)).alias("salary"),
    )


def checked(df: DataFrame) -> DataFrame:
    df = df.withColumn("copies", F.count("*").over(Window.partitionBy("vacancy_id")))
    last_snapshot = df.agg(F.max("snapshot_date")).first()[0]
    # Обязательные поля: id и дата публикации. Без id вакансию нельзя отличить от дублей и связать
    # с источником, без даты её не положить в партицию по месяцу. Ловит битые строки CSV и значения,
    # которые try_cast не смог привести к числу или дате.
    missing = F.col("vacancy_id").isNull() | F.col("published_at").isNull()
    # Дата публикации не из будущего, то есть не позже последнего дня сбора (наибольший snapshot_date).
    # snapshot_date своей строки для сравнения не подходит: hh.ru обновляет published_at при поднятии
    # вакансии, и у части вакансий она позже дня, когда вакансия попала в выгрузку. Ловит испорченные
    # даты: такая вакансия попала бы в ещё не наступивший месяц.
    future = F.col("published_at") > F.lit(last_snapshot)
    # Повтор vacancy_id. Одна вакансия, выгруженная дважды, дважды вошла бы в число вакансий стека
    # и сдвинула медиану. Оставляю одну копию.
    repeated = F.col("copies") > 1
    # Зарплата на руки от 10 000 до 2 000 000 рублей в месяц. Меньше — опечатки и почасовые ставки
    # (в данных есть «от 90 рублей»), больше — годовые суммы или лишний ноль. Такая зарплата исказила бы
    # медиану, поэтому обнуляю её, а вакансию оставляю: её навыки по-прежнему считаются.
    out_of_range = F.col("salary").isNotNull() & ~F.col("salary").between(SALARY_MIN, SALARY_MAX)
    # Вилка «от» не больше «до». Если «от» больше, поля перепутаны или одно из них с опечаткой,
    # и середина вилки ничего не значит. Зарплату такой вакансии обнуляю.
    reversed_range = F.col("salary_from") > F.col("salary_to")
    # Корректность навыков: в списке нет пустых строк, пробелов по краям и повторов, он отсортирован,
    # и если в исходной строке key_skills были навыки, список не пуст. Ловит ошибку разбора строки,
    # из-за которой один навык стал бы двумя разными ключами стека или навыки вакансии потерялись бы.
    broken_skills = (
        F.exists("skills", lambda s: (s == "") | (s != F.trim(s)))
        | (F.size("skills") != F.size(F.array_distinct("skills")))
        | (F.col("skills") != F.array_sort("skills"))
        | ((F.size("skills") == 0) & (F.trim(F.regexp_replace("key_skills", ";", "")) != ""))
    )
    checks = {
        "обязательные поля": (missing, "строка удалена"),
        "дата не из будущего": (future, "строка удалена"),
        "повтор vacancy_id": (repeated, "оставлена одна копия"),
        "зарплата 10 000 - 2 000 000": (out_of_range, "зарплата обнулена"),
        "вилка от <= до": (reversed_range, "зарплата обнулена"),
        "навыки разобраны верно": (broken_skills, "остановка"),
    }
    counts = df.select(*(F.count_if(condition).alias(name) for name, (condition, _) in checks.items())).first()
    print("проверка | нарушений | действие")
    for name, (_, action) in checks.items():
        print(f"{name} | {counts[name]} | {action}")
    if counts["навыки разобраны верно"]:
        raise ValueError("навыки разобраны неверно")
    bad_salary = out_of_range | reversed_range
    return (
        df.filter(~missing & ~future)
        .dropDuplicates(["vacancy_id"])
        .withColumn("salary", F.when(bad_salary, None).otherwise(F.col("salary")))
        .drop("key_skills", "copies")
    )


def main() -> None:
    session = spark()
    bronze = session.createDataFrame(catalog().load_table(BRONZE).scan(selected_fields=COLUMNS).to_arrow())
    variant = typed(frontend(bronze))
    print(f"bronze: {bronze.count()} вакансий, вариант Frontend: {variant.count()}")
    silver = checked(variant)
    table = save(SILVER, silver.toArrow(), ("published_at", MonthTransform(), "published_month"))
    data = table.scan().to_arrow()
    print(f"{SILVER}: строк {data.num_rows}, с зарплатой в рублях на руки {data.num_rows - data['salary'].null_count}")
    print("схема:", ", ".join(f"{field.name} {field.field_type}" for field in table.schema().fields))
    print("партиции по месяцу публикации:")
    for row in sorted(table.inspect.partitions().to_pylist(), key=lambda row: row["partition"]["published_month"]):
        month = row["partition"]["published_month"]
        print(f"  {1970 + month // 12}-{month % 12 + 1:02d}: строк {row['record_count']}, файлов {row['file_count']}")


if __name__ == "__main__":
    main()
