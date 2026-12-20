import sys

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lake import GOLD, SILVER, catalog, save, spark


def skill_stacks(vacancies: DataFrame, min_salaries: int) -> DataFrame:
    skills = vacancies.select("vacancy_id", "salary", F.explode("skills").alias("skill"))
    a, b, c = skills.alias("a"), skills.alias("b"), skills.alias("c")
    pairs = a.join(b, (F.col("a.vacancy_id") == F.col("b.vacancy_id")) & (F.col("a.skill") < F.col("b.skill")))
    triples = pairs.join(c, (F.col("a.vacancy_id") == F.col("c.vacancy_id")) & (F.col("b.skill") < F.col("c.skill")))
    return (
        a.select("a.salary", F.array("a.skill").alias("skills"))
        .unionByName(pairs.select("a.salary", F.array("a.skill", "b.skill").alias("skills")))
        .unionByName(triples.select("a.salary", F.array("a.skill", "b.skill", "c.skill").alias("skills")))
        .groupBy("skills")
        .agg(F.count("*").alias("vacancies"), F.count("salary").alias("salaries"), F.median("salary").alias("median"))
        .select(
            F.size("skills").alias("size"),
            "skills",
            "vacancies",
            "salaries",
            F.when(F.col("salaries") >= min_salaries, F.col("median")).alias("median_salary"),
        )
    )


def main() -> None:
    min_salaries = int(sys.argv[1])
    session = spark()
    silver = catalog().load_table(SILVER).scan(selected_fields=("vacancy_id", "skills", "salary")).to_arrow()
    stacks = skill_stacks(session.createDataFrame(silver), min_salaries).orderBy("size", F.desc("vacancies"), "skills")
    table = save(GOLD, stacks.toArrow(), min_salaries=str(min_salaries))
    print(f"{GOLD}: медиана при зарплате не менее чем в {min_salaries} вакансиях, снапшот {table.current_snapshot().snapshot_id}")
    stacks.groupBy("size").agg(
        F.count("*").alias("stacks"),
        F.sum("vacancies").alias("vacancies_total"),
        F.count("median_salary").alias("with_median"),
    ).orderBy("size").show()


if __name__ == "__main__":
    main()
