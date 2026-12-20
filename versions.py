from pyspark.sql import functions as F

from hw3check import TAG
from lake import GOLD, catalog, spark

EXAMPLES = 10


def main() -> None:
    table = catalog().load_table(GOLD)
    tags = {ref.snapshot_id: name for name, ref in table.metadata.refs.items()}
    print(f"история снапшотов {GOLD}:")
    print("время UTC | снапшот | родитель | операция | порог | строк | ссылка")
    for snapshot in table.inspect.snapshots().to_pylist():
        summary = dict(snapshot["summary"])
        print(
            f"{snapshot['committed_at']:%Y-%m-%d %H:%M:%S} | {snapshot['snapshot_id']} | {snapshot['parent_id']}"
            f" | {snapshot['operation']} | {summary['min_salaries']} | {summary['total-records']}"
            f" | {tags.get(snapshot['snapshot_id'], '')}"
        )
    session = spark()
    old = session.createDataFrame(table.scan(snapshot_id=table.snapshot_by_name(TAG).snapshot_id).to_arrow())
    new = session.createDataFrame(table.scan().to_arrow())
    both = old.select("skills", "size", "vacancies", "salaries", F.col("median_salary").alias("old")).join(
        new.select("skills", F.col("vacancies").alias("new_vacancies"), F.col("median_salary").alias("new")), "skills", "full"
    )
    print(f"\nверсия {TAG} против текущей:")
    both.groupBy("size").agg(
        F.count("*").alias("stacks"),
        F.count_if(F.col("vacancies") != F.col("new_vacancies")).alias("vacancies_changed"),
        F.count("old").alias(f"median_{TAG}"),
        F.count("new").alias("median_now"),
        F.count_if(F.col("old") == F.col("new")).alias("same_median"),
        F.count_if(F.col("old").isNull() & F.col("new").isNotNull()).alias("new_median"),
    ).orderBy("size").show()
    print(f"стеки, у которых медиана появилась только в новой версии, топ-{EXAMPLES} по числу вакансий:")
    (
        both.filter(F.col("old").isNull() & F.col("new").isNotNull())
        .orderBy(F.desc("vacancies"), "skills")
        .select(F.array_join("skills", " + ").alias("stack"), "vacancies", "salaries", F.round("new").alias("median_now"))
        .show(EXAMPLES, truncate=False)
    )


if __name__ == "__main__":
    main()
