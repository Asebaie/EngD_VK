import os

import duckdb
from pyarrow import csv, fs
from pyspark.sql import Window
from pyspark.sql import functions as F

from bronze import SOURCE
from gold import skill_stacks
from lake import GOLD, SILVER, catalog, spark
from silver import NET_SHARE

TOP = 10
TAG = "hw3"
HW3_COUNTS = "hh-lake/results/mapreduce/k{size}.csv"
HW3_VACANCIES = f"""
CREATE TABLE fv AS
SELECT list_sort(list_distinct(list_filter(list_transform(string_split(key_skills, ';'), lambda s: trim(s)), lambda s: s <> ''))) AS skills,
       CASE WHEN currency = 'RUR' THEN coalesce(
           (try_cast(salary_from AS DOUBLE) + try_cast(salary_to AS DOUBLE)) / 2,
           try_cast(salary_from AS DOUBLE), try_cast(salary_to AS DOUBLE)) END AS salary
FROM read_csv('{SOURCE}', header = true, all_varchar = true)
WHERE role = 'Программист, разработчик'
  AND regexp_matches(lower(name), 'frontend|front-end|front end|фронтенд')
"""


def hw3_ranking() -> dict[tuple[int, str], tuple[int, int]]:
    s3 = fs.S3FileSystem(endpoint_override=os.environ["S3_ENDPOINT"], scheme="http")
    return {
        (size, row["skills"]): (place, row["count"])
        for size in (1, 2, 3)
        for place, row in enumerate(csv.read_csv(s3.open_input_stream(HW3_COUNTS.format(size=size))).to_pylist(), start=1)
    }


def main() -> None:
    session = spark()
    lake = catalog()
    table = lake.load_table(GOLD)
    gold = session.createDataFrame(table.scan().to_arrow()).withColumn("stack", F.array_join("skills", " + "))
    silver = session.createDataFrame(lake.load_table(SILVER).scan().to_arrow())
    published = F.coalesce((F.col("salary_from") + F.col("salary_to")) / 2, "salary_from", "salary_to")
    gross_back = published / F.when(F.col("gross"), NET_SHARE).otherwise(1.0)
    hw3_rules = skill_stacks(silver.withColumn("salary", F.when(F.col("currency") == "RUR", gross_back)), 0)
    place = F.row_number().over(Window.partitionBy("size").orderBy(F.desc("vacancies"), "stack"))
    top = (
        gold.withColumn("place", place)
        .filter(F.col("place") <= TOP)
        .join(hw3_rules.select("skills", F.col("median_salary").alias("hw3_rules_median")), "skills")
        .orderBy("size", "place")
        .collect()
    )
    ranking = hw3_ranking()
    con = duckdb.connect()
    con.execute(HW3_VACANCIES)
    same_ranks = same_medians = same_rules = 0
    for row in top:
        if row["place"] == 1:
            print(f"\nтоп-{TOP}, навыков в стеке: {row['size']}")
            print("место ДЗ 6 / ДЗ 3 | стек | вакансий ДЗ 6 / ДЗ 3 | медиана ДЗ 6 / ДЗ 3 | медиана ДЗ 6 по правилам ДЗ 3")
        hw3_place, hw3_count = ranking[(row["size"], row["stack"])]
        hw3_median = con.execute("SELECT median(salary) FROM fv WHERE list_has_all(skills, $1)", [row["skills"]]).fetchone()[0]
        same_ranks += (row["place"], row["vacancies"]) == (hw3_place, hw3_count)
        same_medians += round(row["median_salary"]) == round(hw3_median)
        same_rules += round(row["hw3_rules_median"], 2) == round(hw3_median, 2)
        print(
            f"{row['place']} / {hw3_place} | {row['stack']} | {row['vacancies']} / {hw3_count}"
            f" | {round(row['median_salary'])} / {round(hw3_median)} | {round(row['hw3_rules_median'])}"
        )
    print(f"\nместо и число вакансий совпали с ДЗ 3: {same_ranks} из {len(top)}")
    print(f"медиана совпала с ДЗ 3: {same_medians} из {len(top)}")
    print(f"медиана по правилам ДЗ 3 совпала с ДЗ 3: {same_rules} из {len(top)}")
    table.manage_snapshots().create_tag(table.current_snapshot().snapshot_id, TAG).commit()
    print(f"метка {TAG} -> снапшот {table.snapshot_by_name(TAG).snapshot_id}")


if __name__ == "__main__":
    main()
