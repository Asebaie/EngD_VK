import os
from pathlib import Path

import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog

HERE = Path(__file__).parent


def main() -> None:
    lake = SqlCatalog(
        "lakehouse",
        uri=f"sqlite:///{HERE.parent / 'hw8' / 'catalog.db'}",
        warehouse="s3://hh-lake/lakehouse",
        **{"s3.endpoint": f"http://{os.environ['S3_ENDPOINT']}", "s3.region": os.environ["AWS_DEFAULT_REGION"]},
    )
    silver = lake.load_table("silver.frontend_vacancies").scan().to_arrow()
    pq.write_table(silver, HERE / "silver.parquet")
    print(f"silver.parquet: {silver.num_rows} вакансий, {silver.num_columns} колонок")


if __name__ == "__main__":
    main()
