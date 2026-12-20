import os
from pathlib import Path

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.table import Table
from pyiceberg.transforms import Transform
from pyspark.sql import SparkSession

CATALOG_DB = Path(__file__).parent / "catalog.db"
WAREHOUSE = "s3://hh-lake/lakehouse"
BRONZE = "bronze.vacancies"
SILVER = "silver.frontend_vacancies"
GOLD = "gold.skill_stacks"


def catalog() -> SqlCatalog:
    return SqlCatalog(
        "lakehouse",
        uri=f"sqlite:///{CATALOG_DB}",
        warehouse=WAREHOUSE,
        **{"s3.endpoint": f"http://{os.environ['S3_ENDPOINT']}", "s3.region": os.environ["AWS_DEFAULT_REGION"]},
    )


def save(identifier: str, data: pa.Table, partition: tuple[str, Transform, str] | None = None, **summary: str) -> Table:
    lake = catalog()
    lake.create_namespace_if_not_exists(identifier.split(".")[0])
    if lake.table_exists(identifier):
        table = lake.load_table(identifier)
        table.overwrite(data, snapshot_properties=summary)
        return table
    with lake.create_table_transaction(identifier, schema=data.schema) as transaction:
        if partition:
            with transaction.update_spec() as spec:
                spec.add_field(*partition)
        transaction.append(data, snapshot_properties=summary)
    return lake.load_table(identifier)


def spark() -> SparkSession:
    session = (
        SparkSession.builder.master("local[4]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.memory", "2g")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    return session
