from pathlib import Path

import pyarrow as pa
from pyarrow import csv

from lake import BRONZE, save

SOURCE = Path.home() / "rustfs-lab/source/it_vacancies_2024.csv"


def main() -> None:
    columns = SOURCE.open(encoding="utf-8").readline().rstrip("\n").split(",")
    data = csv.read_csv(SOURCE, convert_options=csv.ConvertOptions(column_types=dict.fromkeys(columns, pa.string())))
    table = save(BRONZE, data)
    files = table.inspect.files()
    print(f"{SOURCE.name} -> {BRONZE}: строк {table.scan().count()}, колонок {len(table.schema().fields)}")
    print("типы колонок:", sorted({str(field.field_type) for field in table.schema().fields}))
    print(f"снапшот {table.current_snapshot().snapshot_id}, файлов данных {files.num_rows}:")
    for path, size in zip(files["file_path"].to_pylist(), files["file_size_in_bytes"].to_pylist()):
        print(f"  {path}  {size / 2**20:.0f} МБ")


if __name__ == "__main__":
    main()
