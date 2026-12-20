import json

from pipeline import BATCH, SILVER, catalog

SIZE = 150


def main() -> None:
    rows = catalog().load_table(SILVER).scan(selected_fields=("vacancy_id", "published_at", "name", "description")).to_arrow()
    rows = sorted(rows.to_pylist(), key=lambda row: (row["published_at"], row["vacancy_id"]), reverse=True)
    seen, batch = set(), []
    for row in rows:
        if row["description"] not in seen:
            seen.add(row["description"])
            batch.append(row)
    batch = batch[:SIZE]
    skipped = rows.index(batch[-1]) + 1 - SIZE
    BATCH.write_text("".join(json.dumps(row, ensure_ascii=False, default=str) + "\n" for row in batch))
    print(f"{SILVER}: {len(rows)} вакансий, с уникальным описанием {len(seen)}")
    print(f"{BATCH.name}: {len(batch)} вакансий, опубликованы с {batch[-1]['published_at']} по {batch[0]['published_at']}")
    print(f"пропущено повторов описания среди самых новых: {skipped}")


if __name__ == "__main__":
    main()
