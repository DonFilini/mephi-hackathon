"""Обработка инфраструктуры для Silver: нормализация справочника, проверка и выбор последней корректной версии ключей."""
from pyspark.sql import DataFrame, functions as F

from src.processing.common import META, add_reasons, cast_raw, deduplicate, output, raw, read_fields, technology

COLUMNS = ["cell_id", "region", "city", "technology", "installation_date", "equipment_type", "vendor",
           "source_kind", *META]
KEYS = ["cell_id"]
FIELDS = ["cell_id", "region", "city", "technology", "installation_date", "equipment_type", "vendor", "source_kind"]


def transform_infrastructure(bronze: DataFrame) -> DataFrame:
    df = read_fields(bronze, FIELDS)
    for name in ("cell_id", "region", "city", "equipment_type", "vendor"):
        df = df.withColumn(name, raw(name))
    df = (df.withColumn("technology", technology(raw("technology")))
          .withColumn("installation_date", cast_raw("installation_date", "DATE"))
          .withColumn("source_kind", F.coalesce(raw("source_kind"), F.lit("external"))))
    rules = [(F.col(name).isNull(), f"MISSING_{name.upper()}")
             for name in ("cell_id", "region", "city", "equipment_type", "vendor")]
    rules += [
        (F.col("technology").isNull() | ~F.col("technology").isin("4G", "5G"), "INVALID_TECHNOLOGY"),
        (F.col("installation_date").isNull(), "INVALID_INSTALLATION_DATE"),
    ]
    df = deduplicate(add_reasons(df, rules), KEYS)
    return output(df, COLUMNS)
