"""Обработка событий для Silver: нормализация полей JSON, проверка ключей и перечислений, приём запоздавших данных."""
from pyspark.sql import DataFrame, functions as F

from src.processing.common import (
    META, add_reasons, cast_raw, category, deduplicate, join_infrastructure,
    mark_late, output, raw, read_fields,
)
KEYS = ["event_id"]
FIELDS = ["event_id", "cell_id", "event_timestamp", "event_type", "severity", "description",
          "resolution_status", "source_kind"]
COLUMNS = ["event_id", "cell_id", "event_timestamp", "event_type", "severity", "description",
           "resolution_status", "region", "technology", "source_kind", "metadata_source_kind", "is_late", *META]


def transform_events(bronze: DataFrame, infrastructure: DataFrame, grace_hours: int = 24) -> DataFrame:
    df = read_fields(bronze, FIELDS)
    df = (df.withColumn("event_id", raw("event_id"))
          .withColumn("cell_id", raw("cell_id"))
          .withColumn("event_timestamp", cast_raw("event_timestamp", "TIMESTAMP"))
          .withColumn("event_type", category(raw("event_type")))
          .withColumn("severity", category(raw("severity")))
          .withColumn("description", F.coalesce(raw("description"), F.lit("unknown")))
          .withColumn("resolution_status", category(raw("resolution_status")))
          .withColumn("source_kind", F.coalesce(raw("source_kind"), F.lit("external"))))
    df = join_infrastructure(df, infrastructure).withColumn("technology", F.col("_dim_technology")).withColumn("region", F.col("_dim_region"))
    rules = [
        (F.col("event_id").isNull(), "MISSING_EVENT_ID"),
        (F.col("cell_id").isNull(), "MISSING_CELL_ID"),
        (F.col("event_timestamp").isNull(), "INVALID_EVENT_TIMESTAMP"),
        (F.col("event_type").isNull(), "MISSING_EVENT_TYPE"),
        (F.col("severity").isNull() | ~F.col("severity").isin("LOW", "MEDIUM", "HIGH", "CRITICAL"), "INVALID_SEVERITY"),
        (F.col("resolution_status").isNull() | ~F.col("resolution_status").isin("OPEN", "IN_PROGRESS", "RESOLVED"), "INVALID_RESOLUTION_STATUS"),
        (F.col("cell_id").isNotNull() & F.col("_dim_region").isNull(), "UNKNOWN_CELL_ID"),
    ]
    df = add_reasons(df, rules)
    df = mark_late(df, "event_timestamp", grace_hours)
    df = deduplicate(df, KEYS)
    return output(df, COLUMNS, ("event_timestamp",))
