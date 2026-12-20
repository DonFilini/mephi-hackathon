"""Обработка KPI для Silver: адаптер исходного набора, общий формат, контекстные проверки и поздние записи."""
from pyspark.sql import DataFrame, functions as F

from src.processing.common import (
    META, LIMITS, add_reasons, cast_raw, deduplicate, in_range, join_infrastructure,
    mark_late, output, raw, read_fields, technology,
)

KEYS = ["cell_id", "timestamp"]
NUMERICS = ["traffic_volume", "throughput", "latency", "packet_loss", "prb_utilization",
            "users_connected", "download_speed", "upload_speed", "congestion"]
FIELDS = ["cell_id", "tower_id", "timestamp", "technology", "region", "weather", "source_kind", *NUMERICS]
COLUMNS = ["cell_id", "timestamp", "technology", "region", *NUMERICS[:5], *NUMERICS[5:8],
           "weather", "congestion", "kpi_profile", "source_kind", "metadata_source_kind", "is_late", *META]


def transform_kpi(bronze: DataFrame, infrastructure: DataFrame, grace_hours: int = 24) -> DataFrame:
    df = read_fields(bronze, FIELDS)
    official = F.col("profile") == "provided"
    df = (df.withColumn("cell_id", F.when(official, raw("tower_id")).otherwise(raw("cell_id")))
          .withColumn("timestamp", cast_raw("timestamp", "TIMESTAMP"))
          .withColumn("kpi_profile", F.col("profile"))
          .withColumn("source_kind", F.coalesce(raw("source_kind"),
                                                F.when(official, F.lit("provided")).otherwise(F.lit("external"))))
          .withColumn("weather", F.coalesce(F.lower(raw("weather")), F.lit("unknown")))
          .withColumn("_input_tech", technology(raw("technology")))
          .withColumn("_input_region", raw("region")))
    for name in NUMERICS:
        dtype = "BIGINT" if name in ("congestion", "users_connected") else "DOUBLE"
        df = df.withColumn(name, cast_raw(name, dtype))
    df = df.withColumn("throughput", F.when(official, F.col("download_speed")).otherwise(F.col("throughput")))
    df = join_infrastructure(df, infrastructure).withColumn("technology", F.col("_dim_technology")).withColumn("region", F.col("_dim_region"))
    rules = [
        (F.col("cell_id").isNull(), "MISSING_CELL_ID"),
        (F.col("timestamp").isNull(), "INVALID_TIMESTAMP"),
        (F.col("cell_id").isNotNull() & F.col("_dim_region").isNull(), "UNKNOWN_CELL_ID"),
        (F.col("_input_tech").isNotNull() & ~F.col("_input_tech").isin("4G", "5G"), "INVALID_TECHNOLOGY"),
        (F.col("_dim_technology").isNotNull() & F.col("_input_tech").isNotNull() &
         (F.col("_input_tech") != F.col("_dim_technology")), "TECHNOLOGY_MISMATCH"),
        (F.col("_dim_region").isNotNull() & F.col("_input_region").isNotNull() &
         (F.lower(F.col("_input_region")) != F.lower(F.col("_dim_region"))), "REGION_MISMATCH"),
    ]
    for name in NUMERICS:
        if name in ("throughput", "latency"):
            required = F.lit(True)
        elif name in ("traffic_volume", "packet_loss", "prb_utilization"):
            required = ~official
        else:
            required = official
        # В исходном профиле для throughput используется download_speed, а не поле throughput.
        original = F.when(official, raw("download_speed")).otherwise(raw("throughput")) if name == "throughput" else raw(name)
        rules += [
            (required & original.isNull(), f"MISSING_{name.upper()}"),
            (original.isNotNull() & F.col(name).isNull(), f"INVALID_{name.upper()}"),
            (F.col(name).isNotNull() & ~in_range(name), f"RANGE_{name.upper()}"),
        ]
    df = add_reasons(df, rules)
    df = mark_late(df, "timestamp", grace_hours)
    df = deduplicate(df, KEYS)
    return output(df, COLUMNS, ("timestamp",))
