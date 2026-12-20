"""Общие выражения Spark. Python UDF не используются; нормализация и проверки выполняются в Spark."""
from __future__ import annotations

import os
import sys

from pyspark.sql import DataFrame, SparkSession, Window, functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

from src.participant2_config import Settings

RAW_SCHEMA = StructType([
    StructField("file_sha256", StringType(), False),
    StructField("row_number", LongType(), False),
    StructField("raw_json", StringType(), False),
    StructField("parse_error", StringType(), True),
    StructField("source_file", StringType(), False),
    StructField("file_seq", LongType(), False),
    StructField("load_dttm", StringType(), False),
    StructField("profile", StringType(), False),
])
META = ["source_file", "file_sha256", "row_number", "load_dttm"]
QUARANTINE_COLS = ["dataset", "file_sha256", "row_number", "source_file", "load_dttm",
                   "raw_payload", "parse_error", "reason_codes"]

NULL_MARKERS = ["", "null", "none", "n/a", "na", "-"]
LIMITS = {
    "traffic_volume": (0, 1_000_000_000),
    "throughput": (0, 1_000_000),
    "latency": (0, 600_000),
    "packet_loss": (0, 100),
    "prb_utilization": (0, 100),
    "users_connected": (0, 1_000_000_000),
    "download_speed": (0, 1_000_000),
    "upload_speed": (0, 1_000_000),
    "congestion": (0, 1),
}


def make_spark(cfg: Settings) -> SparkSession:
    # Если не задано иное, используем для процессов Spark тот же интерпретатор виртуального окружения.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    return (SparkSession.builder
            .appName("telecom-participant2")
            .master(cfg.spark_master)
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.ui.enabled", "false")
            .config("spark.driver.memory", "1g")
            .config("spark.sql.ansi.enabled", "true")
            .getOrCreate())


def normalized(c):
    trimmed = F.trim(c)
    return F.when(F.lower(trimmed).isin(NULL_MARKERS), F.lit(None).cast("string")).otherwise(trimmed)


def read_fields(df: DataFrame, fields: list[str]) -> DataFrame:
    """Преобразовать JSON в очищенные строковые поля; типы и диапазоны проверяются далее."""
    schema = StructType([StructField(name, StringType()) for name in fields])
    parsed = df.withColumn("_parsed", F.from_json("raw_json", schema))
    return parsed.select("*", *[normalized(F.col(f"_parsed.{name}")).alias(f"_raw_{name}") for name in fields]).drop("_parsed")


def raw(name):
    return F.col(f"_raw_{name}")


def cast_raw(name, dtype):
    # Все идентификаторы и типы заданы схемой, а не получены от пользователя.
    return F.expr(f"try_cast(`_raw_{name}` AS {dtype})")


def technology(c):
    key = F.upper(F.regexp_replace(F.trim(c), "[ -]", ""))
    return (F.when(key.isin("4G", "LTE", "4GLTE"), "4G")
            .when(key.isin("5G", "NR", "5GNR"), "5G")
            .otherwise(key))


def category(c):
    return F.upper(F.regexp_replace(F.trim(c), "[ -]+", "_"))


def in_range(name: str):
    lo, hi = LIMITS[name]
    return F.col(name).between(lo, hi)


def add_reasons(df: DataFrame, rules: list[tuple]) -> DataFrame:
    checks = [(F.col("parse_error").isNotNull(), "PARSE_OR_SCHEMA_ERROR"), *rules]
    return df.withColumn("reason_codes", F.array_compact(F.array(
        *[F.when(condition, F.lit(code)) for condition, code in checks]
    )))


def valid(df: DataFrame) -> DataFrame:
    return df.filter(F.size(F.col("reason_codes")) == 0)


def deduplicate(df: DataFrame, keys: list[str]) -> DataFrame:
    """Выбирается последняя корректная запись. Некорректная запись не замещает корректную."""
    win = Window.partitionBy(*keys).orderBy(
        F.when(F.size("reason_codes") == 0, 0).otherwise(1).asc(),
        F.col("file_seq").desc(), F.col("row_number").desc(),
    )
    ranked = df.withColumn("_key_rank", F.row_number().over(win))
    return ranked.withColumn("reason_codes",
        F.when((F.size("reason_codes") == 0) & (F.col("_key_rank") > 1),
               F.array(F.lit("DUPLICATE_KEY"))).otherwise(F.col("reason_codes"))
    ).drop("_key_rank")


def mark_late(df: DataFrame, timestamp: str, grace_hours: int) -> DataFrame:
    """Водяной знак — максимальное время корректного события в более ранних файлах, не системное время.

`rangeBetween` исключает все записи текущего файла независимо от их порядка внутри него.
Отсечения по времени события нет: все корректные запоздавшие записи сохраняются.
    """
    prior_files = Window.orderBy("file_seq").rangeBetween(Window.unboundedPreceding, -1)
    prior_max = F.max(F.when(F.size("reason_codes") == 0, F.col(timestamp))).over(prior_files)
    return df.withColumn("_prior_max", prior_max).withColumn(
        "is_late",
        F.coalesce(F.col(timestamp) < F.col("_prior_max") - F.expr(f"INTERVAL {int(grace_hours)} HOURS"), F.lit(False))
    ).drop("_prior_max")


def join_infrastructure(df: DataFrame, infra: DataFrame) -> DataFrame:
    lookup = valid(infra).select("cell_id", F.col("region").alias("_dim_region"),
        F.col("technology").alias("_dim_technology"), F.col("source_kind").alias("metadata_source_kind"))
    return df.join(lookup, "cell_id", "left")


def output(df: DataFrame, cols: list[str], time_cols: tuple[str, ...] = ()) -> DataFrame:
    # Явно формируем строки времени в UTC для COPY независимо от часового пояса компьютера.
    for name in time_cols:
        df = df.withColumn(name, F.date_format(F.col(name), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"))
    return df.select(*cols, "raw_json", "parse_error", "reason_codes")
