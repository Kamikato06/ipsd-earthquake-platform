"""Role 2 - Spark & Warehouse Engineer (bagian 1: quality gate, enrichment, agregasi)."""
# %% [schema]
from pyspark.sql import DataFrame, SparkSession, Window, functions as F
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType, StructField, StructType)

RAW_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("time_ms", LongType()),
    StructField("updated_ms", LongType()),
    StructField("longitude", DoubleType()),
    StructField("latitude", DoubleType()),
    StructField("depth_km", DoubleType()),
    StructField("magnitude", DoubleType()),
    StructField("mag_type", StringType()),
    StructField("place", StringType()),
    StructField("event_type", StringType()),
    StructField("alert_level", StringType()),
    StructField("tsunami", IntegerType()),
    StructField("significance", IntegerType()),
    StructField("felt_reports", IntegerType()),
    StructField("cdi", DoubleType()),
    StructField("mmi", DoubleType()),
    StructField("review_status", StringType()),
    StructField("network", StringType()),
    StructField("station_count", IntegerType()),
    StructField("azimuthal_gap", DoubleType()),
    StructField("min_distance_deg", DoubleType()),
    StructField("rms", DoubleType()),
    StructField("url", StringType()),
])


def build_spark() -> SparkSession:
    return (SparkSession.builder.appName("ipsd-earthquake-etl").master("local[*]")
            .config("spark.sql.session.timeZone", "UTC")      # semua timestamp dibaca sebagai UTC
            .config("spark.sql.shuffle.partitions", "8")      # default 200 terlalu banyak untuk data ini
            .config("spark.ui.enabled", "false")
            .getOrCreate())


def read_raw(spark: SparkSession, path: str) -> DataFrame:
    """Baca JSON Lines dengan skema eksplisit (tanpa inferSchema)."""
    return spark.read.schema(RAW_SCHEMA).json(path)


# %% [quality-gate]
def quality_rules(start_ms: int, end_ms: int) -> dict:
    """Nama alasan -> kondisi GAGAL. Setiap kondisi selalu bernilai true/false, tidak pernah null."""
    c = F.col
    bad_coord = (c("latitude").isNull() | c("longitude").isNull()
                 | ~c("latitude").between(-90, 90) | ~c("longitude").between(-180, 180))
    return {
        "MISSING_EVENT_ID": c("event_id").isNull() | (F.trim(c("event_id")) == ""),
        "MISSING_EVENT_TIME": c("time_ms").isNull(),
        "OUTSIDE_UTC_WINDOW": c("time_ms").isNotNull() & ~c("time_ms").between(start_ms, end_ms),
        "INVALID_COORDINATES": bad_coord,
        "MISSING_MAGNITUDE": c("magnitude").isNull(),
        "NEGATIVE_MAGNITUDE": c("magnitude").isNotNull() & (c("magnitude") < 0),
        "MISSING_DEPTH": c("depth_km").isNull(),
        "NEGATIVE_DEPTH": c("depth_km").isNotNull() & (c("depth_km") < 0),
    }


def apply_quality_gate(raw: DataFrame, start_ms: int, end_ms: int) -> tuple[DataFrame, DataFrame]:
    """Pisahkan record bersih dan karantina. Satu record bisa memiliki beberapa alasan."""
    reasons = [F.when(cond, F.lit(name)) for name, cond in quality_rules(start_ms, end_ms).items()]
    # Duplikat: versi dengan `updated` terbaru dipertahankan, sisanya dikarantina
    latest_first = Window.partitionBy("event_id").orderBy(F.col("updated_ms").desc_nulls_last())
    ranked = raw.withColumn("_rank", F.row_number().over(latest_first))
    duplicate = F.when(F.col("event_id").isNotNull() & (F.col("_rank") > 1), F.lit("DUPLICATE_EVENT_ID"))
    checked = (ranked.withColumn("rejection_reason", F.concat_ws("|", *reasons, duplicate))
               .drop("_rank").cache())
    clean = checked.filter(F.col("rejection_reason") == "").drop("rejection_reason")
    rejected = checked.filter(F.col("rejection_reason") != "")
    return clean, rejected


def count_by_reason(rejected: DataFrame) -> DataFrame:
    return (rejected.withColumn("reason", F.explode(F.split("rejection_reason", r"\|")))
            .groupBy("reason").count().orderBy(F.desc("count")))


# %% [enrichment]
US_STATES = {
    "AL": "Alabama", "AK": "Alaska", "AZ": "Arizona", "AR": "Arkansas", "CA": "California",
    "CO": "Colorado", "CT": "Connecticut", "DE": "Delaware", "FL": "Florida", "GA": "Georgia",
    "HI": "Hawaii", "ID": "Idaho", "IL": "Illinois", "IN": "Indiana", "IA": "Iowa", "KS": "Kansas",
    "KY": "Kentucky", "LA": "Louisiana", "ME": "Maine", "MD": "Maryland", "MA": "Massachusetts",
    "MI": "Michigan", "MN": "Minnesota", "MS": "Mississippi", "MO": "Missouri", "MT": "Montana",
    "NE": "Nebraska", "NV": "Nevada", "NH": "New Hampshire", "NJ": "New Jersey", "NM": "New Mexico",
    "NY": "New York", "NC": "North Carolina", "ND": "North Dakota", "OH": "Ohio", "OK": "Oklahoma",
    "OR": "Oregon", "PA": "Pennsylvania", "RI": "Rhode Island", "SC": "South Carolina",
    "SD": "South Dakota", "TN": "Tennessee", "TX": "Texas", "UT": "Utah", "VT": "Vermont",
    "VA": "Virginia", "WA": "Washington", "WV": "West Virginia", "WI": "Wisconsin", "WY": "Wyoming",
}
ABBREVIATIONS = US_STATES | {"MX": "Mexico", "B.C.": "Canada"}
# Awalan arah yang dibuang: "southeast of ...", "off the coast of ...", "northern ...".
# "South Sandwich Islands" tidak tersentuh karena South di sana bagian dari nama.
DIRECTION = (r"^(?:(?i:(?:north|south|east|west|northeast|northwest|southeast|southwest) of (?:the )?)"
             r"|(?i:(?:off|near) the (?:\w+ )?coast of (?:the )?)"
             r"|(?:northern|southern|eastern|western|central) )")


def add_region(df: DataFrame) -> DataFrame:
    """`region` = negara bagian/negara/wilayah samudra; `country` menyatukan negara bagian AS."""
    abbreviation = F.create_map(*[F.lit(x) for pair in ABBREVIATIONS.items() for x in pair])
    # "..., Japan region" dan "Fiji region" -> buang kata "region" di akhir
    tail = F.trim(F.regexp_replace(F.element_at(F.split("place", ","), -1), r"(?i)\s+region\s*$", ""))
    # Tanpa koma, mis. "south of the Fiji Islands" -> buang keterangan arah
    ocean = F.trim(F.regexp_replace(tail, DIRECTION, ""))
    named = F.when(F.col("place").contains(","), tail).otherwise(ocean)
    region = F.when(F.col("place").isNull() | (named == ""), F.lit("Unknown")) \
              .otherwise(F.coalesce(abbreviation[named], named))
    is_state = F.col("region").isin(sorted(US_STATES.values()))
    # "Georgia" adalah negara bagian AS sekaligus negara; bujur barat menandakan yang di AS
    is_state = is_state & ~((F.col("region") == "Georgia") & (F.col("longitude") > 0))
    return (df.withColumn("region", region)
            .withColumn("country", F.when(is_state, F.lit("United States")).otherwise(F.col("region"))))


def enrich(clean: DataFrame) -> DataFrame:
    mag, depth = F.col("magnitude"), F.col("depth_km")
    df = (clean
          .withColumn("event_time_utc", F.expr("timestamp_millis(time_ms)"))
          .withColumn("updated_at_utc", F.expr("timestamp_millis(updated_ms)"))
          .withColumn("event_date_utc", F.to_date("event_time_utc"))
          .withColumn("event_hour_utc", F.hour("event_time_utc"))
          .withColumn("day_of_week", F.date_format("event_time_utc", "EEEE"))
          .withColumn("magnitude_category", F.when(mag < 4, "Minor").when(mag < 5, "Light")
                      .when(mag < 6, "Moderate").otherwise("Strong"))
          .withColumn("depth_category", F.when(depth < 70, "Shallow").when(depth <= 300, "Intermediate")
                      .otherwise("Deep"))
          .withColumn("tsunami_flag", F.coalesce(F.col("tsunami"), F.lit(0)) == 1)
          .withColumn("alert_level", F.coalesce("alert_level", F.lit("none")))
          .withColumn("place", F.coalesce("place", F.lit("Unknown"))))
    return add_region(df)


# %% [aggregation]
def build_summaries(events: DataFrame) -> dict[str, DataFrame]:
    """Empat tabel ringkasan. Semuanya ber-grain tanggal UTC agar bisa difilter dan ditulis ulang per hari."""
    metrics = [
        F.count("*").alias("event_count"),
        F.round(F.avg("magnitude"), 3).alias("avg_magnitude"),
        F.max("magnitude").alias("max_magnitude"),
        F.round(F.avg("depth_km"), 3).alias("avg_depth_km"),
        F.round(F.avg("significance"), 2).alias("avg_significance"),
        F.sum(F.col("tsunami_flag").cast("int")).alias("tsunami_count"),
    ]
    keys = {
        "summary_magnitude_daily": ["event_date_utc", "magnitude_category"],
        "summary_depth_daily": ["event_date_utc", "depth_category"],
        "summary_hourly": ["event_date_utc", "event_hour_utc"],
        "summary_region_daily": ["event_date_utc", "country", "region"],
    }
    return {table: events.groupBy(*cols).agg(*metrics) for table, cols in keys.items()}
