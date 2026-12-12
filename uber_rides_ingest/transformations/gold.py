from pyspark import pipelines as dp
from pyspark.sql import functions as F

# ---------------------------------------------------------------------------
# Gold layer — consumption-ready aggregates built on the Kimball model layer
# (uber.silver.fact + uber.silver.dim_*).
#
# Pattern notes:
# - Aggregations over existing tables use MATERIALIZED VIEWS (batch reads);
#   on serverless pipelines they refresh incrementally when possible.
# - All dims are SCD-2: always join the CURRENT version (__END_AT IS NULL),
#   otherwise every historical dim version multiplies the fact rows.
# ---------------------------------------------------------------------------


# Example 1: daily revenue by pickup city (fact ⋈ dim_city)
@dp.materialized_view(
    name="uber.gold.agg_daily_city_revenue",
    comment="Ride count and revenue per pickup city per day",
    cluster_by=["ride_date", "city_id"],
)
def agg_daily_city_revenue():
    fact = spark.read.table("uber.silver.fact")
    # select only the dim columns needed — dim_city also carries booking_timestamp
    # and the SCD validity columns, which would make references ambiguous after the join
    dim_city = (
        spark.read.table("uber.silver.dim_city")
        .where(F.col("__END_AT").isNull())
        .select("city_id", "city", "state", "region")
    )

    return (
        fact.join(dim_city, fact.pickup_city_id == dim_city.city_id)
        .groupBy(
            F.to_date("booking_timestamp").alias("ride_date"),
            "city_id", "city", "state", "region",
        )
        .agg(
            F.count("ride_id").alias("rides"),
            F.sum("total_fare").alias("total_revenue"),
            F.avg("total_fare").alias("avg_revenue_per_ride"),
            F.sum("tip_amount").alias("total_tips"),
            F.avg("distance_miles").alias("avg_distance_miles"),
            F.avg("duration_minutes").alias("avg_duration_minutes"),
        )
    )


# Example 2: per-driver performance (fact ⋈ dim_driver, current attributes)
@dp.materialized_view(
    name="uber.gold.agg_driver_performance",
    comment="Per-driver ride volume, earnings and ratings",
    cluster_by=["driver_id"],
)
def agg_driver_performance():
    fact = spark.read.table("uber.silver.fact")
    dim_driver = spark.read.table("uber.silver.dim_driver").where(F.col("__END_AT").isNull())

    return (
        fact.join(dim_driver, "driver_id")
        .groupBy("driver_id", "driver_name", "driver_license", "driver_rating")
        .agg(
            F.count("ride_id").alias("rides"),
            F.sum("total_fare").alias("total_earnings"),
            F.sum("tip_amount").alias("total_tips"),
            F.sum("distance_miles").alias("total_distance_miles"),
            F.sum("duration_minutes").alias("total_duration_minutes"),
            F.avg("rating").alias("avg_passenger_rating"),
        )
    )


# Example 3: ride volume and revenue by payment method (fact ⋈ dim_payment)
@dp.materialized_view(
    name="uber.gold.agg_payment_mix",
    comment="Ride volume, revenue and tipping by payment method",
)
def agg_payment_mix():
    fact = spark.read.table("uber.silver.fact")
    dim_payment = spark.read.table("uber.silver.dim_payment").where(F.col("__END_AT").isNull())

    return (
        fact.join(dim_payment, "payment_method_id")
        .groupBy("payment_method", "is_card", "requires_auth")
        .agg(
            F.count("ride_id").alias("rides"),
            F.sum("total_fare").alias("total_revenue"),
            F.avg("tip_amount").alias("avg_tip"),
            F.avg("surge_multiplier").alias("avg_surge_multiplier"),
        )
    )


# Example 4: near-real-time serving table — every new ride as it lands.
# uber.silver.fact is an Auto CDC (SCD-1) target, so its commits include
# updates: skipChangeCommits makes the stream process only appended rows.
@dp.table(
    name="uber.gold.rides_live",
    comment="Append-only live feed of rides for dashboards and serving",
)
def rides_live():
    return (
        spark.readStream
        .option("skipChangeCommits", "true")
        .table("uber.silver.fact")
    )