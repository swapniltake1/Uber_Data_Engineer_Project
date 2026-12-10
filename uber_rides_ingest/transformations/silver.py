from pyspark import pipelines as dp
from pyspark.sql.functions import  *
from pyspark.sql.types import *

#streaming load
rides_schema = StructType([
    StructField("ride_id", StringType()),
    StructField("confirmation_number", StringType()),
    StructField("passenger_id", StringType()),
    StructField("driver_id", StringType()),
    StructField("vehicle_id", StringType()),
    StructField("pickup_location_id", StringType()),
    StructField("dropoff_location_id", StringType()),
    StructField("vehicle_type_id", LongType()),
    StructField("vehicle_make_id", LongType()),
    StructField("payment_method_id", LongType()),
    StructField("ride_status_id", LongType()),
    StructField("pickup_city_id", LongType()),
    StructField("dropoff_city_id", LongType()),
    StructField("cancellation_reason_id", LongType()),
    StructField("passenger_name", StringType()),
    StructField("passenger_email", StringType()),
    StructField("passenger_phone", StringType()),
    StructField("driver_name", StringType()),
    StructField("driver_rating", DoubleType()),
    StructField("driver_phone", StringType()),
    StructField("driver_license", StringType()),
    StructField("vehicle_model", StringType()),
    StructField("vehicle_color", StringType()),
    StructField("license_plate", StringType()),
    StructField("pickup_address", StringType()),
    StructField("pickup_latitude", DoubleType()),
    StructField("pickup_longitude", DoubleType()),
    StructField("dropoff_address", StringType()),
    StructField("dropoff_latitude", DoubleType()),
    StructField("dropoff_longitude", DoubleType()),
    StructField("distance_miles", DoubleType()),
    StructField("duration_minutes", LongType()),
    StructField("booking_timestamp", TimestampType()),
    StructField("pickup_timestamp", StringType()),
    StructField("dropoff_timestamp", StringType()),
    StructField("base_fare", LongType()),
    StructField("distance_fare", DoubleType()),
    StructField("time_fare", DoubleType()),
    StructField("surge_multiplier", DoubleType()),
    StructField("subtotal", DoubleType()),
    StructField("tip_amount", DoubleType()),
    StructField("total_fare", DoubleType()),
    StructField("rating", DoubleType()),
])


dp.create_streaming_table("stg_rides")

# Phone numbers arrive in mixed formats (+91-XXXXX-XXXXX, +91 XXXXXXXXXX, bare 10 digits).
# Normalize passenger_phone and driver_phone to a uniform +91XXXXXXXXXX:
# strip all non-digits, drop a leading 91 only when exactly 12 digits remain, then add +91.
def normalize_phone(df, phone_col):
    return df.withColumn(
        phone_col,
        concat(
            lit("+91"),
            regexp_replace(
                regexp_replace(col(phone_col), "[^0-9]", ""),
                "^91(?=[0-9]{10}$)",
                "",
            ),
        ),
    )

#bulk or initial load
@dp.append_flow(
    target = "stg_rides"
)
def rides_bulk():
    df = spark.readStream.table("map_rides")
    df = df.withColumn("booking_timestamp", col("booking_timestamp").cast("timestamp"))
    df = df.withColumn("pickup_timestamp", col("pickup_timestamp").cast("timestamp"))
    df = df.withColumn("dropoff_timestamp", col("dropoff_timestamp").cast("timestamp"))
    df = normalize_phone(df, "passenger_phone")
    df = normalize_phone(df, "driver_phone")

    
    return df


@dp.append_flow(
    target = "stg_rides"
)
def rides_stream():
    df = spark.readStream.table("rides_raw")
    df_parsed = df.withColumn("parsed_rides", from_json(col("rides"), rides_schema))
    df_out = df_parsed.select("parsed_rides.*")
    # match the types rides_bulk casts to, so both flows merge into one schema
    df_out = df_out.withColumn("pickup_timestamp", col("pickup_timestamp").cast("timestamp"))
    df_out = df_out.withColumn("dropoff_timestamp", col("dropoff_timestamp").cast("timestamp"))
    df_out = normalize_phone(df_out, "passenger_phone")
    df_out = normalize_phone(df_out, "driver_phone")
    return df_out
   