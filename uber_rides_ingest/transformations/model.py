from pyspark import pipelines as dp

@dp.view
def dim_passenger_view():
    df = spark.readStream.table("uber.silver.silver_obt")
    df = df.select("passenger_id", "passenger_name", "passenger_phone", "passenger_email", "booking_timestamp")
    df = df.dropDuplicates(subset=['passenger_id', 'booking_timestamp'])
    return df

# dim_Passsenger
dp.create_streaming_table("uber.silver.dim_passenger")

dp.create_auto_cdc_flow(
  target = "uber.silver.dim_passenger",
  source = "dim_passenger_view",
  keys = ["passenger_id"],
  sequence_by = "booking_timestamp",
  # version only on real attribute changes — booking_timestamp is metadata, not history
  track_history_except_column_list = ["booking_timestamp"],
  stored_as_scd_type = 2, 
)

@dp.view
def dim_driver_view():
    df = spark.readStream.table("uber.silver.silver_obt")
    df = df.select("driver_id", "driver_name", "driver_rating", "driver_phone", "driver_license", "booking_timestamp")
    df = df.dropDuplicates(subset=['driver_id', 'booking_timestamp'])
    return df

# dim_Driver
dp.create_streaming_table("uber.silver.dim_driver")

dp.create_auto_cdc_flow(
  target = "uber.silver.dim_driver",
  source = "dim_driver_view",
  keys = ["driver_id"],
  sequence_by = "booking_timestamp",
  # version only on real attribute changes — booking_timestamp is metadata, not history
  track_history_except_column_list = ["booking_timestamp"],
  stored_as_scd_type = 2, 
)

@dp.view
def dim_vehicle_view():
    df = spark.readStream.table("uber.silver.silver_obt")
    df = df.select("vehicle_id", "vehicle_model", "vehicle_color", "license_plate", "vehicle_make", "vehicle_type", "booking_timestamp")
    df = df.dropDuplicates(subset=['vehicle_id', 'booking_timestamp'])
    return df

# dim_Vehicle
dp.create_streaming_table("uber.silver.dim_vehicle")

dp.create_auto_cdc_flow(
  target = "uber.silver.dim_vehicle",
  source = "dim_vehicle_view",
  keys = ["vehicle_id"],
  sequence_by = "booking_timestamp",
  # version only on real attribute changes — booking_timestamp is metadata, not history
  track_history_except_column_list = ["booking_timestamp"],
  stored_as_scd_type = 2, 
)

@dp.view
def dim_location_view():
    from pyspark.sql.functions import col
    src = spark.readStream.table("uber.silver.silver_obt")
    pickup = src.select(
        col("pickup_location_id").alias("location_id"),
        col("pickup_address").alias("address"),
        col("pickup_latitude").alias("latitude"),
        col("pickup_longitude").alias("longitude"),
        col("booking_timestamp"),
    )
    dropoff = src.select(
        col("dropoff_location_id").alias("location_id"),
        col("dropoff_address").alias("address"),
        col("dropoff_latitude").alias("latitude"),
        col("dropoff_longitude").alias("longitude"),
        col("booking_timestamp"),
    )
    df = pickup.unionByName(dropoff)
    df = df.dropDuplicates(subset=['location_id', 'booking_timestamp'])
    return df

# dim_Location
dp.create_streaming_table("uber.silver.dim_location")

dp.create_auto_cdc_flow(
  target = "uber.silver.dim_location",
  source = "dim_location_view",
  keys = ["location_id"],
  sequence_by = "booking_timestamp",
  # version only on real attribute changes — booking_timestamp is metadata, not history
  track_history_except_column_list = ["booking_timestamp"],
  stored_as_scd_type = 2, 
)

@dp.view
def dim_payment_view():
    df = spark.readStream.table("uber.silver.silver_obt")
    df = df.select("payment_method_id", "payment_method", "is_card", "requires_auth", "booking_timestamp")
    df = df.dropDuplicates(subset=['payment_method_id', 'booking_timestamp'])
    return df

# dim_Payment
dp.create_streaming_table("uber.silver.dim_payment")

dp.create_auto_cdc_flow(
  target = "uber.silver.dim_payment",
  source = "dim_payment_view",
  keys = ["payment_method_id"],
  sequence_by = "booking_timestamp",
  # version only on real attribute changes — booking_timestamp is metadata, not history
  track_history_except_column_list = ["booking_timestamp"],
  stored_as_scd_type = 2, 
)

# dim_City — one conformed city dimension for both pickup and dropoff roles,
# captured from the ride stream like every other dim: new versions open only
# when a city's attributes change between rides.
@dp.view
def dim_city_view():
    from pyspark.sql.functions import col
    src = spark.readStream.table("uber.silver.silver_obt")
    pickup = src.select(
        col("pickup_city_id").alias("city_id"),
        col("city").alias("city"),
        col("state").alias("state"),
        col("region").alias("region"),
        col("booking_timestamp"),
    )
    dropoff = src.select(
        col("dropoff_city_id").alias("city_id"),
        col("dropoff_city").alias("city"),
        col("dropoff_state").alias("state"),
        col("dropoff_region").alias("region"),
        col("booking_timestamp"),
    )
    df = pickup.unionByName(dropoff)
    df = df.dropDuplicates(subset=['city_id', 'booking_timestamp'])
    return df

dp.create_streaming_table("uber.silver.dim_city")

dp.create_auto_cdc_flow(
  target = "uber.silver.dim_city",
  source = "dim_city_view",
  keys = ["city_id"],
  sequence_by = "booking_timestamp",
  # version only on real attribute changes — booking_timestamp is metadata, not history
  track_history_except_column_list = ["booking_timestamp"],
  stored_as_scd_type = 2,
)

@dp.view
def dim_booking_view():
    df = spark.readStream.table("uber.silver.silver_obt")
    df = df.select(
        "ride_id",
        "confirmation_number",
        "booking_timestamp",
        "pickup_timestamp",
        "dropoff_timestamp",
        "pickup_location_id",
        "pickup_address",
        "pickup_latitude",
        "pickup_longitude",
        "dropoff_location_id",
        "dropoff_address",
        "dropoff_latitude",
        "dropoff_longitude",
        "pickup_city_id",
        "dropoff_city_id",
    )
    df = df.dropDuplicates(subset=['ride_id', 'booking_timestamp'])
    return df

# dim_Booking
dp.create_streaming_table("uber.silver.dim_booking")

dp.create_auto_cdc_flow(
  target = "uber.silver.dim_booking",
  source = "dim_booking_view",
  keys = ["ride_id"],
  sequence_by = "booking_timestamp",
  # version only on real attribute changes — booking_timestamp is metadata, not history
  track_history_except_column_list = ["booking_timestamp"],
  stored_as_scd_type = 2, 
)




#Fact Table
@dp.view
def fact_view():
    df = spark.readStream.table("uber.silver.silver_obt")

    df = df.select("ride_id", "pickup_city_id", "payment_method_id", "driver_id", "passenger_id", "vehicle_id", "booking_timestamp", "distance_miles", "duration_minutes", "base_fare", "distance_fare", "time_fare", "surge_multiplier", "subtotal", "tip_amount", "total_fare", "rating", "base_rate", "per_mile", "per_minute")
    
    return df

dp.create_streaming_table("uber.silver.fact")
dp.create_auto_cdc_flow(
  target = "uber.silver.fact",
  source = "fact_view",
  keys = ["ride_id"],
  sequence_by = "booking_timestamp",
  stored_as_scd_type = 1,
)
