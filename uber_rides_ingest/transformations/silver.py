from pyspark import pipelines as dp
from pyspark.sql.functions import  *
from pyspark.sql.types import *


dp.create_streaming_table("stg_rides")

#bulk or initial load
@dp.append_flow(
    target = "stg_rides"
)
def rides_bulk():
    df = spark.readStream.table("map_rides")
    return df

#streaming load
@dp.append_flow(
    target = "stg_rides"
)
def rides_stream():
    df = spark.readStream.table("rides_raw")
    return df
    