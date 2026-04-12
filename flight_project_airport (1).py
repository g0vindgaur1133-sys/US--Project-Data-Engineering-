# Databricks notebook source
# MAGIC %md
# MAGIC ### without schema se file read kri

# COMMAND ----------

df = spark.read.format("csv") \
    .option("header", "true") \
            .load("s3://govind-project1/*/*")

# COMMAND ----------

# MAGIC %md
# MAGIC ### schema check kiya

# COMMAND ----------

df.printSchema()

# COMMAND ----------

df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### column name and data type check kiya

# COMMAND ----------

df.dtypes 

# COMMAND ----------

df.columns 

# COMMAND ----------

# MAGIC %md
# MAGIC ### create a schema for your csv file 

# COMMAND ----------

from pyspark.sql.types import *

flight_schema = StructType([

    StructField("Year", IntegerType(), True),
    StructField("Quarter", IntegerType(), True),
    StructField("Month", IntegerType(), True),
    StructField("DayofMonth", IntegerType(), True),
    StructField("DayOfWeek", IntegerType(), True),

    StructField("FlightDate", StringType(), True),  # later cast to date

    StructField("Reporting_Airline", StringType(), True),
    StructField("DOT_ID_Reporting_Airline", IntegerType(), True),
    StructField("IATA_CODE_Reporting_Airline", StringType(), True),
    StructField("Tail_Number", StringType(), True),

    StructField("Flight_Number_Reporting_Airline", IntegerType(), True),  # ❗ intentional mistake (should be string)

    StructField("OriginAirportID", IntegerType(), True),
    StructField("OriginAirportSeqID", IntegerType(), True),
    StructField("OriginCityMarketID", IntegerType(), True),
    StructField("Origin", StringType(), True),
    StructField("OriginCityName", StringType(), True),
    StructField("OriginState", StringType(), True),
    StructField("OriginStateFips", StringType(), True),
    StructField("OriginStateName", StringType(), True),
    StructField("OriginWac", IntegerType(), True),

    StructField("DestAirportID", IntegerType(), True),
    StructField("DestAirportSeqID", IntegerType(), True),
    StructField("DestCityMarketID", IntegerType(), True),
    StructField("Dest", StringType(), True),
    StructField("DestCityName", StringType(), True),
    StructField("DestState", StringType(), True),
    StructField("DestStateFips", StringType(), True),
    StructField("DestStateName", StringType(), True),
    StructField("DestWac", IntegerType(), True),

    StructField("CRSDepTime", IntegerType(), True),
    StructField("DepTime", IntegerType(), True),
    StructField("DepDelay", DoubleType(), True),
    StructField("DepDelayMinutes", DoubleType(), True),
    StructField("DepDel15", DoubleType(), True),
    StructField("DepartureDelayGroups", IntegerType(), True),
    StructField("DepTimeBlk", StringType(), True),

    StructField("TaxiOut", DoubleType(), True),
    StructField("WheelsOff", IntegerType(), True),
    StructField("WheelsOn", IntegerType(), True),
    StructField("TaxiIn", DoubleType(), True),

    StructField("CRSArrTime", IntegerType(), True),
    StructField("ArrTime", IntegerType(), True),
    StructField("ArrDelay", DoubleType(), True),
    StructField("ArrDelayMinutes", DoubleType(), True),
    StructField("ArrDel15", DoubleType(), True),
    StructField("ArrivalDelayGroups", IntegerType(), True),
    StructField("ArrTimeBlk", StringType(), True),

    StructField("Cancelled", DoubleType(), True),
    StructField("CancellationCode", StringType(), True),
    StructField("Diverted", DoubleType(), True),

    StructField("CRSElapsedTime", DoubleType(), True),
    StructField("ActualElapsedTime", DoubleType(), True),
    StructField("AirTime", DoubleType(), True),
    StructField("Flights", DoubleType(), True),

    StructField("Distance", DoubleType(), True),
    StructField("DistanceGroup", IntegerType(), True),

    StructField("CarrierDelay", DoubleType(), True),
    StructField("WeatherDelay", DoubleType(), True),
    StructField("NASDelay", DoubleType(), True),
    StructField("SecurityDelay", DoubleType(), True),
    StructField("LateAircraftDelay", DoubleType(), True),

    StructField("FirstDepTime", IntegerType(), True),
    StructField("TotalAddGTime", DoubleType(), True),
    StructField("LongestAddGTime", DoubleType(), True),

    StructField("DivAirportLandings", DoubleType(), True),
    StructField("DivReachedDest", DoubleType(), True),
    StructField("DivActualElapsedTime", DoubleType(), True),
    StructField("DivArrDelay", DoubleType(), True),
    StructField("DivDistance", DoubleType(), True),

    StructField("Div1Airport", StringType(), True),
    StructField("Div1AirportID", IntegerType(), True),
    StructField("Div1AirportSeqID", IntegerType(), True),
    StructField("Div1WheelsOn", IntegerType(), True),
    StructField("Div1TotalGTime", DoubleType(), True),
    StructField("Div1LongestGTime", DoubleType(), True),
    StructField("Div1WheelsOff", IntegerType(), True),
    StructField("Div1TailNum", StringType(), True),

    StructField("Div2Airport", StringType(), True),
    StructField("Div2AirportID", IntegerType(), True),
    StructField("Div2AirportSeqID", IntegerType(), True),
    StructField("Div2WheelsOn", IntegerType(), True),
    StructField("Div2TotalGTime", DoubleType(), True),
    StructField("Div2LongestGTime", DoubleType(), True),
    StructField("Div2WheelsOff", IntegerType(), True),
    StructField("Div2TailNum", StringType(), True),

    StructField("Div3Airport", StringType(), True),
    StructField("Div3AirportID", IntegerType(), True),
    StructField("Div3AirportSeqID", IntegerType(), True),
    StructField("Div3WheelsOn", IntegerType(), True),
    StructField("Div3TotalGTime", DoubleType(), True),
    StructField("Div3LongestGTime", DoubleType(), True),
    StructField("Div3WheelsOff", IntegerType(), True),
    StructField("Div3TailNum", StringType(), True),

    StructField("Div4Airport", StringType(), True),
    StructField("Div4AirportID", IntegerType(), True),
    StructField("Div4AirportSeqID", IntegerType(), True),
    StructField("Div4WheelsOn", IntegerType(), True),
    StructField("Div4TotalGTime", DoubleType(), True),
    StructField("Div4LongestGTime", DoubleType(), True),
    StructField("Div4WheelsOff", IntegerType(), True),
    StructField("Div4TailNum", StringType(), True),

    StructField("Div5Airport", StringType(), True),
    StructField("Div5AirportID", IntegerType(), True),
    StructField("Div5AirportSeqID", IntegerType(), True),
    StructField("Div5WheelsOn", IntegerType(), True),
    StructField("Div5TotalGTime", DoubleType(), True),
    StructField("Div5LongestGTime", DoubleType(), True),
    StructField("Div5WheelsOff", IntegerType(), True),
    StructField("Div5TailNum", StringType(), True),

    StructField("_c109", StringType(), True)
])

# COMMAND ----------

# MAGIC %md
# MAGIC ### dataframe create kiya flight_schema ka use krke

# COMMAND ----------

df_schema = spark.read.format("csv") \
    .option("header", "true") \
    .schema(flight_schema) \
    .load("s3://govind-project1/*/*")

# COMMAND ----------

# Observe the Issue => Some values become null => Reason => You defined it as IntegerType => Actual data is string
df_schema.select("Flight_Number_Reporting_Airline").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### yaha hum check kar rahe hain kitni null values hain specific column me

# COMMAND ----------


from pyspark.sql.functions import col

df_schema.filter(
    col("Flight_Number_Reporting_Airline").isNull()
).count()
# so there is no null value 

# COMMAND ----------

# MAGIC %md
# MAGIC ### Yaha hum sirf ek specific partition (year=2021) ka data read kar rahe hain

# COMMAND ----------

df_2021 = spark.read.format("csv") \
    .option("header", "true") \
    .load("s3://govind-project1/year=2021/*/*")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Yaha hum sabhi partitions (multiple years) ka data read kar rahe hain

# COMMAND ----------

df_all = spark.read.format("csv") \
    .option("header", "true") \
    .load("s3://govind-project1/*/*")

# COMMAND ----------

# MAGIC %md
# MAGIC ### isme hum 2021 ka data count kr rhe hai

# COMMAND ----------


df_2021.count()

# COMMAND ----------

# MAGIC %md
# MAGIC ### hum isme all data count krenge

# COMMAND ----------

df_all.count()

# COMMAND ----------

# MAGIC %md
# MAGIC ### isme hum null value handle kr rhe hai

# COMMAND ----------

df_null = spark.read.format("csv") \
    .option("header", "true") \
    .option("nullValue", "NA") \
    .load("s3://govind-project1/*/*")

# COMMAND ----------

display(df_null)

# COMMAND ----------

# MAGIC %md
# MAGIC ### corrupt column create

# COMMAND ----------

from pyspark.sql.functions import when, col, concat_ws

df_custom = df_schema.withColumn(
    "_corrupt_record",
    when(
        col("Flight_Number_Reporting_Airline").isNull(),
        concat_ws(",", *df_schema.columns)
    ).otherwise(None)
)


# COMMAND ----------

df_custom.columns

# COMMAND ----------

df_custom.select("_corrupt_record").show(truncate=False)

# COMMAND ----------

display(df_custom) # By displaying we get null values in corrupt_record column

# COMMAND ----------

# MAGIC %md
# MAGIC ###  Yaha hum multiple columns check kar rahe hain (FlightDate, Distance, ArrDelay)

# COMMAND ----------


from pyspark.sql.functions import when, col, concat_ws

df_custom1 = df_schema.withColumn(
    "_corrupt_record_new",
    when(
        col("Flight_Number_Reporting_Airline").isNull() |
        col("FlightDate").isNull() |
        col("Distance").isNull() |
        col("ArrDelay").isNull(),
        concat_ws(",", *df_schema.columns)
    ).otherwise(None)
)

# COMMAND ----------

display(df_custom1) # 2865 row get corrupt data

# COMMAND ----------

from pyspark.sql.types import *
from pyspark.sql.functions import *

df_final_schema = spark.read.format("csv") \
    .option("header", "true") \
    .option("nullValue", "NA") \
    .option("emptyValue", "") \
    .option("mode", "PERMISSIVE") \
    .option("columnNameOfCorruptRecord", "_corrupt_record") \
    .schema(flight_schema) \
    .load("s3://govind-project1/")

display(df_final_schema)

# COMMAND ----------

# MAGIC %md
# MAGIC ### total corrupt records count kar rahe hain

# COMMAND ----------

df_custom1.filter(col("_corrupt_record_new").isNotNull()).count()


# COMMAND ----------

# MAGIC %md
# MAGIC ### Yaha hum PERMISSIVE mode use kar rahe hain

# COMMAND ----------

from pyspark.sql.types import *
from pyspark.sql.functions import col
df_mode_permissive = spark.read.format("csv") \
    .option("header", "true") \
    .option("nullValue", "NA") \
    .option("emptyValue", "") \
    .option("mode", "PERMISSIVE") \
    .schema(flight_schema) \
    .load("s3://govind-project1/year=2021/*/*")

# COMMAND ----------

df_mode_permissive.show(truncate=False)

# COMMAND ----------

display(df_mode_permissive)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Total rows count kar rahe hain permissive mode me:- yeh error aane per bhi data read krta hai

# COMMAND ----------

total_rows = df_mode_permissive.count()
print("Total rows:", total_rows)

# COMMAND ----------

# MAGIC %md
# MAGIC ### DROPMALFORMED Mode:- Yaha galat rows automatically remove ho jayengi

# COMMAND ----------

df_mode_drop = spark.read.format("csv") \
    .option("header", "true") \
    .option("nullValue", "NA") \
    .option("emptyValue", "") \
    .option("mode", "DROPMALFORMED") \
    .schema(flight_schema) \
    .load("s3://govind-project1/year=2021/*/*")

# COMMAND ----------

total_rows = df_mode_drop.count()
print("Total rows:", total_rows)

# COMMAND ----------

# MAGIC %md
# MAGIC ### failfast mode:-Yaha agar ek bhi error aaya to pura job fail ho jayega

# COMMAND ----------

df_mode_failfast = spark.read.format("csv") \
    .option("header", "true") \
    .option("nullValue", "NA") \
    .option("emptyValue", "") \
    .option("mode", "FAILFAST") \
    .schema(flight_schema) \
    .load("s3://govind-project1/year=2021/*/*")

# COMMAND ----------

total_rows = df_mode_failfast.count()
print("Total rows:", total_rows)

# COMMAND ----------

# MAGIC %md
# MAGIC ###  Create final DataFrame without schema

# COMMAND ----------


df_final = spark.read.format("csv") \
    .option("header", "true") \
    .option("nullValue", "NA") \
    .option("emptyValue", "") \
    .option("mode", "PERMISSIVE") \
    .load("s3://govind-project1/year=2021/*/*")

# COMMAND ----------

# MAGIC %md
# MAGIC ###  Yaha hum Bronze layer bana rahe hain

# COMMAND ----------


from pyspark.sql.functions import current_timestamp, col

df_bronze = df_final.withColumn("ingestion_time", current_timestamp()) \
    .withColumn("source_file", col("_metadata.file_path"))



# COMMAND ----------

# MAGIC %md
# MAGIC ### fir total record count kra

# COMMAND ----------

total_count = df_bronze.count()
print("Total records:", total_count)

# COMMAND ----------

# MAGIC %md
# MAGIC ### now null value calculate flight date column

# COMMAND ----------


from pyspark.sql.functions import col

flightdate_null = df_bronze.filter(
    col("FlightDate").isNull() | (col("FlightDate") == "")
).count()

flightdate_percent = (flightdate_null / total_count) * 100

print("FlightDate null %:", flightdate_percent)

# COMMAND ----------

# MAGIC %md
# MAGIC ### distance column percentage

# COMMAND ----------


distance_null = df_bronze.filter(
    col("Distance").isNull() | (col("Distance") == "")
).count()

distance_percent = (distance_null / total_count) * 100

print("Distance null %:", distance_percent)

# COMMAND ----------

# MAGIC %md
# MAGIC ### now percentage on null value arrdelay column

# COMMAND ----------


arrdelay_null = df_bronze.filter(
    col("ArrDelay").isNull() | (col("ArrDelay") == "")
).count()

arrdelay_percent = (arrdelay_null / total_count) * 100

print("ArrDelay null %:", arrdelay_percent)

# COMMAND ----------

# MAGIC %md
# MAGIC ### departure delay column ka null percentage check kr rhe hai

# COMMAND ----------


depdelay_null = df_bronze.filter(
    col("DepDelay").isNull() | (col("DepDelay") == "")
).count()

depdelay_percent = (depdelay_null / total_count) * 100

print("DepDelay null %:", depdelay_percent)

# COMMAND ----------

# MAGIC %md
# MAGIC ### reporting_airline column ka missing null ka percentage

# COMMAND ----------


airline_null = df_bronze.filter(
    col("Reporting_Airline").isNull() | (col("Reporting_Airline") == "")
).count()

airline_percent = (airline_null / total_count) * 100

print("Reporting_Airline null %:", airline_percent)

# COMMAND ----------

# MAGIC %md
# MAGIC ### flightdate column me min or max check kr rhe hai

# COMMAND ----------


from pyspark.sql.functions import min, max

df_bronze.select(
    min("FlightDate").alias("min_date"),
    max("FlightDate").alias("max_date")
).show()

# COMMAND ----------

