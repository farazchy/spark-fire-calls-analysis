from pyspark.sql import SparkSession
from pyspark.sql.functions import col, countDistinct, to_timestamp, month, weekofyear, corr
from pyspark.sql.types import *

# Step 1: Initialize Spark Session
spark = SparkSession.builder \
    .appName("FireCallsAnalysis") \
    .config("spark.sql.warehouse.dir", "file:///C:/temp") \
    .getOrCreate()

# Step 2: Define Schema
fire_schema = StructType([
    StructField('CallNumber', IntegerType(), True),
    StructField('UnitID', StringType(), True),
    StructField('IncidentNumber', IntegerType(), True),
    StructField('CallType', StringType(), True),
    StructField('CallDate', StringType(), True),
    StructField('WatchDate', StringType(), True),
    StructField('CallFinalDisposition', StringType(), True),
    StructField('AvailableDtTm', StringType(), True),
    StructField('Address', StringType(), True),
    StructField('City', StringType(), True),
    StructField('Zipcode', IntegerType(), True),
    StructField('Battalion', StringType(), True),
    StructField('StationArea', StringType(), True),
    StructField('Box', StringType(), True),
    StructField('OriginalPriority', StringType(), True),
    StructField('Priority', StringType(), True),
    StructField('FinalPriority', IntegerType(), True),
    StructField('ALSUnit', BooleanType(), True),
    StructField('CallTypeGroup', StringType(), True),
    StructField('NumAlarms', IntegerType(), True),
    StructField('UnitType', StringType(), True),
    StructField('UnitSequenceInCallDispatch', IntegerType(), True),
    StructField('FirePreventionDistrict', StringType(), True),
    StructField('SupervisorDistrict', StringType(), True),
    StructField('Neighborhood', StringType(), True),
    StructField('Location', StringType(), True),
    StructField('RowID', StringType(), True),
    StructField('Delay', FloatType(), True)
])

# Step 3: Load Fire Department Dataset
file_path = r"C:\Users\Faraz\PycharmProjects\homework6\sf-fire-calls.txt"
fire_df = spark.read.csv(file_path, header=True, schema=fire_schema)

# Step 4: Check Schema
fire_df.printSchema()

# Step 5: Filter Data (Exclude "Medical Incident")
few_fire_df = fire_df.select("IncidentNumber", "AvailableDtTm", "CallType") \
    .where(col("CallType") != "Medical Incident")

few_fire_df.show(5, truncate=False)

# Step 6: Count Distinct CallTypes
fire_df.select("CallType").where(col("CallType").isNotNull()) \
    .agg(countDistinct("CallType").alias("DistinctCallTypes")).show()

# Step 7: List Distinct CallTypes
fire_df.select("CallType").where(col("CallType").isNotNull()).distinct().show(10, False)

# Step 8: Rename "Delay" Column for Consistency
fire_df = fire_df.withColumnRenamed("Delay", "ResponseDelayedinMins")

# Step 9: Show Calls with Delays > 5 Mins
fire_df.select("ResponseDelayedinMins").where(col("ResponseDelayedinMins") > 5).show(5, False)

# Step 10: Convert "CallDate", "WatchDate", "AvailableDtTm" to Timestamp
fire_df = fire_df.withColumn('IncidentDate', to_timestamp(col('CallDate'), 'MM/dd/yyyy')) \
    .drop('CallDate') \
    .withColumn("OnWatchDate", to_timestamp(col("WatchDate"), "MM/dd/yyyy")) \
    .drop("WatchDate") \
    .withColumn("AvailableDtTS", to_timestamp(col("AvailableDtTm"), "MM/dd/yyyy hh:mm:ss a")) \
    .drop("AvailableDtTm")

fire_df.select("IncidentDate", "OnWatchDate", "AvailableDtTS").show(5, True)

# Step 11: Filter Data for Year 2018
fire_2018 = fire_df.filter(col("IncidentDate").between("2018-01-01", "2018-12-31"))

# Step 12: Most Common Types of Fire Calls in 2018
fire_2018.groupBy("CallType").count().orderBy(col("count").desc()).show(10, False)

# Step 13: Compute Fire Call Statistics
fire_2018.selectExpr(
    "sum(NumAlarms) as TotalAlarms",
    "avg(ResponseDelayedinMins) as AvgResponseTime",
    "min(ResponseDelayedinMins) as MinResponseTime",
    "max(ResponseDelayedinMins) as MaxResponseTime"
).show()

# Step 14: Different Types of Fire Calls in 2018
fire_2018.select("CallType").distinct().show(10, False)

# Step 15: Find the Months in 2018 with the Most Fire Calls
fire_2018.groupBy(month("IncidentDate").alias("Month")) \
    .count().orderBy(col("count").desc()).show()

# Step 16: Find the Neighborhood with the Most Fire Calls in 2018
fire_2018.groupBy("Neighborhood").count().orderBy(col("count").desc()).show(10, False)

# Step 17: Find Neighborhoods with Worst Response Times in 2018
fire_2018.groupBy("Neighborhood") \
    .avg("ResponseDelayedinMins") \
    .orderBy(col("avg(ResponseDelayedinMins)").desc()) \
    .show(10, False)

# Step 18: Find the Week in 2018 with the Most Fire Calls
fire_2018.groupBy(weekofyear("IncidentDate").alias("Week")) \
    .count().orderBy(col("count").desc()).show()

# Step 19: Check Correlation Between Neighborhood, Zip Code, and Fire Calls
fire_2018.select(
    corr("Zipcode", "NumAlarms").alias("Zipcode-NumAlarms Correlation"),
    corr("Zipcode", "ResponseDelayedinMins").alias("Zipcode-ResponseDelay Correlation")
).show()

# Step 20: Store Data as Parquet File & Read It Back
parquet_path = r"C:\Users\Faraz\Desktop\fire_data.parquet"

# Debug: Ensure DataFrame is Valid Before Writing
print("Schema:")
fire_2018.printSchema()

print("Sample Data:")
fire_2018.show(5)

fire_2018.write.mode("overwrite").parquet(parquet_path)

# Read Parquet File
parquet_df = spark.read.parquet(parquet_path)
parquet_df.show(5)

# Step 21: Store Data in an SQL Table & Read Back
fire_2018.createOrReplaceTempView("fire_calls_2018")

# Read from SQL
spark.sql("SELECT * FROM fire_calls_2018 LIMIT 5").show()
