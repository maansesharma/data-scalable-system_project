import boto3
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime
from decimal import Decimal

# Initialize Spark with proper partitioning
spark = SparkSession.builder \
    .appName("NYC Taxi Analysis Pipeline") \
    .config("spark.executor.memory", "8g") \
    .config("spark.driver.memory", "8g") \
    .config("spark.sql.shuffle.partitions", "200") \
    .getOrCreate()

# Reduce logging
spark.sparkContext.setLogLevel("ERROR")

# 1. Load data from S3 with header fix
s3 = boto3.client('s3')
bucket_name = '23410396mansi'
object_key = 'data_final1.csv'

print("Loading data...")
obj = s3.get_object(Bucket=bucket_name, Key=object_key)
csv_data = obj['Body'].read().decode('utf-8')

# Fix header by adding '_c0' for empty first column
lines = csv_data.splitlines()
header = lines[0].split(',')
if header[0] == '':
    lines[0] = '_c0,' + ','.join(header[1:])

# Load with more partitions to avoid large tasks
rdd = spark.sparkContext.parallelize(lines, numSlices=200)
df = spark.read.csv(rdd, header=True, inferSchema=True)

# 2. Clean and analyze
print("Processing data...")
df_clean = df.withColumn(
    "trip_duration_min",
    (unix_timestamp(col("dropoff_datetime")) - unix_timestamp(col("pickup_datetime")))/60
).filter(
    (col("trip_distance") > 0) &
    (col("fare_amount") > 0) &
    (col("pickup_latitude").between(40.5, 40.9)) &
    (col("pickup_longitude").between(-74.3, -73.7))
).repartition(200)

# 3. Core analysis
analysis_results = df_clean.groupBy(
    hour(col("pickup_datetime")).alias("hour"),
    dayofweek(col("pickup_datetime")).alias("day_of_week")
).agg(
    count("*").alias("trip_count"),
    avg("fare_amount").cast(DecimalType(10,2)).alias("avg_fare"),
    avg("trip_duration_min").cast(DecimalType(10,2)).alias("avg_duration_min")
)

# 4. Fixed DynamoDB Writer
def write_to_dynamodb(df, table_name, key_attrs):
    dynamodb_client = boto3.client('dynamodb')  # Note: Using client, not resource
    
    # Create table if not exists
    try:
        dynamodb_client.create_table(
            TableName=table_name,
            KeySchema=[{'AttributeName': 'pk', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'pk', 'AttributeType': 'S'}],
            BillingMode='PAY_PER_REQUEST'
        )
        # Use client waiter
        dynamodb_client.get_waiter('table_exists').wait(TableName=table_name)
    except dynamodb_client.exceptions.ResourceInUseException:
        pass
    
    # Write data using resource
    dynamodb = boto3.resource('dynamodb')
    table = dynamodb.Table(table_name)
    
    with table.batch_writer() as batch:
        for row in df.collect():
            item = {
                'pk': f"{table_name}#{row['hour']}-{row['day_of_week']}",
                'timestamp': datetime.now().isoformat()
            }
            for col in df.columns:
                val = row[col]
                item[col] = Decimal(str(round(val, 4))) if isinstance(val, float) else val
            batch.put_item(Item=item)

print("Writing to DynamoDB...")
write_to_dynamodb(analysis_results, "TaxiHourlyStats", ["hour", "day_of_week"])

print("Pipeline completed successfully!")
spark.stop()