import logging
from pyspark.sql import SparkSession

def test_spark_connection():
    logging.info("Starting Spark session...")
    
    spark = SparkSession.builder \
    .appName("AirflowSparkTest") \
    .master("spark://spark-master:7077")  \
    .config("spark.executor.memory", "1g") \
    .config("spark.driver.memory", "1g") \
    .getOrCreate()

    logging.info(f"✅ Spark connected successfully! Version: {spark.version}")

    data = [("Abdul", 21), ("Wasay", 22), ("Javid", 23)]
    df = spark.createDataFrame(data, ["Name", "Age"])
    df.show(truncate=False)

    avg_age = df.groupBy().avg("Age").collect()[0][0]
    print("------------------ Test Log ------------------")
    logging.info(f"Average Age: {avg_age}")

    spark.stop()
    logging.info("✅ Spark session closed successfully.")
