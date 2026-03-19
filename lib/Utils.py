from pyspark.sql import SparkSession

def get_spark_session(app_name="SBDL_Project"):
    spark = SparkSession.builder \
        .appName(app_name) \
        .master("local[*]") \
        .config("spark.driver.host", "localhost") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .config("spark.sql.shuffle.partitions", "1") \
        .getOrCreate()
    
    return spark