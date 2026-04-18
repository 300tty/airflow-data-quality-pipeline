#!/usr/bin/env python
"""
Spark ETL Task - 从Kafka消费数据，聚合后写入PostgreSQL
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, to_timestamp, count
from pyspark.sql.types import StructType, StringType, IntegerType, TimestampType
import sys
import os

# 添加路径
sys.path.append('/opt/airflow/scripts')

def run_spark_etl():
    """执行Spark ETL任务"""
    
    # 创建SparkSession
    spark = SparkSession.builder \
        .appName("AirflowSparkETL") \
        .config("spark.sql.adaptive.enabled", "false") \
        .config("spark.jars", "/opt/airflow/scripts/postgresql-42.6.0.jar") \
        .getOrCreate()
    
    # 数据schema
    schema = StructType() \
        .add("user_id", IntegerType()) \
        .add("product_id", IntegerType()) \
        .add("action", StringType()) \
        .add("timestamp", StringType())
    
    try:
        # 从Kafka读取数据（这里用模拟数据，实际应连接Kafka）
        # 由于Airflow环境可能没有Kafka，先用CSV模拟
        df = spark.read.option("header", "true").csv("/opt/airflow/data/customer_behavior_dataset.csv")
        
        # 重命名字段以匹配schema
        df = df.select(
            col("CustomerID").alias("user_id"),
            col("Product_Preference").alias("product_id"),
            col("Gender").alias("action"),
            col("Age").cast("string").alias("timestamp")
        )
        
        # 数据清洗
        cleaned_df = df.filter(col("user_id").isNotNull())
        
        # 实时统计：按窗口聚合（这里用模拟，实际用流处理）
        result_df = cleaned_df \
            .groupBy("product_id") \
            .agg(count("user_id").alias("view_count")) \
            .withColumn("window_start", to_timestamp("timestamp")) \
            .withColumn("window_end", to_timestamp("timestamp"))
        
        # 写入PostgreSQL
        result_df.write \
            .format("jdbc") \
            .option("url", "jdbc:postgresql://postgres:5432/airflow") \
            .option("dbtable", "product_views") \
            .option("user", "airflow") \
            .option("password", "airflow") \
            .option("driver", "org.postgresql.Driver") \
            .mode("append") \
            .save()
        
        records = result_df.count()
        print(f"✅ Spark ETL完成，处理了 {records} 条记录")
        
        return records
        
    except Exception as e:
        print(f"❌ Spark ETL失败: {str(e)}")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    run_spark_etl()