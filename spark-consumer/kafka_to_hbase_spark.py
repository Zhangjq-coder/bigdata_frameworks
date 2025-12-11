#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Spark Streaming 处理 Kafka 订单数据并写入 HBase
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, expr, window, from_json, udf
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType
from pyspark.sql.streaming import Trigger

# 定义 Kafka 配置
KAFKA_BOOTSTRAP_SERVERS = "localhost:9093"
KAFKA_TOPIC = "ecommerce_orders"

# 定义 HBase 配置
HBASE_TABLE = "ecommerce_orders"
HBASE_COLUMN_FAMILY = "cf"
HBASE_ZOOKEEPER_QUORUM = "localhost"
HBASE_ZOOKEEPER_CLIENT_PORT = "2181"

# 定义订单数据的 schema
def get_order_schema():
    """
    获取订单数据的 schema 定义
    
    Returns:
        StructType: 订单数据的 schema
    """
    return StructType([
        StructField("order_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("category", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("order_time", StringType(), True),
        StructField("status", StringType(), True),
        StructField("gmv", DoubleType(), True)  # 添加 gmv 字段
    ])

def create_spark_session():
    """
    创建 Spark Session
    
    Returns:
        SparkSession: 配置好的 Spark Session
    """
    return SparkSession.builder \
        .appName("KafkaToHBaseSpark") \
        .master("local[*]") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1") \
        .config("spark.sql.streaming.checkpointLocation", "./checkpoint") \
        .getOrCreate()

def write_to_hbase(batch_df, batch_id):
    """
    将 DataFrame 批次写入 HBase
    
    Args:
        batch_df (DataFrame): 要写入 HBase 的数据批次
        batch_id (int): 批次 ID
    """
    print(f"批次 {batch_id}: 开始写入 {batch_df.count()} 条记录到 HBase")
    
    # 转换 DataFrame 为 RDD 并写入 HBase
    def convert_to_hbase_row(row):
        """
        将 DataFrame 行转换为 HBase 行格式
        
        Args:
            row: DataFrame 行对象
        
        Returns:
            tuple: (row_key, {column_family:column:value})
        """
        row_key = row.order_id
        
        # 准备 HBase 数据
        hbase_data = {
            f"{HBASE_COLUMN_FAMILY}:user_id": row.user_id,
            f"{HBASE_COLUMN_FAMILY}:product_id": row.product_id,
            f"{HBASE_COLUMN_FAMILY}:category": row.category,
            f"{HBASE_COLUMN_FAMILY}:price": str(row.price),
            f"{HBASE_COLUMN_FAMILY}:quantity": str(row.quantity),
            f"{HBASE_COLUMN_FAMILY}:order_time": row.order_time,
            f"{HBASE_COLUMN_FAMILY}:status": row.status,
            f"{HBASE_COLUMN_FAMILY}:gmv": str(row.gmv)
        }
        
        return (row_key, hbase_data)
    
    # 将 DataFrame 转换为 RDD
    hbase_rdd = batch_df.rdd.map(convert_to_hbase_row)
    
    # 导入 HBase 相关类
    from happybase import Connection
    
    # 连接 HBase 并写入数据
    connection = Connection(HBASE_ZOOKEEPER_QUORUM, port=int(HBASE_ZOOKEEPER_CLIENT_PORT), autoconnect=True)
    try:
        table = connection.table(HBASE_TABLE)
        
        # 使用批处理写入 HBase
        with table.batch(batch_size=100) as b:
            for row_key, data in hbase_rdd.collect():
                b.put(row_key, data)
        
        print(f"批次 {batch_id}: 成功写入 {batch_df.count()} 条记录到 HBase")
    except Exception as e:
        print(f"批次 {batch_id}: 写入 HBase 失败: {e}")
        import traceback
        traceback.print_exc()
    finally:
        connection.close()

def process_orders(spark):
    """
    处理订单数据：从 Kafka 读取，处理分析，写入 HBase
    
    Args:
        spark (SparkSession): Spark Session 对象
    """
    # 从 Kafka 读取数据
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", KAFKA_TOPIC) \
        .option("startingOffsets", "latest") \
        .load()
    
    # 将 Kafka 消息值解析为 JSON
    orders_df = kafka_df.selectExpr("CAST(value AS STRING) as json") \
        .select(from_json(col("json"), get_order_schema()).alias("data")) \
        .select("data.*") \
        .withColumn("order_time", col("order_time").cast(TimestampType())) \
        .withColumn("gmv", expr("COALESCE(gmv, price * quantity)"))  # 如果 gmv 不存在则计算
    
    # 实时计算 GMV 指标（每分钟）
    gmv_metrics = orders_df \
        .filter(col("status") != "CANCELLED") \
        .groupBy(window(col("order_time"), "1 minute")) \
        .agg(
            expr("count(*) as order_count"),
            expr("sum(gmv) as total_gmv"),
            expr("avg(gmv) as avg_order_value"),
            expr("sum(quantity) as total_quantity")
        ) \
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("order_count"),
            col("total_gmv"),
            col("avg_order_value"),
            col("total_quantity")
        )
    
    # 实时计算按类别统计的销售指标
    category_metrics = orders_df \
        .filter(col("status") != "CANCELLED") \
        .groupBy(col("category")) \
        .agg(
            expr("count(*) as order_count"),
            expr("sum(gmv) as total_gmv"),
            expr("avg(gmv) as avg_order_value")
        )
    
    # 输出到控制台（调试用）
    console_query = orders_df \
        .writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", "false") \
        .trigger(Trigger.ProcessingTime("10 seconds")) \
        .start()
    
    # 输出 GMV 指标到控制台
    gmv_console_query = gmv_metrics \
        .writeStream \
        .outputMode("update") \
        .format("console") \
        .option("truncate", "false") \
        .trigger(Trigger.ProcessingTime("10 seconds")) \
        .start()
    
    # 输出类别指标到控制台
    category_console_query = category_metrics \
        .writeStream \
        .outputMode("update") \
        .format("console") \
        .option("truncate", "false") \
        .trigger(Trigger.ProcessingTime("10 seconds")) \
        .start()
    
    # 写入到 HBase
    hbase_query = orders_df \
        .writeStream \
        .outputMode("append") \
        .foreachBatch(write_to_hbase) \
        .trigger(Trigger.ProcessingTime("10 seconds")) \
        .start()
    
    # 等待所有流处理完成
    hbase_query.awaitTermination()
    console_query.awaitTermination()
    gmv_console_query.awaitTermination()
    category_console_query.awaitTermination()

def main():
    """
    主函数
    """
    # 创建 Spark Session
    spark = create_spark_session()
    
    try:
        # 处理订单数据
        process_orders(spark)
    except KeyboardInterrupt:
        print("\nSpark 流处理已停止")
    finally:
        # 关闭 Spark Session
        spark.stop()

if __name__ == "__main__":
    main()
