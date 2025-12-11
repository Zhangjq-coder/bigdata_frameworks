-- 创建Hive数据库
CREATE DATABASE IF NOT EXISTS ecommerce;

-- 使用ecommerce数据库
USE ecommerce;

-- 创建外部表，用于分析HDFS中的订单数据
CREATE EXTERNAL TABLE IF NOT EXISTS orders_hdfs (
    order_id STRING,
    user_id STRING,
    product_id STRING,
    category STRING,
    price FLOAT,
    quantity INT,
    gmv FLOAT,
    order_time TIMESTAMP,
    status STRING
) 
PARTITIONED BY (order_date STRING)
ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe'
LOCATION '/user/root/orders';

-- 显示表信息
DESC orders_hdfs;
