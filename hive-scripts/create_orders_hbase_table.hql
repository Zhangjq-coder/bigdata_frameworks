-- 创建Hive数据库
CREATE DATABASE IF NOT EXISTS ecommerce;

-- 使用ecommerce数据库
USE ecommerce;

-- 创建Hive映射表，映射HBase中的订单数据
CREATE EXTERNAL TABLE IF NOT EXISTS orders_hbase (
    order_id STRING,
    user_id STRING,
    product_id STRING,
    category STRING,
    price FLOAT,
    quantity INT,
    gmv FLOAT,
    order_time STRING,
    status STRING
) 
STORED BY 'org.apache.hadoop.hive.hbase.HBaseStorageHandler'
WITH SERDEPROPERTIES (
    'hbase.columns.mapping' = ':key,cf:user_id,cf:product_id,cf:category,cf:price,cf:quantity,cf:gmv,cf:order_time,cf:status'
)
TBLPROPERTIES (
    'hbase.table.name' = 'ecommerce_orders',
    'hbase.mapred.output.outputtable' = 'ecommerce_orders',
    'hbase.zookeeper.quorum' = 'zookeeper:2181'
);

-- 显示表信息
DESC orders_hbase;