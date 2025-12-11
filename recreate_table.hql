-- 删除旧表
DROP TABLE IF EXISTS ecommerce.orders_hdfs;

-- 创建新表
CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce.orders_hdfs (
    order_id STRING,
    user_id STRING,
    product_id STRING,
    category STRING,
    price DOUBLE,
    quantity INT,
    gmv DOUBLE,
    order_time STRING,
    status STRING
) 
PARTITIONED BY (order_date STRING)
ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe'
LOCATION 'hdfs://namenode:9000/user/root/orders';

-- 修复分区
MSCK REPAIR TABLE ecommerce.orders_hdfs;