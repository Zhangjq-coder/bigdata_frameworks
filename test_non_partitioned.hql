-- 创建非分区外部表
DROP TABLE IF EXISTS ecommerce.orders_non_partitioned;
CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce.orders_non_partitioned (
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
ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe'
LOCATION 'hdfs://namenode:9000/user/root/orders';

-- 测试聚合查询
SELECT COUNT(*) FROM ecommerce.orders_non_partitioned;