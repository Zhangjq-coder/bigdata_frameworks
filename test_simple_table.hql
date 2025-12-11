-- 创建简单的非分区表
CREATE TABLE IF NOT EXISTS ecommerce.orders_test (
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
ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe';

-- 测试简单查询
SELECT * FROM ecommerce.orders_hdfs LIMIT 5;