-- 使用ecommerce数据库
USE ecommerce;

-- 修复表分区
MSCK REPAIR TABLE orders_hdfs;

-- 查询表结构
desc orders_hdfs;

-- 查询表数据
SELECT * FROM orders_hdfs LIMIT 10;
