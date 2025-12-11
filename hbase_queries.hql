USE ecommerce;

-- 查询1: 获取前10条HBase订单数据
SELECT * FROM orders_hbase LIMIT 10;

-- 查询2: 按订单状态统计订单数量
SELECT status, COUNT(*) as order_count FROM orders_hbase GROUP BY status;

-- 查询3: 按商品类别统计GMV
SELECT category, SUM(gmv) as total_gmv FROM orders_hbase GROUP BY category ORDER BY total_gmv DESC;

-- 查询4: 获取每个用户的订单数量和总消费
SELECT user_id, COUNT(*) as order_count, SUM(gmv) as total_spent FROM orders_hbase GROUP BY user_id ORDER BY total_spent DESC LIMIT 10;

-- 查询5: 按时间统计每日订单数量
SELECT SUBSTRING(order_time, 1, 10) as order_date, COUNT(*) as daily_orders FROM orders_hbase GROUP BY SUBSTRING(order_time, 1, 10) ORDER BY order_date;