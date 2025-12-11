-- 使用ecommerce数据库
USE ecommerce;

-- 1. 按日期+商品类别的综合统计
-- 每天每个category：订单数、GMV、已支付GMV、已支付订单数、平均客单价、支付转化率
-- 使用分区字段优化查询性能
SELECT 
    order_date,
    category,
    COUNT(*) as order_count,
    SUM(gmv) as total_gmv,
    SUM(CASE WHEN status = 'PAID' THEN gmv ELSE 0 END) as paid_gmv,
    SUM(CASE WHEN status = 'PAID' THEN 1 ELSE 0 END) as paid_order_count,
    CASE WHEN SUM(CASE WHEN status = 'PAID' THEN 1 ELSE 0 END) > 0 
         THEN SUM(CASE WHEN status = 'PAID' THEN gmv ELSE 0 END) / SUM(CASE WHEN status = 'PAID' THEN 1 ELSE 0 END) 
         ELSE 0 END as avg_order_value,
    CASE WHEN COUNT(*) > 0 
         THEN SUM(CASE WHEN status = 'PAID' THEN 1 ELSE 0 END) / COUNT(*) 
         ELSE 0 END as payment_conversion_rate
FROM orders_hdfs
WHERE order_date = '${hiveconf:date}'
GROUP BY order_date, category
ORDER BY order_date, category;

-- 2. 按用户的累计消费分析
-- 每个用户的已支付订单数、累计消费金额，并按金额从大到小取Top 10用户
SELECT 
    user_id,
    COUNT(*) as paid_order_count,
    SUM(gmv) as total_spent
FROM orders_hdfs
WHERE status = 'PAID'
GROUP BY user_id
ORDER BY total_spent DESC
LIMIT 10;

-- 3. 按商品的销量与销售额分析
-- 每个商品的订单数、总销量（件数）、总销售额，筛选销售额大于1000的“热销商品”
SELECT 
    product_id,
    COUNT(*) as order_count,
    SUM(quantity) as total_quantity,
    SUM(gmv) as total_sales
FROM orders_hdfs
GROUP BY product_id
HAVING total_sales > 1000
ORDER BY total_sales DESC;

-- 4. 某一天按小时的订单与GMV分布
-- 选择最近一天，按小时统计订单数和GMV
-- 使用分区字段优化查询性能
SELECT 
    HOUR(order_time) as hour,
    COUNT(*) as order_count,
    SUM(gmv) as total_gmv
FROM orders_hdfs
WHERE order_date = '${hiveconf:date}'
GROUP BY HOUR(order_time)
ORDER BY hour;

-- 5. 使用窗口函数的每日Top类别分析
-- 对每一天各category按GMV排名，取出“每天GMV排名前3的类别”
-- 使用分区字段优化查询性能
WITH daily_category_gmv AS (
    SELECT 
        order_date,
        category,
        SUM(gmv) as total_gmv,
        RANK() OVER (PARTITION BY order_date ORDER BY SUM(gmv) DESC) as rank
    FROM orders_hdfs
    WHERE order_date = '${hiveconf:date}'
    GROUP BY order_date, category
)
SELECT 
    order_date,
    category,
    total_gmv,
    rank
FROM daily_category_gmv
WHERE rank <= 3
ORDER BY order_date, rank;

-- ------------------------------------------------------------------------------
-- HBase映射表查询
-- ------------------------------------------------------------------------------

-- 1. 最新订单明细查询
-- 按order_time倒序，查询最新20条订单
SELECT 
    order_id,
    user_id,
    product_id,
    category,
    price,
    quantity,
    gmv,
    order_time,
    status
FROM orders_hbase
ORDER BY order_time DESC
LIMIT 20;

-- 2. 订单状态分布
-- 统计各订单状态（如CREATED/PAID/CANCELLED）的订单数量
SELECT 
    status,
    COUNT(*) as order_count
FROM orders_hbase
GROUP BY status
ORDER BY order_count DESC;

-- 3. 按类别的实时GMV分析
-- 按category统计订单数、GMV、平均客单价，排除取消订单
SELECT 
    category,
    COUNT(*) as order_count,
    SUM(gmv) as total_gmv,
    CASE WHEN COUNT(*) > 0 
         THEN SUM(gmv) / COUNT(*) 
         ELSE 0 END as avg_order_value
FROM orders_hbase
WHERE status != 'CANCELLED'
GROUP BY category
ORDER BY total_gmv DESC;

-- 4. 实时高价值用户分析
-- 按user_id统计已支付订单数、累计GMV，并取Top 10用户
SELECT 
    user_id,
    COUNT(*) as paid_order_count,
    SUM(gmv) as total_gmv
FROM orders_hbase
WHERE status = 'PAID'
GROUP BY user_id
ORDER BY total_gmv DESC
LIMIT 10;

-- 5. 使用窗口函数计算用户累计消费曲线
-- 对每个用户按order_time排序，计算每笔订单金额以及“截至当前订单的累计消费金额”
SELECT 
    user_id,
    order_id,
    order_time,
    gmv as order_amount,
    SUM(gmv) OVER (
        PARTITION BY user_id 
        ORDER BY order_time 
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) as cumulative_spent
FROM orders_hbase
WHERE status = 'PAID'
ORDER BY user_id, order_time;
