# Hive查询操作指南

## 一、连接到Hive

### 1. 使用Hive命令行客户端

在项目根目录下执行以下命令连接到Hive：

```bash
docker-compose exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root -p root
```

### 2. 解决聚合查询问题的重要配置

在执行任何聚合查询（如COUNT、SUM、GROUP BY等）之前，请务必设置以下参数以避免MapReduce执行错误：

```bash
docker-compose exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root -p root -e "SET hive.exec.mode.local.auto=true; USE ecommerce; SELECT COUNT(*) FROM orders_hdfs WHERE order_date='2025-12-05' LIMIT 1;"
```

这些配置将使Hive在本地模式下执行查询，绕过复杂的MapReduce任务调度，从而避免常见的执行错误。

**注意**：对于分区表（如orders_hdfs），查询时需要指定分区字段（order_date），否则可能导致查询失败。

## 二、Hive查询HDFS数据（5个查询）

### 1. 查询1：按日期+商品类别的综合统计

每天每个category：订单数、GMV、已支付GMV、已支付订单数、平均客单价、支付转化率。

**命令**：
```bash
docker-compose exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root -p root -e "SET hive.exec.mode.local.auto=true; USE ecommerce; SELECT order_date, category, COUNT(*) AS total_orders, SUM(gmv) AS total_gmv, SUM(CASE WHEN status = 'PAID' THEN gmv ELSE 0 END) AS paid_gmv, SUM(CASE WHEN status = 'PAID' THEN 1 ELSE 0 END) AS paid_orders, AVG(CASE WHEN status = 'PAID' THEN gmv ELSE NULL END) AS avg_customer_price, (SUM(CASE WHEN status = 'PAID' THEN 1 ELSE 0 END) / COUNT(*)) * 100 AS payment_conversion_rate FROM orders_hdfs WHERE order_date='2025-12-05' GROUP BY order_date, category LIMIT 10;"
```

### 2. 查询2：按用户的累计消费分析

每个用户的已支付订单数、累计消费金额，并按金额从大到小取Top N用户。

**命令**：
```bash
docker-compose exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root -p root -e "SET hive.exec.mode.local.auto=true; USE ecommerce; SELECT user_id, COUNT(*) AS paid_orders, SUM(gmv) AS total_spent FROM orders_hdfs WHERE order_date='2025-12-05' AND status = 'PAID' GROUP BY user_id ORDER BY total_spent DESC LIMIT 10;"
```

### 3. 查询3：按商品的销量与销售额分析

每个商品的订单数、总销量（件数）、总销售额，筛选销售额大于某个阈值的"热销商品"。

**命令**：
```bash
docker-compose exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root -p root -e "SET hive.exec.mode.local.auto=true; USE ecommerce; SELECT product_id, COUNT(*) AS order_count, SUM(quantity) AS total_quantity_sold, SUM(gmv) AS total_revenue FROM orders_hdfs WHERE order_date='2025-12-05' GROUP BY product_id HAVING SUM(gmv) > 5000 ORDER BY total_revenue DESC LIMIT 10;"
```

### 4. 查询4：某一天按小时的订单与GMV分布

选择某一天，按小时统计订单数和GMV。

**命令**：
```bash
docker-compose exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root -p root -e "SET hive.exec.mode.local.auto=true; USE ecommerce; SELECT substr(order_time, 1, 13) AS hour_bucket, COUNT(*) AS order_count, SUM(gmv) AS hourly_gmv FROM orders_hdfs WHERE order_date = '2025-12-05' GROUP BY substr(order_time, 1, 13) ORDER BY hour_bucket LIMIT 24;"
```

### 5. 查询5：使用窗口函数的每日Top类别分析

对每一天各category按GMV排名，取出"每天GMV排名前3的类别"，必须使用窗口函数（如RANK()，OVER(...)）。

**命令**：
```bash
docker-compose exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root -p root -e "SET hive.exec.mode.local.auto=true; USE ecommerce; SELECT order_date, category, daily_gmv, rank_num FROM (SELECT order_date, category, SUM(gmv) AS daily_gmv, RANK() OVER (PARTITION BY order_date ORDER BY SUM(gmv) DESC) AS rank_num FROM orders_hdfs WHERE order_date='2025-12-05' GROUP BY order_date, category) ranked_categories WHERE rank_num <= 3 ORDER BY order_date, rank_num LIMIT 30;"
```

## 三、Hive查询HBase数据（5个查询）

### 1. 查询1：最新订单明细查询

按order_time倒序，查询最新20条订单。

**命令**：
```bash
docker-compose exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root -p root -e "SET hive.exec.mode.local.auto=true; USE ecommerce; SELECT * FROM orders_hbase ORDER BY order_time DESC LIMIT 20;"
```

### 2. 查询2：订单状态分布

统计各订单状态（如CREATED/PAID/CANCELLED）的订单数量。

**命令**：
```bash
docker-compose exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root -p root -e "SET hive.exec.mode.local.auto=true; USE ecommerce; SELECT status, COUNT(*) AS order_count FROM orders_hbase GROUP BY status ORDER BY order_count DESC;"
```

### 3. 查询3：按类别的实时GMV分析

按category统计订单数、GMV、平均客单价，排除取消订单。

**命令**：
```bash
docker-compose exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root -p root -e "SET hive.exec.mode.local.auto=true; USE ecommerce; SELECT category, COUNT(*) AS order_count, SUM(gmv) AS total_gmv, AVG(gmv) AS avg_customer_price FROM orders_hbase WHERE status != 'CANCELLED' GROUP BY category ORDER BY total_gmv DESC;"
```

### 4. 查询4：实时高价值用户分析

按user_id统计已支付订单数、累计GMV，并取Top N用户。

**命令**：
```bash
docker-compose exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root -p root -e "SET hive.exec.mode.local.auto=true; USE ecommerce; SELECT user_id, COUNT(*) AS paid_orders, SUM(gmv) AS total_gmv FROM orders_hbase WHERE status = 'PAID' GROUP BY user_id ORDER BY total_gmv DESC LIMIT 10;"
```

### 5. 查询5：使用窗口函数计算用户累计消费曲线

对每个用户按order_time排序，计算每笔订单金额以及"截至当前订单的累计消费金额"（使用SUM()，OVER(...)等窗口函数）。

**命令**：
```bash
docker-compose exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root -p root -e "SET hive.exec.mode.local.auto=true; USE ecommerce; SELECT user_id, order_id, order_time, gmv AS order_amount, SUM(gmv) OVER (PARTITION BY user_id ORDER BY order_time ROWS UNBOUNDED PRECEDING) AS cumulative_spending FROM orders_hbase WHERE status = 'PAID' ORDER BY user_id, order_time LIMIT 30;"
```

## 四、查询执行建议

1. **截图要求**：
   - 每个查询需要包含完整的命令和执行结果
   - 确保截图清晰可见
   - 截图命名建议：`hdfs_query_1.png`、`hbase_query_1.png`等

2. **执行顺序**：
   - 先执行HDFS查询，再执行HBase查询
   - 每个查询执行完成后立即截图

3. **注意事项**：
   - 确保数据生成器和HBase消费者正在运行
   - 等待足够的数据生成后再执行查询
   - 如果查询结果为空，可能是数据还未生成或导入完成
   - 执行聚合查询前务必设置本地模式参数：
     ```bash
     SET hive.exec.mode.local.auto=true
     ```
   - 对于分区表（如orders_hdfs），查询时需要指定分区字段（order_date）
   - 如果复杂查询失败，请尝试简化查询或分步执行
   - 对于带有HAVING子句的查询，确保阈值设置合理，避免返回空结果

## 五、退出Hive

执行以下命令退出Hive客户端：

```sql
!quit
```