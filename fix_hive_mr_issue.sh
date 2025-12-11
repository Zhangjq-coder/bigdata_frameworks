#!/bin/bash

# 修复Hive聚合查询MapReduce执行引擎问题的脚本

echo "正在修复Hive聚合查询的MapReduce执行引擎问题..."

# 1. 重启Docker Compose服务以确保所有配置生效
echo "正在重启Docker Compose服务..."
docker-compose down
docker-compose up -d

# 等待服务启动（增加等待时间）
echo "等待服务启动完成（这可能需要几分钟）..."
sleep 60

# 2. 进入Hive服务器容器并修复配置
echo "正在修复Hive服务器配置..."

# 进入Hive服务器容器并执行修复命令
docker-compose exec hive-server bash -c "
  # 设置HADOOP_MAPRED_HOME环境变量
  export HADOOP_MAPRED_HOME=/opt/hadoop-2.7.4
  
  # 验证环境变量设置
  echo \"HADOOP_MAPRED_HOME设置为: \$HADOOP_MAPRED_HOME\"
  
  # 修复表分区
  beeline -u jdbc:hive2://localhost:10000 -n root -p root -e \"
    USE ecommerce;
    MSCK REPAIR TABLE orders_hdfs;
  \"
  
  echo '配置修复完成'
"

echo "修复脚本执行完成"

# 3. 测试修复效果
echo "正在测试修复效果..."
docker-compose exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root -p root -e "
  USE ecommerce;
  SELECT COUNT(*) FROM orders_hdfs WHERE order_date='2025-12-05';
"

echo "测试完成，请检查上述查询结果"