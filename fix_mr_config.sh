#!/bin/bash

# 修复Hive聚合查询MapReduce执行引擎问题的脚本

echo "正在修复Hive聚合查询的MapReduce执行引擎问题..."

# 1. 进入Hive服务器容器并修复配置
echo "正在修复Hive服务器配置..."

# 进入Hive服务器容器并执行修复命令
docker-compose exec hive-server bash -c "
  # 创建Hadoop配置目录（如果不存在）
  mkdir -p /etc/hadoop
  
  # 复制Hadoop配置文件到标准位置
  cp -r /opt/hadoop-2.7.4/etc/hadoop/* /etc/hadoop/
  
  # 验证环境变量设置
  echo \"HADOOP_HOME设置为: \$HADOOP_HOME\"
  echo \"HADOOP_MAPRED_HOME设置为: \$HADOOP_MAPRED_HOME\"
  
  # 检查必要的JAR文件是否存在
  echo \"检查必要的JAR文件...\"
  ls -la \$HADOOP_HOME/share/hadoop/mapreduce/hadoop-mapreduce-client-core*.jar
  ls -la \$HADOOP_HOME/share/hadoop/yarn/hadoop-yarn-api*.jar
  
  echo '配置修复完成'
"

echo "修复脚本执行完成"

# 2. 重启Hive服务器以应用更改
echo "正在重启Hive服务器..."
docker-compose restart hive-server

echo "等待Hive服务器重启完成..."
sleep 30

# 3. 测试修复效果
echo "正在测试修复效果..."
docker-compose exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root -p root -e "
  USE ecommerce;
  SELECT COUNT(*) FROM orders_hdfs WHERE order_date='2025-12-05' LIMIT 1;
"

echo "测试完成，请检查上述查询结果"