# 电商订单数据分析系统

## 项目概述

本项目是一个基于Docker容器实现的电商订单数据分析系统，通过编写订单生成程序并搭建一套包含消息队列、数据采集、搜索引擎、分布式存储、数据仓库、分布式数据库等组件的电商订单数据分析系统，实现电商订单数据的持续生成与采集、实时写入、分析、可视化展示及数据离线存取与分析等功能。

## 系统架构

本系统采用了典型的大数据处理架构，包含以下核心组件：

1. **数据生成层**：订单生成程序，持续随机生成电商订单数据
2. **数据采集层**：Kafka作为消息队列，接收订单数据
3. **数据处理层**：
   - Logstash：从Kafka摄取数据，写入Elasticsearch和HDFS
   - Spark Streaming：实时处理订单数据，写入HBase
4. **数据存储层**：
   - Elasticsearch：实时数据存储，用于实时检索和可视化
   - HDFS：分布式文件系统，用于离线数据存储
   - HBase：分布式数据库，用于实时查询和分析
5. **数据分析层**：
   - Kibana：基于Elasticsearch的可视化仪表板
   - Hive：数据仓库，用于SQL查询和分析
6. **系统监控层**：
   - Prometheus：监控系统性能指标
   - Grafana：监控数据可视化

## 组件说明

### 1. Zookeeper
- 版本：latest
- 作用：分布式协调服务，用于管理Kafka和HBase集群
- 端口：2181

### 2. Kafka
- 版本：7.5.0
- 作用：消息队列，接收订单数据并分发给下游消费者
- 端口：9093
- 主题：ecommerce_orders

### 3. Elasticsearch
- 版本：7.17.9
- 作用：实时搜索引擎，存储订单数据用于实时检索和可视化
- 端口：9200（HTTP）、9300（TCP）

### 4. Kibana
- 版本：7.17.9
- 作用：数据可视化工具，基于Elasticsearch创建仪表板
- 端口：5601

### 5. Logstash
- 版本：7.17.9
- 作用：数据采集和处理工具，从Kafka读取数据并写入Elasticsearch和HDFS
- 端口：5044（Beats输入）、9600（监控）

### 6. Hadoop
- 版本：3.2.1
- 作用：分布式存储和计算框架
  - Namenode：管理HDFS文件系统命名空间
    - 端口：9870（Web UI）、9000（RPC）
  - Datanode：存储实际数据

### 7. Hive
- 版本：2.3.2
- 作用：数据仓库，提供SQL查询接口
  - Hive Server：处理客户端查询
    - 端口：10000
  - Hive Metastore：管理元数据
    - 端口：9083
  - PostgreSQL Metastore：存储元数据

### 8. HBase
- 版本：latest
- 作用：分布式数据库，用于实时查询和分析
  - HBase Master：管理HBase集群
    - 端口：16000（RPC）、16010（Web UI）
  - HBase Region Server：处理数据读写请求
    - 端口：16020（RPC）、16030（Web UI）
  - HBase Thrift Server：提供Thrift接口，用于外部客户端访问
    - 端口：9090

### 9. Prometheus
- 版本：latest
- 作用：监控系统，收集和存储系统性能指标
- 端口：9090

### 10. Grafana
- 版本：latest
- 作用：监控数据可视化，创建监控仪表板
- 端口：3000
- 默认用户名/密码：admin/admin

## 部署步骤

### 1. 环境准备
- 安装Docker和Docker Compose
- 确保系统内存至少为8GB，推荐16GB
- 确保系统磁盘空间至少为50GB

### 2. 克隆项目
```bash
git clone <项目地址>
cd <项目目录>
```

### 3. 启动服务
```bash
docker-compose up -d
```

### 4. 验证服务
- 访问各组件的Web UI或端口，验证服务是否正常启动
  - Zookeeper：无Web UI，可通过命令行验证
  - Kafka：无Web UI，可通过命令行验证
  - Elasticsearch：http://localhost:9200
  - Kibana：http://localhost:5601
  - Hadoop Namenode：http://localhost:9870
  - HBase Master：http://localhost:16010
  - Prometheus：http://localhost:9090
  - Grafana：http://localhost:3000

## 数据流程

### 1. 订单数据生成
- 执行订单生成程序：
```bash
cd order-generator
python generate_orders.py
```
- 程序会持续生成随机订单数据，并发送到Kafka的ecommerce_orders主题

### 2. 数据采集和处理
- Logstash从Kafka读取订单数据
- 数据处理后写入Elasticsearch（实时存储）和HDFS（离线存储）

### 3. 实时数据处理
- Spark Streaming从Kafka读取订单数据
- 实时计算GMV等指标
- 将订单数据写入HBase

### 4. 数据可视化
- 在Kibana中导入仪表板配置（kibana/ecommerce_dashboard.ndjson）
- 查看实时订单分析仪表板

### 5. 离线数据分析
- 在Hive中执行HQL查询，分析HDFS中的订单数据
- 示例查询：
```bash
docker exec -it hive-server hive -f /scripts/orders_analysis_queries.hql
```

### 6. 实时查询和分析
- 在Hive中执行HQL查询，分析HBase中的订单数据
- 示例查询：
```bash
docker exec -it hive-server hive -f /scripts/create_orders_hbase_table.hql
```

## 系统监控

### 1. Prometheus
- 访问http://localhost:9090，查看监控指标
- 可查询各组件的性能指标，如CPU使用率、内存使用率、网络流量等

### 2. Grafana
- 访问http://localhost:3000，使用admin/admin登录
- 添加Prometheus数据源
- 创建监控仪表板，监控系统各组件的性能

## 项目结构

```
.
├── docker-compose.yml          # Docker Compose配置文件
├── hadoop-hive.env             # Hadoop和Hive环境配置
├── order-generator/            # 订单生成程序
│   └── generate_orders.py      # 订单生成脚本
├── logstash/                   # Logstash配置
│   ├── config/                 # Logstash配置文件
│   │   └── logstash.yml        # Logstash主配置
│   └── pipeline/               # 管道配置
│       └── ecommerce_orders.conf # 订单数据处理管道
├── spark-consumer/             # Spark Streaming程序
│   └── kafka_to_hbase_spark.py # Spark实时处理脚本
├── hbase-consumer/             # HBase消费者程序
│   └── kafka_to_hbase.py       # HBase写入脚本
├── hive-scripts/               # Hive脚本
│   ├── create_orders_hdfs_table.hql     # 创建HDFS外部表
│   ├── create_orders_hbase_table.hql    # 创建HBase映射表
│   └── orders_analysis_queries.hql      # 数据分析查询
├── hbase-conf/                 # HBase配置
│   └── hbase-site.xml          # HBase站点配置
├── kibana/                     # Kibana配置
│   └── ecommerce_dashboard.ndjson # Kibana仪表板配置
├── prometheus/                 # Prometheus配置
│   └── prometheus.yml          # Prometheus主配置
└── README.md                   # 项目文档
```

## 功能说明

### 1. 订单生成
- 生成包含order_id、user_id、product_id、category、price、quantity、order_time、status等字段的订单数据
- 支持配置生成速率和数据量

### 2. 实时数据分析
- 基于Kibana的可视化仪表板，包含：
  - 饼图：按category聚合的订单分布
  - 柱状图：分类销售额统计
  - 趋势图：订单数量和GMV随时间变化

### 3. 离线数据分析
- 支持以下Hive查询：
  - 按日期+商品类别的综合统计
  - 按用户的累计消费分析
  - 按商品的销量与销售额分析
  - 某一天按小时的订单与GMV分布
  - 使用窗口函数的每日Top类别分析

### 4. 实时查询和分析
- 支持以下Hive查询HBase数据：
  - 最新订单明细查询
  - 订单状态分布
  - 按类别的实时GMV分析
  - 实时高价值用户分析
  - 使用窗口函数计算用户累计消费曲线

## 技术栈

- **容器化**：Docker, Docker Compose
- **消息队列**：Kafka
- **数据采集**：Logstash
- **搜索引擎**：Elasticsearch
- **可视化**：Kibana
- **分布式存储**：HDFS, HBase
- **数据仓库**：Hive
- **实时处理**：Spark Streaming
- **监控**：Prometheus, Grafana
- **编程语言**：Python, SQL, HiveQL

## 扩展建议

1. **添加更多数据源**：支持从多个来源采集数据
2. **增强数据处理能力**：添加Flink等流处理引擎
3. **优化存储结构**：根据业务需求调整数据模型
4. **增强监控能力**：添加更多监控指标和告警规则
5. **添加数据质量检查**：确保数据完整性和准确性
6. **增强安全性**：添加认证和授权机制

## 故障排查

### 1. 服务启动失败
- 查看容器日志：
```bash
docker logs <容器名>
```
- 检查资源使用情况：
```bash
docker stats
```

### 2. 数据不流动
- 检查Kafka主题是否有数据：
```bash
docker exec -it kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic ecommerce_orders --from-beginning
```
- 检查Logstash日志，查看是否有错误：
```bash
docker logs logstash
```

### 3. 可视化无数据
- 检查Elasticsearch索引是否有数据：
```bash
curl -X GET http://localhost:9200/ecommerce_orders-*/_count
```
- 检查Kibana索引模式是否正确配置

## 维护指南

### 1. 数据备份
- 定期备份HDFS数据：
```bash
hdfs dfs -copyToLocal /user/root/orders /backup/orders
```
- 定期备份Elasticsearch索引：
```bash
curl -X POST "localhost:9200/_snapshot/my_backup/snapshot_1?wait_for_completion=true"
```

### 2. 日志管理
- 定期清理容器日志：
```bash
docker system prune --volumes --force
```
- 定期清理Logstash和Elasticsearch日志

### 3. 性能优化
- 根据业务需求调整各组件的配置参数
- 监控系统性能，及时调整资源分配

## 联系信息

- 项目负责人：<负责人姓名>
- 联系方式：<邮箱或电话>
- 项目地址：<项目Git地址>

## 许可证

本项目采用<许可证类型>许可证，详细信息请参考LICENSE文件。
