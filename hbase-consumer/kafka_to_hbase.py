#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Kafka订单数据消费者，将数据写入HBase
"""

import json
from datetime import datetime
from kafka import KafkaConsumer
import happybase

# Kafka配置
KAFKA_BOOTSTRAP_SERVERS = ['localhost:9093']
KAFKA_TOPIC = 'ecommerce_orders'
KAFKA_GROUP_ID = 'hbase_orders_consumer'

# HBase配置 - 使用localhost和正确的端口映射
HBASE_HOST = 'localhost'  # 从主机连接到Docker容器
HBASE_TABLE_NAME = 'ecommerce_orders'
HBASE_COLUMN_FAMILY = 'cf'

# HBase连接参数
HBASE_PORT = 9090  # 这是Docker容器映射到主机的端口
HBASE_TIMEOUT = 60000
HBASE_AUTOCONNECT = True

def init_hbase_table():
    """
    初始化HBase表
    """
    # 连接HBase，添加超时设置
    connection = happybase.Connection(
        HBASE_HOST,
        port=HBASE_PORT,
        timeout=HBASE_TIMEOUT,
        autoconnect=HBASE_AUTOCONNECT
    )
    
    try:
        # 直接尝试创建表，忽略表已存在的错误
        try:
            connection.create_table(
                HBASE_TABLE_NAME,
                {
                    HBASE_COLUMN_FAMILY: dict(max_versions=1)
                }
            )
            print(f"成功创建HBase表：{HBASE_TABLE_NAME}")
        except Exception as e:
            # 忽略表已存在的错误
            if "already exists" in str(e).lower():
                print(f"HBase表已存在：{HBASE_TABLE_NAME}")
            else:
                # 其他错误需要重新抛出
                raise
    except Exception as e:
        print(f"HBase表初始化失败：{e}")
        # 继续执行，因为后续操作可能仍能成功
        print("将尝试继续执行，可能表已存在")
    finally:
        # 关闭连接
        connection.close()

def main():
    """
    主函数：从Kafka消费数据并写入HBase
    """
    # 初始化HBase表
    init_hbase_table()
    
    # 创建Kafka消费者
    print("正在创建Kafka消费者...")
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=KAFKA_GROUP_ID,
        auto_offset_reset='latest',
        value_deserializer=lambda v: json.loads(v.decode('utf-8'))
    )
    print("Kafka消费者创建成功")
    
    # 连接HBase
    print("正在连接HBase...")
    connection = happybase.Connection(
        HBASE_HOST,
        port=HBASE_PORT,
        timeout=HBASE_TIMEOUT,
        autoconnect=HBASE_AUTOCONNECT
    )
    print("HBase连接成功")
    
    # 初始化表对象
    print("正在初始化HBase表对象...")
    table = connection.table(HBASE_TABLE_NAME)
    print("HBase表对象初始化成功")
    
    print("HBase消费者已启动，开始从Kafka消费订单数据...")
    
    try:
        for message in consumer:
            print(f"接收到Kafka消息，偏移量: {message.offset}")
            order = message.value
            print(f"订单数据: {order}")
            
            # 使用order_id作为行键
            row_key = order['order_id']
            
            # 准备HBase数据
            hbase_data = {
                f'{HBASE_COLUMN_FAMILY}:user_id': order['user_id'],
                f'{HBASE_COLUMN_FAMILY}:product_id': order['product_id'],
                f'{HBASE_COLUMN_FAMILY}:category': order['category'],
                f'{HBASE_COLUMN_FAMILY}:price': str(order['price']),
                f'{HBASE_COLUMN_FAMILY}:quantity': str(order['quantity']),
                f'{HBASE_COLUMN_FAMILY}:order_time': order['order_time'],
                f'{HBASE_COLUMN_FAMILY}:status': order['status'],
                f'{HBASE_COLUMN_FAMILY}:gmv': str(order['gmv'])
            }
            
            # 立即写入HBase，不使用批处理
            print(f"正在写入订单 {row_key} 到HBase...")
            table.put(row_key, hbase_data)
            print(f"成功写入订单到HBase：{row_key}")
            
    except KeyboardInterrupt:
        print("\nHBase消费者已停止")
    except Exception as e:
        print(f"\nHBase消费者发生错误：{e}")
        import traceback
        traceback.print_exc()
    finally:
        # 关闭资源
        print("正在关闭资源...")
        consumer.close()
        connection.close()
        print("资源已关闭")

if __name__ == "__main__":
    main()
