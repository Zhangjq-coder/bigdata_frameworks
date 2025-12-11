#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
电商订单数据生成程序
持续随机生成订单数据并写入Kafka消息队列
"""

import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer

# Kafka配置
KAFKA_BOOTSTRAP_SERVERS = ['localhost:9093']
KAFKA_TOPIC = 'ecommerce_orders'

# 订单生成配置
ORDER_GENERATION_INTERVAL = 2  # 订单生成间隔（秒）
MAX_ORDERS_PER_BATCH = 5  # 每批次最大订单数

# 商品类别列表
CATEGORIES = ['electronics', 'clothing', 'home', 'books', 'sports', 'toys', 'beauty', 'food']

# 订单状态列表
ORDER_STATUS = ['CREATED', 'PAID', 'SHIPPED', 'DELIVERED', 'CANCELLED']

# 生成随机订单数据
def generate_order():
    """
    生成随机订单数据
    
    Returns:
        dict: 包含订单信息的字典
    """
    order_id = f"ORD{random.randint(1000000, 9999999)}"
    user_id = f"USER{random.randint(10000, 99999)}"
    product_id = f"PROD{random.randint(100000, 999999)}"
    category = random.choice(CATEGORIES)
    price = round(random.uniform(10.0, 1000.0), 2)
    quantity = random.randint(1, 10)
    order_time = datetime.now().isoformat()
    status = random.choice(ORDER_STATUS)
    
    # 计算GMV
    gmv = round(price * quantity, 2)
    
    return {
        "order_id": order_id,
        "user_id": user_id,
        "product_id": product_id,
        "category": category,
        "price": price,
        "quantity": quantity,
        "gmv": gmv,
        "order_time": order_time,
        "status": status
    }

# 主函数
def main():
    """
    主函数，持续生成订单数据并发送到Kafka
    """
    # 创建Kafka生产者
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    print("订单生成程序已启动，开始向Kafka发送订单数据...")
    
    try:
        while True:
            # 批量生成订单数据
            orders_batch = []
            batch_size = random.randint(1, MAX_ORDERS_PER_BATCH)
            
            for _ in range(batch_size):
                order = generate_order()
                orders_batch.append(order)
            
            # 批量发送到Kafka
            for order in orders_batch:
                producer.send(KAFKA_TOPIC, value=order)
            
            # 打印生成的订单信息
            print(f"批量发送 {len(orders_batch)} 个订单到Kafka")
            for order in orders_batch:
                print(f"  订单: {order['order_id']} | {order['category']} | {order['price']} | {order['status']}")
            
            # 固定延迟
            time.sleep(ORDER_GENERATION_INTERVAL)
    except KeyboardInterrupt:
        print("\n订单生成程序已停止")
    finally:
        # 关闭生产者
        producer.close()

if __name__ == "__main__":
    main()
