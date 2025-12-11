#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Kafka订单数据消费者，将数据写入HDFS
"""

import json
from datetime import datetime
from kafka import KafkaConsumer
from hdfs import InsecureClient
import time
import os
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# Kafka配置
KAFKA_BOOTSTRAP_SERVERS = ['localhost:9093']
KAFKA_TOPIC = 'ecommerce_orders'
KAFKA_GROUP_ID = 'hdfs_orders_consumer_v3'

# HDFS配置
HDFS_URL = 'http://localhost:9870'
HDFS_USER = 'root'
HDFS_OUTPUT_PATH = '/user/root/orders'
HDFS_HOST = 'localhost'  # 强制使用namenode的地址

# 批处理配置
BATCH_SIZE = 10
FLUSH_INTERVAL = 2  # 秒
NO_MESSAGE_TIMEOUT = 30  # 秒，无消息超时时间

def init_hdfs_directory():
    """
    初始化HDFS目录
    """
    client = InsecureClient(HDFS_URL, user=HDFS_USER)
    try:
        if not client.status(HDFS_OUTPUT_PATH, strict=False):
            client.makedirs(HDFS_OUTPUT_PATH)
            print(f"成功创建HDFS目录：{HDFS_OUTPUT_PATH}")
        else:
            print(f"HDFS目录已存在：{HDFS_OUTPUT_PATH}")
    except Exception as e:
        print(f"初始化HDFS目录失败：{e}")
        raise

def write_batch_to_hdfs(client, batch_data, batch_timestamp):
    """
    将批处理数据写入HDFS
    
    Args:
        client: HDFS客户端
        batch_data: 批处理数据列表
        batch_timestamp: 批次时间戳
    """
    # 为每条订单数据写入对应的分区目录
    # 按order_date字段分组数据
    orders_by_date = {}
    for order in batch_data:
        # 从order_time中提取日期部分作为分区键
        order_time = order.get('order_time')
        if order_time:
            # 解析order_time，格式为'2025-12-08T14:23:32.093919'
            order_date = order_time.split('T')[0]
            if order_date not in orders_by_date:
                orders_by_date[order_date] = []
            orders_by_date[order_date].append(order)
    
    # 写入每个日期分区
    for order_date, orders in orders_by_date.items():
        # 生成分区目录路径：/user/root/orders/order_date=2025-12-08
        partition_path = f"{HDFS_OUTPUT_PATH}/order_date={order_date}"
        # 生成文件名：orders_YYYYMMDD_HHmmSS.json
        file_name = f"orders_{batch_timestamp.strftime('%Y%m%d_%H%M%S')}.json"
        # 完整文件路径
        file_path = f"{partition_path}/{file_name}"
        
        # 确保分区目录存在
        if not client.status(partition_path, strict=False):
            client.makedirs(partition_path)
        
        # 将数据转换为JSON字符串，每行一条记录
        json_lines = [json.dumps(order) for order in orders]
        content = '\n'.join(json_lines)
        
        # 写入HDFS
        try:
            # 使用overwrite=True参数避免文件已存在的问题
            with client.write(file_path, overwrite=True, encoding='utf-8') as writer:
                writer.write(content)
            print(f"成功写入{len(orders)}条记录到HDFS：{file_path}")
        except Exception as e:
            print(f"写入HDFS失败：{e}")
            return False
    
    return True

def main():
    """
    主函数：从Kafka消费数据并写入HDFS
    """
    # 初始化HDFS目录
    init_hdfs_directory()
    
    # 创建Kafka消费者
    print("正在创建Kafka消费者...")
    print(f"Kafka Bootstrap Servers: {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Kafka Topic: {KAFKA_TOPIC}")
    print(f"Kafka Group ID: {KAFKA_GROUP_ID}")
    
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=KAFKA_GROUP_ID,
        auto_offset_reset='earliest',
        value_deserializer=lambda v: json.loads(v.decode('utf-8')),
        enable_auto_commit=True,  # 启用自动提交
        auto_commit_interval_ms=1000  # 自动提交间隔
    )
    print("Kafka消费者创建成功")
    
    # 获取Kafka主题信息
    topics = consumer.topics()
    print(f"可用Kafka主题: {topics}")
    
    # 创建自定义会话，处理datanode地址解析
    print("正在创建HDFS客户端...")
    print(f"HDFS URL: {HDFS_URL}")
    print(f"HDFS User: {HDFS_USER}")
    
    # 创建一个会话，用于重定向处理
    session = requests.Session()
    
    # 配置重试策略
    retry_strategy = Retry(
        total=3,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["HEAD", "GET", "OPTIONS", "PUT", "POST", "DELETE"],
        backoff_factor=1
    )
    
    # 添加datanode地址重写机制
    def datanode_redirect_hook(response, *args, **kwargs):
        """
        处理HDFS重定向，将容器ID替换为localhost
        """
        if response.is_redirect and 'location' in response.headers:
            location = response.headers['location']
            # 检测是否是指向datanode的重定向，通常包含容器ID（12位或16位十六进制数）
            import re
            datanode_id_pattern = r'http://([0-9a-f]{12,16}):9864'
            if re.search(datanode_id_pattern, location):
                # 将datanode容器ID替换为localhost，使用宿主机映射的端口
                new_location = re.sub(datanode_id_pattern, 'http://localhost:9864', location)
                response.headers['location'] = new_location
                print(f"重写HDFS重定向地址: {location} -> {new_location}")
        return response
    
    session.hooks['response'] = datanode_redirect_hook
    
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    
    # 创建HDFS客户端，不使用hosts参数，而是通过自定义会话处理
    hdfs_client = InsecureClient(
        HDFS_URL, 
        user=HDFS_USER,
        timeout=30,  # 增加超时时间
        session=session  # 使用自定义会话
    )
    print("HDFS客户端创建成功")
    
    # 测试HDFS连接
    try:
        hdfs_client.status('/')
        print("HDFS连接测试成功")
    except Exception as e:
        print(f"HDFS连接测试失败：{e}")
    
    # 初始化批处理数据
    batch_data = []
    last_flush_time = time.time()
    last_message_time = time.time()  # 记录最后收到消息的时间
    
    print("HDFS消费者已启动，开始从Kafka消费订单数据...")
    print(f"无消息超时设置: {NO_MESSAGE_TIMEOUT}秒")
    
    message_count = 0
    try:
        while True:
            # 使用poll方法获取消息，超时时间设为1秒
            messages = consumer.poll(timeout_ms=1000)
            
            # 检查是否有消息
            if messages:
                for tp, msgs in messages.items():
                    for message in msgs:
                        message_count += 1
                        last_message_time = time.time()  # 更新最后收到消息的时间
                        print(f"接收到Kafka消息 #{message_count}，偏移量: {message.offset}")
                        order = message.value
                        print(f"订单数据: {order}")
                        
                        # 添加到批处理数据
                        batch_data.append(order)
            else:
                # 没有新消息，检查超时
                current_time = time.time()
                if current_time - last_message_time > NO_MESSAGE_TIMEOUT:
                    print(f"超过{NO_MESSAGE_TIMEOUT}秒没有收到新订单消息，准备停止程序...")
                    # 写入剩余数据
                    if batch_data:
                        print(f"写入剩余{len(batch_data)}条记录到HDFS...")
                        write_batch_to_hdfs(hdfs_client, batch_data, datetime.now())
                    print("程序已停止")
                    consumer.close()
                    exit(0)
            
            # 检查是否需要刷新到HDFS
            current_time = time.time()
            if len(batch_data) >= BATCH_SIZE or current_time - last_flush_time >= FLUSH_INTERVAL:
                if batch_data:
                    print(f"准备写入{len(batch_data)}条记录到HDFS...")
                    write_batch_to_hdfs(hdfs_client, batch_data, datetime.now())
                    batch_data.clear()
                    last_flush_time = current_time
            
    except KeyboardInterrupt:
        print("\nHDFS消费者已停止")
    except Exception as e:
        print(f"\nHDFS消费者发生错误：{e}")
        import traceback
        traceback.print_exc()
    finally:
        # 关闭资源前，将剩余数据写入HDFS
        if batch_data:
            print(f"关闭前写入剩余{len(batch_data)}条记录到HDFS...")
            write_batch_to_hdfs(hdfs_client, batch_data, datetime.now())
        
        print(f"总共处理了{message_count}条消息")
        print("正在关闭资源...")
        consumer.close()
        print("资源已关闭")

if __name__ == "__main__":
    main()
