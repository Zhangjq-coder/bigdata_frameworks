#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Elasticsearch索引模板创建脚本
用于定义订单索引的映射结构
"""

from elasticsearch import Elasticsearch

# Elasticsearch客户端配置
ES_HOST = 'localhost'
ES_PORT = 9200

# 索引模板配置
INDEX_TEMPLATE = {
    "index_patterns": ["ecommerce_orders-*"],
    "settings": {
        "number_of_shards": 1,
        "number_of_replicas": 0,
        "refresh_interval": "1s"
    },
    "mappings": {
        "properties": {
            "order_id": {
                "type": "keyword"
            },
            "user_id": {
                "type": "keyword"
            },
            "product_id": {
                "type": "keyword"
            },
            "category": {
                "type": "keyword"
            },
            "price": {
                "type": "float"
            },
            "quantity": {
                "type": "integer"
            },
            "gmv": {
                "type": "float"
            },
            "order_time": {
                "type": "date",
                "format": "strict_date_optional_time||epoch_millis"
            },
            "status": {
                "type": "keyword"
            }
        }
    }
}

def main():
    """
    主函数：连接Elasticsearch并创建索引模板
    """
    try:
        # 创建Elasticsearch客户端 - 兼容新版客户端
        es = Elasticsearch(
            hosts=[{"host": ES_HOST, "port": ES_PORT, "scheme": "http"}]
        )
        
        # 检查Elasticsearch是否可用
        if es.ping():
            print("成功连接到Elasticsearch")
            
            # 创建索引模板
            es.indices.put_template(name="ecommerce_orders_template", body=INDEX_TEMPLATE)
            print("成功创建索引模板：ecommerce_orders_template")
        else:
            print("无法连接到Elasticsearch，请检查服务是否运行")
    except Exception as e:
        print(f"创建索引模板时出错：{str(e)}")

if __name__ == "__main__":
    main()
