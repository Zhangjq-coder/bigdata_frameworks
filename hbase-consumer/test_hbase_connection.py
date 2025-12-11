#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
测试HBase连接
"""

import happybase
import time

HBASE_HOST = 'localhost'

def test_hbase_connection():
    """
    测试HBase连接，尝试多次连接
    """
    for attempt in range(3):
        try:
            print(f"尝试连接 {attempt+1}/3: {HBASE_HOST}:9090")
            # 增加超时时间，启用自动刷新
            connection = happybase.Connection(
                HBASE_HOST, 
                port=9090,
                timeout=60,  # 增加超时时间到60秒
                autoconnect=True,
                table_prefix_separator=b'_',
                compat='0.98'
            )
            print("连接成功!")
            
            # 简单的表列表操作
            try:
                print("尝试获取表列表...")
                print("等待5秒后执行表列表操作...")
                time.sleep(5)  # 等待HBase稳定
                
                # 修复：tables()方法不支持timeout参数
                tables = connection.tables()
                print(f"HBase中的表: {tables}")
                
                # 尝试查看特定表信息
                if tables:
                    print(f"\n尝试查看表 {tables[0]} 的信息...")
                    # 修复：使用正确的方式检查表的列族 - 通过table对象获取
                    table = connection.table(tables[0])
                    # 注意：happybase不直接提供获取列族的方法，我们可以通过scan或其他操作间接验证
                    print(f"成功获取表 {tables[0]} 对象")
                    print("尝试执行简单的scan操作...")
                    # 执行简单的scan来验证表可访问
                    rows = table.scan(limit=1)
                    print(f"表 {tables[0]} 可访问，扫描结果: {list(rows)}")
                else:
                    print("HBase中没有表")
                    # 尝试创建测试表
                    print("尝试创建测试表 'test_table'...")
                    connection.create_table(
                        'test_table',
                        {b'cf': {}}
                    )
                    print("测试表创建成功!")
                    tables = connection.tables()
                    print(f"更新后的表列表: {tables}")
            except Exception as e:
                print(f"获取表列表失败: {e}")
                import traceback
                traceback.print_exc()
                print("但基本连接已建立")
            
            connection.close()
            print("连接已关闭")
            return True
        except Exception as e:
            print(f"连接失败: {e}")
            import traceback
            traceback.print_exc()
            if attempt < 2:
                print("等待10秒后重试...")
                time.sleep(10)
    return False

if __name__ == "__main__":
    test_hbase_connection()
