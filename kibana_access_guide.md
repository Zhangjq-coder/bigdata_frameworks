# Kibana访问指南

## 一、访问Kibana

### 1. 验证服务状态

首先验证所有服务是否正常运行：

```bash
docker-compose ps
```

确保以下服务状态为"Running"：
- kibana
- elasticsearch
- kafka
- hive-server

### 2. 打开Kibana界面

在浏览器中输入以下URL访问Kibana：

```
http://localhost:5601
```

### 3. 验证服务端口

如果无法访问，可以使用以下命令检查端口映射：

```bash
docker port kibana
```

预期输出：
```
5601/tcp -> 0.0.0.0:5601
```

## 二、设置Kibana

### 1. 创建索引模式

项目已经自动创建了索引模式，您可以通过以下方式验证：

1. 在左侧导航栏中点击"Management"（管理）
2. 选择"Index Patterns"（索引模式）
3. 确认存在名为`ecommerce_orders*`的索引模式
4. 点击该索引模式确认时间字段为`order_time`

### 2. 创建可视化图表

由于导入功能存在兼容性问题，建议手动创建可视化图表：

#### 订单按类别分布（饼图）

1. 在左侧导航栏中点击"Visualize"（可视化）
2. 点击"Create visualization"（创建可视化）
3. 选择"Pie"（饼图）
4. 选择索引模式 `ecommerce_orders*`
5. 在"Metrics & Axes"中：
   - Metric: Count
   - Buckets: Split slices -> Terms -> category.keyword -> Top 10
6. 点击"Apply changes"
7. 保存为"订单按类别分布"

#### 分类销售额（柱状图）

1. 在左侧导航栏中点击"Visualize"（可视化）
2. 点击"Create visualization"（创建可视化）
3. 选择"Vertical bar"（垂直柱状图）
4. 选择索引模式 `ecommerce_orders*`
5. 在"Metrics & Axes"中：
   - Y-axis: Sum -> gmv
   - X-axis: Terms -> category.keyword -> Top 10
6. 点击"Apply changes"
7. 保存为"分类销售额"

#### 订单数量与GMV趋势（折线图）

1. 在左侧导航栏中点击"Visualize"（可视化）
2. 点击"Create visualization"（创建可视化）
3. 选择"Line"（折线图）
4. 选择索引模式 `ecommerce_orders*`
5. 在"Metrics & Axes"中：
   - Y-axis #1: Count
   - Y-axis #2: Sum -> gmv
   - X-axis: Date Histogram -> order_time -> Auto
6. 点击"Apply changes"
7. 保存为"订单趋势"

## 三、创建Kibana仪表盘

### 1. 创建新的仪表盘

1. 在左侧导航栏中点击"Dashboard"（仪表盘）
2. 点击"Create new dashboard"（创建新仪表盘）
3. 点击"Add from library"（从库中添加）
4. 依次添加刚才创建的三个可视化图表：
   - 订单按类别分布
   - 分类销售额
   - 订单趋势
5. 调整图表位置和大小
6. 保存仪表盘为"电商订单实时分析面板"

### 2. 仪表盘内容

该仪表盘包含以下可视化图表：

1. **订单按类别分布（饼图）**：显示不同类别订单的占比
2. **分类销售额（柱状图）**：比较不同类别的销售额
3. **订单数量与GMV趋势（折线图）**：展示订单数量和GMV随时间的变化

### 3. 实时数据更新

Kibana仪表盘会自动刷新，实时显示最新的订单数据。你可以通过以下方式调整刷新频率：

1. 点击右上角的刷新按钮
2. 选择刷新频率（如5秒、10秒、30秒等）
3. 或选择"Off"手动刷新

## 四、截图要求

### 1. 仪表盘截图

- 确保整个仪表盘可见
- 包含所有可视化图表
- 确保数据已显示

### 2. 图表详情截图

可以选择性地对单个图表进行放大查看和截图，以便更清晰地展示数据细节。

## 五、自定义Kibana

### 1. 创建新的可视化

你可以根据需要创建自定义可视化：

1. 在左侧导航栏中点击"Visualize"（可视化）
2. 点击"Create visualization"（创建可视化）
3. 选择可视化类型（如饼图、柱状图、折线图等）
4. 选择索引模式 `ecommerce_orders*`
5. 配置可视化参数
6. 点击"Save"保存

### 2. 修改现有仪表盘

你可以修改现有仪表盘，添加或删除可视化图表：

1. 打开仪表盘
2. 点击右上角的"Edit"（编辑）按钮
3. 点击"Add"（添加）按钮添加新的可视化
4. 或点击图表右上角的"×"删除图表
5. 调整图表位置和大小
6. 点击"Save"保存修改

## 六、Kibana常用功能

### 1. Discover（发现）

用于浏览和搜索原始数据：
- 在左侧导航栏中点击"Discover"（发现）
- 选择索引模式 `ecommerce_orders*`
- 使用搜索栏进行关键字搜索
- 调整时间范围查看特定时间段的数据

### 2. Dev Tools（开发工具）

用于直接执行Elasticsearch API请求：
- 在左侧导航栏中点击"Dev Tools"（开发工具）
- 在Console中输入Elasticsearch查询语句
- 点击绿色箭头执行查询
- 查看响应结果

### 3. Management（管理）

用于管理Kibana配置：
- 索引模式管理
- 已保存对象管理
- 角色和用户管理
- 高级设置

## 七、注意事项

1. **数据延迟**：由于数据需要从Kafka经过Logstash处理后才能写入Elasticsearch，因此Kibana中显示的数据可能会有几秒的延迟
2. **索引刷新**：Elasticsearch默认每1秒刷新一次索引，确保数据可见
3. **时间范围**：确保Kibana中的时间范围设置包含当前生成的数据时间
4. **数据量**：如果可视化图表中没有数据，可能是生成的数据量不足，可以等待一段时间后再查看
5. **手动创建**：由于导入功能存在兼容性问题，建议手动创建可视化和仪表盘
6. **保存对象**：创建完可视化和仪表盘后记得保存，以便后续使用

## 八、退出Kibana

直接关闭浏览器标签页即可退出Kibana。Kibana服务会继续在后台运行，不需要手动停止。