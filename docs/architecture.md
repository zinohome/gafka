# Gafka - Kafka 克隆架构设计文档

## 1. 项目概述

Gafka 是一个用 Go 语言实现的 Apache Kafka 兼容的消息流处理平台。项目旨在提供一个高性能、易部署、易运维的分布式消息队列系统，同时提供现代化的 Web 管理控制台。

### 1.1 设计目标

- **Kafka 协议兼容**：完全兼容 Kafka 0.10+ 协议
- **高性能**：利用 Go 的并发特性实现高吞吐量
- **易部署**：单二进制文件，无需 JVM 和 ZooKeeper
- **Web 控制台**：提供类似 Redpanda Console 的现代化管理界面
- **可扩展性**：支持集群部署和水平扩展

### 1.2 技术栈

- **后端语言**：Go 1.21+
- **存储引擎**：BadgerDB / RocksDB（可选）
- **Web 框架**：Gin / Echo
- **前端框架**：React + TypeScript
- **协议实现**：Kafka 二进制协议
- **RPC 框架**：gRPC（内部通信）

## 2. 系统架构

### 2.1 整体架构图

```
┌─────────────────────────────────────────────────────────────┐
│                      Client Applications                      │
│              (Kafka Clients - Producer/Consumer)              │
└───────────────────────┬─────────────────────────────────────┘
                        │ Kafka Protocol
                        │
┌───────────────────────▼─────────────────────────────────────┐
│                    Gafka Broker Cluster                       │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐      │
│  │   Broker 1   │  │   Broker 2   │  │   Broker 3   │      │
│  │              │  │              │  │              │      │
│  │ ┌──────────┐ │  │ ┌──────────┐ │  │ ┌──────────┐ │      │
│  │ │ Metadata │ │  │ │ Metadata │ │  │ │ Metadata │ │      │
│  │ │  Store   │◄─┼──┼─┤  Store   │◄─┼──┼─┤  Store   │ │      │
│  │ └──────────┘ │  │ └──────────┘ │  │ └──────────┘ │      │
│  │              │  │              │  │              │      │
│  │ ┌──────────┐ │  │ ┌──────────┐ │  │ ┌──────────┐ │      │
│  │ │  Log     │ │  │ │  Log     │ │  │ │  Log     │ │      │
│  │ │  Store   │ │  │ │  Store   │ │  │ │  Store   │ │      │
│  │ └──────────┘ │  │ └──────────┘ │  │ └──────────┘ │      │
│  └──────────────┘  └──────────────┘  └──────────────┘      │
│         │                │                │                  │
│         └────────────────┼────────────────┘                  │
│                          │ gRPC                              │
│                          │                                   │
└──────────────────────────┼───────────────────────────────────┘
                           │
                           │ HTTP/REST
┌──────────────────────────▼───────────────────────────────────┐
│                    Web Console (React)                        │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐      │
│  │   Topics     │  │  Consumers   │  │   Messages   │      │
│  │  Management  │  │   Groups     │  │   Browser    │      │
│  └──────────────┘  └──────────────┘  └──────────────┘      │
└───────────────────────────────────────────────────────────────┘
```

### 2.2 核心组件

#### 2.2.1 Broker 节点

每个 Broker 节点包含以下核心模块：

1. **网络层（Network Layer）**
   - Kafka 协议解析器
   - 请求路由和分发
   - 连接管理

2. **元数据管理（Metadata Manager）**
   - Topic 元数据
   - Partition 分配
   - Broker 集群信息
   - 配置管理

3. **日志存储（Log Store）**
   - 消息持久化
   - Segment 管理
   - 索引维护
   - 压缩策略

4. **副本管理（Replication Manager）**
   - Leader/Follower 选举
   - 数据同步
   - ISR（In-Sync Replicas）管理

5. **协调服务（Coordinator）**
   - Consumer Group 协调
   - Transaction Coordinator
   - Group Membership 管理

6. **API 服务（API Server）**
   - RESTful API（供 Web Console 使用）
   - gRPC 服务（内部通信）

## 3. 核心模块详细设计

### 3.1 网络层（Network Layer）

#### 3.1.1 Kafka 协议实现

```go
// 协议包结构
type RequestHeader struct {
    APIKey        int16
    APIVersion    int16
    CorrelationID int32
    ClientID      string
}

type ResponseHeader struct {
    CorrelationID int32
}
```

**需要实现的 API**：
- Metadata (API Key: 3)
- Produce (API Key: 0)
- Fetch (API Key: 1)
- ListOffsets (API Key: 2)
- CreateTopics (API Key: 19)
- DeleteTopics (API Key: 20)
- DescribeTopics (API Key: 29)
- JoinGroup (API Key: 11)
- SyncGroup (API Key: 14)
- Heartbeat (API Key: 12)
- LeaveGroup (API Key: 13)
- OffsetCommit (API Key: 8)
- OffsetFetch (API Key: 9)

#### 3.1.2 连接管理

- 支持多路复用（每个连接多个请求）
- 请求队列和响应队列
- 连接池管理
- 超时和重试机制

### 3.2 元数据管理（Metadata Manager）

#### 3.2.1 数据结构

```go
type TopicMetadata struct {
    Name       string
    Partitions []PartitionMetadata
    Config     map[string]string
}

type PartitionMetadata struct {
    ID           int32
    Leader       int32  // Broker ID
    Replicas     []int32
    ISR          []int32
    OfflineReplicas []int32
}
```

#### 3.2.2 元数据存储

- 使用 Raft 共识算法实现分布式元数据一致性
- 或使用 etcd/Consul 作为元数据存储后端
- 支持元数据缓存和快速查询

### 3.3 日志存储（Log Store）

#### 3.3.1 存储结构

```
data/
  └── topics/
      └── {topic-name}/
          └── {partition-id}/
              ├── 00000000000000000000.log
              ├── 00000000000000000000.index
              ├── 00000000000000000000.timeindex
              ├── 00000000000100000000.log
              ├── 00000000000100000000.index
              └── ...
```

#### 3.3.2 Segment 管理

- **日志段（Log Segment）**：固定大小（如 1GB）或时间滚动
- **索引文件**：
  - Offset Index：offset -> 物理位置
  - Time Index：timestamp -> offset
- **压缩策略**：
  - 无压缩
  - GZIP
  - Snappy
  - LZ4

#### 3.3.3 存储引擎选择

**选项 1：BadgerDB**
- 纯 Go 实现
- 高性能 LSM 树
- 事务支持

**选项 2：RocksDB（通过 CGO）**
- 成熟稳定
- 性能优异
- 需要 CGO

**选项 3：自定义实现**
- 完全控制
- 针对 Kafka 场景优化

### 3.4 副本管理（Replication Manager）

#### 3.4.1 Leader 选举

- 使用 Raft 或基于 ZooKeeper 的选举
- 支持 Controller 节点选举
- Leader 故障自动切换

#### 3.4.2 数据同步

- Follower 从 Leader 拉取数据
- ISR 列表维护
- 同步确认机制
- 延迟副本处理

### 3.5 协调服务（Coordinator）

#### 3.5.1 Consumer Group 协调

- Group Coordinator 分配
- Member 注册和心跳
- Rebalance 触发和管理
- Partition 分配策略：
  - Range
  - RoundRobin
  - Sticky
  - Cooperative Sticky

#### 3.5.2 Offset 管理

- Offset 存储（内部 Topic：__consumer_offsets）
- Offset Commit 处理
- Offset Fetch 处理

## 4. Web Console 设计

### 4.1 功能模块

参考 Redpanda Console，实现以下功能：

#### 4.1.1 Topics 管理
- Topic 列表展示
- 创建/删除 Topic
- Topic 配置管理
- Partition 详情
- 消息浏览和搜索
- 消息生产和消费测试

#### 4.1.2 Consumer Groups
- Consumer Group 列表
- Group 详情（Members、Lag、Offset）
- Group 重置 Offset
- Group 删除

#### 4.1.3 Brokers
- Broker 列表和状态
- Broker 配置
- 集群拓扑图
- 性能指标监控

#### 4.1.4 监控和指标
- 吞吐量监控
- 延迟监控
- 存储使用情况
- 系统资源监控

#### 4.1.5 消息浏览器
- 按 Topic/Partition 浏览消息
- 消息内容查看（支持 JSON、Avro、Protobuf）
- 消息搜索和过滤
- 消息时间线

### 4.2 技术架构

#### 4.2.1 前端技术栈

```
React 18+
├── TypeScript
├── React Router (路由)
├── React Query (数据获取)
├── Zustand / Redux (状态管理)
├── Ant Design / Material-UI (UI 组件)
├── Recharts / ECharts (图表)
└── WebSocket (实时更新)
```

#### 4.2.2 后端 API 设计

**RESTful API 端点**：

```
GET    /api/v1/topics                    # 获取 Topic 列表
POST   /api/v1/topics                    # 创建 Topic
GET    /api/v1/topics/:name              # 获取 Topic 详情
DELETE /api/v1/topics/:name              # 删除 Topic
GET    /api/v1/topics/:name/partitions   # 获取 Partition 列表
GET    /api/v1/topics/:name/messages     # 获取消息
POST   /api/v1/topics/:name/messages     # 发送消息

GET    /api/v1/consumers                 # 获取 Consumer Group 列表
GET    /api/v1/consumers/:group          # 获取 Group 详情
DELETE /api/v1/consumers/:group         # 删除 Group
POST   /api/v1/consumers/:group/reset    # 重置 Offset

GET    /api/v1/brokers                   # 获取 Broker 列表
GET    /api/v1/brokers/:id               # 获取 Broker 详情
GET    /api/v1/brokers/:id/metrics       # 获取 Broker 指标

GET    /api/v1/metrics                  # 获取集群指标
GET    /api/v1/cluster                  # 获取集群信息

WS     /ws                               # WebSocket 连接（实时更新）
```

### 4.3 UI/UX 设计参考

参考 Redpanda Console 的设计风格：
- 现代化的深色/浅色主题
- 响应式布局
- 实时数据更新
- 直观的图表和可视化
- 友好的错误提示

## 5. 项目结构

```
gafka/
├── cmd/
│   ├── broker/              # Broker 主程序
│   └── console/             # Web Console 后端服务
├── internal/
│   ├── broker/              # Broker 核心实现
│   │   ├── network/         # 网络层
│   │   ├── metadata/        # 元数据管理
│   │   ├── log/             # 日志存储
│   │   ├── replication/     # 副本管理
│   │   ├── coordinator/     # 协调服务
│   │   └── api/             # REST/gRPC API
│   ├── protocol/            # Kafka 协议实现
│   │   ├── request/         # 请求类型
│   │   ├── response/        # 响应类型
│   │   └── codec/           # 编解码器
│   └── storage/             # 存储抽象层
│       ├── badger/          # BadgerDB 实现
│       └── rocksdb/         # RocksDB 实现
├── pkg/
│   ├── client/              # Kafka 客户端库
│   └── utils/               # 工具函数
├── web/                     # Web Console 前端
│   ├── public/
│   ├── src/
│   │   ├── components/
│   │   ├── pages/
│   │   ├── services/
│   │   └── stores/
│   └── package.json
├── docs/                    # 文档目录
│   ├── architecture.md      # 本文档
│   ├── api.md               # API 文档
│   └── deployment.md        # 部署文档
├── tests/                   # 测试文件
├── scripts/                 # 构建和部署脚本
├── go.mod
├── go.sum
└── README.md
```

## 6. 实现计划

### 6.1 第一阶段：核心 Broker（MVP）

1. **网络层基础**
   - TCP 服务器
   - 请求/响应框架
   - 基础协议解析

2. **单节点存储**
   - 日志存储实现
   - Segment 管理
   - 基础索引

3. **基础 API**
   - Metadata API
   - Produce API
   - Fetch API

4. **单 Topic/单 Partition 支持**

### 6.2 第二阶段：多 Partition 和元数据

1. **元数据管理**
   - Topic 和 Partition 元数据
   - 元数据存储

2. **多 Partition 支持**
   - Partition 路由
   - 负载均衡

3. **扩展 API**
   - CreateTopics
   - DescribeTopics
   - ListOffsets

### 6.3 第三阶段：集群和副本

1. **集群支持**
   - 多 Broker 协调
   - 服务发现

2. **副本机制**
   - Leader/Follower
   - 数据同步
   - ISR 管理

3. **故障恢复**
   - Leader 选举
   - 数据修复

### 6.4 第四阶段：Consumer Group

1. **Group Coordinator**
   - Group 管理
   - Member 注册

2. **Rebalance**
   - 分配策略
   - Rebalance 流程

3. **Offset 管理**
   - Offset Commit
   - Offset Fetch

### 6.5 第五阶段：Web Console

1. **后端 API**
   - RESTful API 实现
   - WebSocket 支持

2. **前端开发**
   - 基础 UI 框架
   - Topics 管理界面
   - Consumer Groups 界面
   - 监控面板

3. **功能完善**
   - 消息浏览器
   - 性能监控
   - 配置管理

### 6.6 第六阶段：优化和扩展

1. **性能优化**
   - 零拷贝
   - 批量处理
   - 缓存优化

2. **高级特性**
   - 事务支持
   - 压缩
   - 配额管理

3. **运维工具**
   - 管理 CLI
   - 监控集成
   - 日志分析

## 7. 性能目标

- **吞吐量**：单 Broker 支持 100K+ messages/sec
- **延迟**：P99 延迟 < 10ms（本地）
- **存储**：支持 TB 级数据
- **并发**：支持 10K+ 并发连接

## 8. 兼容性

### 8.1 Kafka 协议兼容

- 支持 Kafka 0.10+ 协议版本
- 兼容主流 Kafka 客户端库
- 支持 Kafka Connect
- 支持 Kafka Streams（可选）

### 8.2 客户端兼容性测试

- Java Kafka Client
- Go Sarama
- Python kafka-python
- Node.js kafkajs

## 9. 部署和运维

### 9.1 部署方式

- **单机部署**：单二进制文件
- **Docker 部署**：Docker 镜像
- **Kubernetes**：Helm Chart
- **云原生**：支持云平台部署

### 9.2 配置管理

- 配置文件（YAML/TOML）
- 环境变量
- 动态配置（通过 API）

### 9.3 监控和日志

- Prometheus 指标导出
- 结构化日志（JSON）
- 健康检查端点
- 性能分析支持

## 10. 参考资料

- [Apache Kafka 官方文档](https://kafka.apache.org/documentation/)
- [Kafka Protocol](https://kafka.apache.org/protocol.html)
- [Redpanda 项目](https://github.com/redpanda-data/redpanda)
- [Redpanda Console](https://github.com/redpanda-data/console)
- [BadgerDB](https://github.com/dgraph-io/badger)
- [Raft 算法](https://raft.github.io/)

