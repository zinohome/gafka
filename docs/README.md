# Gafka 项目文档

欢迎来到 Gafka 项目文档！Gafka 是一个用 Go 语言实现的 Apache Kafka 兼容的消息流处理平台。

## 文档索引

### 核心文档

1. **[架构设计文档](./architecture.md)**
   - 系统整体架构
   - 核心组件设计
   - 技术选型
   - 性能目标

2. **[API 设计文档](./api.md)**
   - Kafka 协议 API
   - RESTful API（Web Console）
   - gRPC API（内部通信）
   - 错误码定义

3. **[实现计划](./implementation-plan.md)**
   - 分阶段实现计划
   - 任务清单
   - 时间估算
   - 里程碑

### 快速开始

#### 安装

```bash
# 克隆项目
git clone https://github.com/your-org/gafka.git
cd gafka

# 构建
make build

# 运行 Broker
./bin/gafka-broker --config config/broker.yaml
```

#### 基本使用

```bash
# 创建 Topic
./bin/gafka-cli topic create test-topic --partitions 3

# 发送消息
./bin/gafka-cli producer test-topic --message "Hello Gafka"

# 消费消息
./bin/gafka-cli consumer test-topic --group test-group
```

### 项目状态

**当前阶段**: 项目设计阶段

- [x] 架构设计
- [x] API 设计
- [ ] 阶段 1: MVP 实现
- [ ] 阶段 2: 多 Partition 支持
- [ ] 阶段 3: 集群和副本
- [ ] 阶段 4: Consumer Group
- [ ] 阶段 5: Web Console
- [ ] 阶段 6: 优化和扩展

### 参考资源

- [Apache Kafka 官方文档](https://kafka.apache.org/documentation/)
- [Kafka Protocol Specification](https://kafka.apache.org/protocol.html)
- [Redpanda 项目](https://github.com/redpanda-data/redpanda)
- [Redpanda Console](https://github.com/redpanda-data/console)

### 贡献指南

欢迎贡献代码！请查看 [CONTRIBUTING.md](../CONTRIBUTING.md) 了解详细信息。

### 许可证

本项目采用 [Apache License 2.0](../LICENSE) 许可证。

---

**注意**: 本文档会随着项目进展持续更新。

