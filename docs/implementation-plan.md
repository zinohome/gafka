# Gafka 实现计划

## 阶段 1：MVP - 单节点基础功能（4-6 周）

### 目标
实现一个可以工作的单节点 Kafka 兼容 Broker，支持基本的消息生产和消费。

### 任务清单

#### 1.1 项目初始化（1 周）
- [ ] 创建项目结构
- [ ] 设置 Go 模块和依赖管理
- [ ] 配置构建系统（Makefile）
- [ ] 设置 CI/CD 基础配置
- [ ] 编写基础 README

#### 1.2 网络层基础（1 周）
- [ ] 实现 TCP 服务器
- [ ] 实现请求/响应框架
- [ ] 实现基础协议解析器
- [ ] 实现连接管理
- [ ] 单元测试

**关键文件**：
- `internal/broker/network/server.go`
- `internal/protocol/codec/decoder.go`
- `internal/protocol/codec/encoder.go`

#### 1.3 存储层实现（1.5 周）
- [ ] 选择存储引擎（BadgerDB 推荐）
- [ ] 实现日志段（Log Segment）结构
- [ ] 实现消息追加（Append）
- [ ] 实现消息读取（Fetch）
- [ ] 实现基础索引（Offset Index）
- [ ] 单元测试

**关键文件**：
- `internal/broker/log/store.go`
- `internal/broker/log/segment.go`
- `internal/broker/log/index.go`

#### 1.4 基础 API 实现（1.5 周）
- [ ] Metadata API
- [ ] Produce API
- [ ] Fetch API
- [ ] 错误处理
- [ ] 集成测试

**关键文件**：
- `internal/broker/api/metadata.go`
- `internal/broker/api/produce.go`
- `internal/broker/api/fetch.go`

#### 1.5 测试和文档（1 周）
- [ ] 端到端测试
- [ ] 性能基准测试
- [ ] 使用 Kafka 客户端库测试兼容性
- [ ] 编写用户文档
- [ ] 代码审查和优化

### 验收标准
- ✅ 可以启动单节点 Broker
- ✅ 支持创建单个 Topic 和 Partition
- ✅ 可以生产和消费消息
- ✅ 兼容 Kafka Java Client 基础操作
- ✅ 通过基础性能测试（1000 msg/s）

---

## 阶段 2：多 Partition 和元数据管理（4-6 周）

### 目标
支持多 Partition、Topic 管理，实现完整的元数据系统。

### 任务清单

#### 2.1 元数据管理系统（2 周）
- [ ] 设计元数据存储结构
- [ ] 实现 Topic 元数据管理
- [ ] 实现 Partition 元数据管理
- [ ] 实现 Broker 元数据管理
- [ ] 元数据持久化
- [ ] 元数据缓存

**关键文件**：
- `internal/broker/metadata/manager.go`
- `internal/broker/metadata/store.go`

#### 2.2 多 Partition 支持（1.5 周）
- [ ] Partition 路由逻辑
- [ ] 多 Partition 消息分发
- [ ] Partition 级别的存储管理
- [ ] Partition 状态管理

#### 2.3 Topic 管理 API（1 周）
- [ ] CreateTopics API
- [ ] DeleteTopics API
- [ ] DescribeTopics API
- [ ] ListTopics API（通过 Metadata）
- [ ] Topic 配置管理

**关键文件**：
- `internal/broker/api/topics.go`

#### 2.4 Offset 管理（1 周）
- [ ] ListOffsets API
- [ ] Offset 查询优化
- [ ] Time-based offset 查询

**关键文件**：
- `internal/broker/api/offsets.go`

#### 2.5 测试和优化（1 周）
- [ ] 多 Partition 测试
- [ ] 元数据一致性测试
- [ ] 性能测试
- [ ] 文档更新

### 验收标准
- ✅ 支持创建多个 Topic，每个 Topic 多个 Partition
- ✅ 消息可以正确路由到不同 Partition
- ✅ 支持 Topic 的创建和删除
- ✅ 元数据持久化并在重启后恢复
- ✅ 通过多 Partition 性能测试

---

## 阶段 3：集群和副本（6-8 周）

### 目标
实现多 Broker 集群、副本机制和故障恢复。

### 任务清单

#### 3.1 服务发现和集群协调（2 周）
- [ ] Broker 注册和发现机制
- [ ] Controller 选举（使用 Raft 或 etcd）
- [ ] 集群元数据同步
- [ ] 心跳机制

**选项 A：使用 Raft**
- 实现 Raft 共识算法
- 或使用现有库（如 HashiCorp Raft）

**选项 B：使用 etcd**
- 集成 etcd 作为协调服务
- 实现基于 etcd 的选举

**关键文件**：
- `internal/broker/cluster/coordinator.go`
- `internal/broker/cluster/discovery.go`

#### 3.2 副本机制（3 周）
- [ ] Leader/Follower 角色管理
- [ ] 数据复制协议
- [ ] ISR（In-Sync Replicas）管理
- [ ] 副本同步逻辑
- [ ] 延迟副本处理

**关键文件**：
- `internal/broker/replication/manager.go`
- `internal/broker/replication/sync.go`

#### 3.3 Leader 选举和故障恢复（2 周）
- [ ] Controller 选举
- [ ] Partition Leader 选举
- [ ] Leader 切换流程
- [ ] 故障检测
- [ ] 数据修复机制

**关键文件**：
- `internal/broker/replication/election.go`

#### 3.4 内部通信协议（1 周）
- [ ] gRPC 服务定义
- [ ] Broker 间通信实现
- [ ] 数据同步 RPC
- [ ] 元数据同步 RPC

**关键文件**：
- `internal/broker/api/grpc/server.go`
- `proto/broker.proto`

#### 3.5 测试和优化（1 周）
- [ ] 集群部署测试
- [ ] 故障恢复测试
- [ ] 数据一致性测试
- [ ] 性能测试
- [ ] 文档更新

### 验收标准
- ✅ 支持 3+ Broker 集群部署
- ✅ 支持副本复制（replication factor > 1）
- ✅ Leader 故障时自动切换
- ✅ 数据在副本间正确同步
- ✅ 通过集群稳定性测试

---

## 阶段 4：Consumer Group（4-6 周）

### 目标
实现完整的 Consumer Group 功能，包括协调、Rebalance 和 Offset 管理。

### 任务清单

#### 4.1 Group Coordinator（2 周）
- [ ] Coordinator 分配逻辑
- [ ] Group 注册和注销
- [ ] Member 注册
- [ ] 心跳机制
- [ ] Group 状态管理

**关键文件**：
- `internal/broker/coordinator/group.go`
- `internal/broker/coordinator/member.go`

#### 4.2 Rebalance 机制（2 周）
- [ ] Rebalance 触发条件
- [ ] 分配策略实现：
  - Range
  - RoundRobin
  - Sticky
- [ ] Rebalance 流程协调
- [ ] Rebalance 状态机

**关键文件**：
- `internal/broker/coordinator/rebalance.go`
- `internal/broker/coordinator/assigner.go`

#### 4.3 Offset 管理（1.5 周）
- [ ] Offset Commit API
- [ ] Offset Fetch API
- [ ] Offset 存储（内部 Topic）
- [ ] Offset 过期清理

**关键文件**：
- `internal/broker/api/offset_commit.go`
- `internal/broker/api/offset_fetch.go`
- `internal/broker/coordinator/offset.go`

#### 4.4 Consumer Group API（1 周）
- [ ] JoinGroup API
- [ ] SyncGroup API
- [ ] Heartbeat API
- [ ] LeaveGroup API

**关键文件**：
- `internal/broker/api/group.go`

#### 4.5 测试和优化（1 周）
- [ ] Consumer Group 功能测试
- [ ] Rebalance 场景测试
- [ ] 多 Consumer 并发测试
- [ ] 性能测试
- [ ] 文档更新

### 验收标准
- ✅ 支持创建和管理 Consumer Group
- ✅ 支持多个 Consumer 加入同一个 Group
- ✅ Rebalance 正常工作
- ✅ Offset 正确提交和获取
- ✅ 兼容 Kafka Consumer API

---

## 阶段 5：Web Console（6-8 周）

### 目标
开发完整的 Web 管理控制台，提供可视化的管理和监控功能。

### 任务清单

#### 5.1 后端 API 开发（2 周）
- [ ] RESTful API 框架搭建（Gin/Echo）
- [ ] Topics API 实现
- [ ] Consumer Groups API 实现
- [ ] Brokers API 实现
- [ ] 集群 API 实现
- [ ] WebSocket 支持（实时更新）
- [ ] API 文档（Swagger）

**关键文件**：
- `cmd/console/main.go`
- `internal/broker/api/rest/`
- `web/api/`

#### 5.2 前端项目搭建（1 周）
- [ ] React 项目初始化
- [ ] 路由配置
- [ ] 状态管理设置
- [ ] UI 组件库集成
- [ ] API 客户端封装
- [ ] 基础布局和主题

**关键文件**：
- `web/package.json`
- `web/src/`

#### 5.3 Topics 管理界面（1.5 周）
- [ ] Topic 列表页面
- [ ] Topic 详情页面
- [ ] 创建/删除 Topic
- [ ] Partition 信息展示
- [ ] 消息浏览器
- [ ] 消息发送工具

#### 5.4 Consumer Groups 界面（1 周）
- [ ] Consumer Group 列表
- [ ] Group 详情页面
- [ ] Member 信息展示
- [ ] Offset 和 Lag 展示
- [ ] Offset 重置功能

#### 5.5 监控和指标（1.5 周）
- [ ] Broker 监控面板
- [ ] 集群指标展示
- [ ] 实时图表（吞吐量、延迟）
- [ ] 性能指标收集
- [ ] 告警配置（可选）

#### 5.6 优化和测试（1 周）
- [ ] UI/UX 优化
- [ ] 响应式设计
- [ ] 性能优化
- [ ] 端到端测试
- [ ] 文档更新

### 验收标准
- ✅ Web Console 可以正常访问
- ✅ 可以管理 Topics 和 Consumer Groups
- ✅ 可以浏览和发送消息
- ✅ 监控指标正确显示
- ✅ 界面美观易用

---

## 阶段 6：优化和扩展（持续）

### 目标
性能优化、高级特性、生产就绪。

### 任务清单

#### 6.1 性能优化
- [ ] 零拷贝优化
- [ ] 批量处理优化
- [ ] 缓存策略优化
- [ ] 网络 I/O 优化
- [ ] 存储 I/O 优化

#### 6.2 高级特性
- [ ] 消息压缩（GZIP, Snappy, LZ4）
- [ ] 事务支持
- [ ] 配额管理
- [ ] ACL（访问控制列表）
- [ ] Schema Registry 集成（可选）

#### 6.3 运维工具
- [ ] 管理 CLI 工具
- [ ] 数据迁移工具
- [ ] 备份和恢复
- [ ] 监控集成（Prometheus）
- [ ] 日志聚合

#### 6.4 部署和文档
- [ ] Docker 镜像
- [ ] Kubernetes Helm Chart
- [ ] 部署文档
- [ ] 运维文档
- [ ] 故障排查指南

---

## 开发建议

### 代码质量
- 遵循 Go 代码规范
- 编写单元测试（覆盖率 > 80%）
- 编写集成测试
- 代码审查
- 使用 linter（golangci-lint）

### 文档
- 每个阶段更新架构文档
- 编写 API 文档
- 编写用户指南
- 编写开发者指南

### 测试策略
- 单元测试：每个模块
- 集成测试：API 和组件交互
- 端到端测试：完整流程
- 性能测试：每个阶段
- 兼容性测试：Kafka 客户端

### 版本管理
- 使用语义化版本（SemVer）
- 每个阶段一个里程碑版本
- 维护 CHANGELOG

---

## 时间估算

| 阶段 | 时间估算 | 优先级 |
|------|---------|--------|
| 阶段 1: MVP | 4-6 周 | P0 |
| 阶段 2: 多 Partition | 4-6 周 | P0 |
| 阶段 3: 集群和副本 | 6-8 周 | P1 |
| 阶段 4: Consumer Group | 4-6 周 | P1 |
| 阶段 5: Web Console | 6-8 周 | P2 |
| 阶段 6: 优化和扩展 | 持续 | P2 |

**总计**：约 24-34 周（6-8 个月）完成核心功能

---

## 里程碑

- **M1**: MVP 完成（阶段 1）
- **M2**: 多 Partition 支持（阶段 2）
- **M3**: 集群功能（阶段 3）
- **M4**: Consumer Group 支持（阶段 4）
- **M5**: Web Console 完成（阶段 5）
- **M6**: 生产就绪（阶段 6）

