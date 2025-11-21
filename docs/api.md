# Gafka API 设计文档

## 1. Kafka 协议 API

### 1.1 Metadata API

**请求**：
```go
type MetadataRequest struct {
    Topics                 []string
    AllowAutoTopicCreation bool
}
```

**响应**：
```go
type MetadataResponse struct {
    Brokers  []Broker
    Topics   []TopicMetadata
    ClusterID string
    ControllerID int32
}
```

### 1.2 Produce API

**请求**：
```go
type ProduceRequest struct {
    TransactionalID *string
    Acks            int16  // 0, 1, -1 (all)
    Timeout         int32
    TopicData       []TopicProduceData
}

type TopicProduceData struct {
    Topic     string
    Data      []PartitionProduceData
}

type PartitionProduceData struct {
    Partition int32
    Records   RecordBatch
}
```

**响应**：
```go
type ProduceResponse struct {
    Topics []TopicProduceResponse
}

type TopicProduceResponse struct {
    Topic      string
    Partitions []PartitionProduceResponse
}

type PartitionProduceResponse struct {
    Partition      int32
    ErrorCode      int16
    BaseOffset     int64
    LogAppendTime  int64
    LogStartOffset int64
}
```

### 1.3 Fetch API

**请求**：
```go
type FetchRequest struct {
    ReplicaID       int32
    MaxWaitTime     int32
    MinBytes        int32
    MaxBytes        int32
    IsolationLevel  int8
    SessionID       int32
    SessionEpoch    int32
    Topics          []TopicFetch
}

type TopicFetch struct {
    Topic      string
    Partitions []PartitionFetch
}

type PartitionFetch struct {
    Partition        int32
    FetchOffset      int64
    LogStartOffset   int64
    PartitionMaxBytes int32
}
```

**响应**：
```go
type FetchResponse struct {
    ThrottleTimeMs int32
    Topics         []TopicFetchResponse
}

type TopicFetchResponse struct {
    Topic      string
    Partitions []PartitionFetchResponse
}

type PartitionFetchResponse struct {
    Partition        int32
    ErrorCode        int16
    HighWatermark    int64
    LastStableOffset int64
    LogStartOffset   int64
    Records          RecordBatch
}
```

### 1.4 Consumer Group API

#### JoinGroup
```go
type JoinGroupRequest struct {
    GroupID          string
    SessionTimeout   int32
    RebalanceTimeout int32
    MemberID         string
    ProtocolType     string
    Protocols        []GroupProtocol
}
```

#### SyncGroup
```go
type SyncGroupRequest struct {
    GroupID          string
    GenerationID     int32
    MemberID         string
    GroupInstanceID  *string
    Assignments      []MemberAssignment
}
```

#### OffsetCommit
```go
type OffsetCommitRequest struct {
    GroupID       string
    GenerationID  int32
    MemberID      string
    Topics        []TopicOffsetCommit
}

type TopicOffsetCommit struct {
    Topic      string
    Partitions []PartitionOffsetCommit
}

type PartitionOffsetCommit struct {
    Partition int32
    Offset    int64
    Metadata  string
}
```

## 2. RESTful API（Web Console）

### 2.1 Topics API

#### 获取 Topic 列表
```
GET /api/v1/topics

Response:
{
  "topics": [
    {
      "name": "test-topic",
      "partitions": 3,
      "replicationFactor": 1,
      "config": {
        "retention.ms": "604800000"
      }
    }
  ]
}
```

#### 创建 Topic
```
POST /api/v1/topics

Request:
{
  "name": "new-topic",
  "partitions": 3,
  "replicationFactor": 1,
  "config": {
    "retention.ms": "604800000"
  }
}

Response:
{
  "name": "new-topic",
  "status": "created"
}
```

#### 获取 Topic 详情
```
GET /api/v1/topics/:name

Response:
{
  "name": "test-topic",
  "partitions": [
    {
      "id": 0,
      "leader": 1,
      "replicas": [1, 2],
      "isr": [1, 2],
      "beginOffset": 0,
      "endOffset": 1000,
      "size": 1048576
    }
  ],
  "config": {...},
  "metrics": {
    "messagesInPerSec": 1000,
    "bytesInPerSec": 1024000,
    "messagesOutPerSec": 500,
    "bytesOutPerSec": 512000
  }
}
```

#### 删除 Topic
```
DELETE /api/v1/topics/:name

Response:
{
  "name": "test-topic",
  "status": "deleted"
}
```

#### 获取消息
```
GET /api/v1/topics/:name/messages?partition=0&offset=0&limit=100

Query Parameters:
- partition: partition ID
- offset: starting offset
- limit: max messages to return
- format: json, avro, protobuf

Response:
{
  "messages": [
    {
      "offset": 0,
      "timestamp": 1234567890,
      "key": "key1",
      "value": "value1",
      "headers": {}
    }
  ],
  "nextOffset": 100
}
```

#### 发送消息
```
POST /api/v1/topics/:name/messages

Request:
{
  "partition": 0,
  "key": "key1",
  "value": "value1",
  "headers": {}
}

Response:
{
  "offset": 1000,
  "partition": 0,
  "timestamp": 1234567890
}
```

### 2.2 Consumer Groups API

#### 获取 Consumer Group 列表
```
GET /api/v1/consumers

Response:
{
  "groups": [
    {
      "groupId": "test-group",
      "state": "Stable",
      "members": 3,
      "topics": ["topic1", "topic2"]
    }
  ]
}
```

#### 获取 Consumer Group 详情
```
GET /api/v1/consumers/:group

Response:
{
  "groupId": "test-group",
  "state": "Stable",
  "protocol": "range",
  "members": [
    {
      "memberId": "member-1",
      "clientId": "client-1",
      "host": "192.168.1.1",
      "assignments": [
        {
          "topic": "topic1",
          "partitions": [0, 1]
        }
      ]
    }
  ],
  "offsets": [
    {
      "topic": "topic1",
      "partition": 0,
      "currentOffset": 1000,
      "logEndOffset": 1200,
      "lag": 200
    }
  ]
}
```

#### 重置 Offset
```
POST /api/v1/consumers/:group/reset

Request:
{
  "topic": "topic1",
  "partition": 0,
  "offset": 500,
  "offsetType": "absolute" // absolute, earliest, latest
}

Response:
{
  "status": "success"
}
```

### 2.3 Brokers API

#### 获取 Broker 列表
```
GET /api/v1/brokers

Response:
{
  "brokers": [
    {
      "id": 1,
      "host": "localhost",
      "port": 9092,
      "rack": "rack1",
      "status": "online"
    }
  ]
}
```

#### 获取 Broker 详情
```
GET /api/v1/brokers/:id

Response:
{
  "id": 1,
  "host": "localhost",
  "port": 9092,
  "rack": "rack1",
  "status": "online",
  "metrics": {
    "cpuUsage": 45.2,
    "memoryUsage": 60.5,
    "diskUsage": 75.3,
    "networkIn": 1024000,
    "networkOut": 512000
  }
}
```

### 2.4 集群 API

#### 获取集群信息
```
GET /api/v1/cluster

Response:
{
  "clusterId": "cluster-123",
  "brokers": 3,
  "topics": 10,
  "partitions": 30,
  "consumers": 5
}
```

#### 获取指标
```
GET /api/v1/metrics

Response:
{
  "messagesInPerSec": 10000,
  "messagesOutPerSec": 8000,
  "bytesInPerSec": 10485760,
  "bytesOutPerSec": 8388608,
  "topics": 10,
  "partitions": 30
}
```

### 2.5 WebSocket API

#### 连接
```
WS /ws

Message Format:
{
  "type": "subscribe",
  "channel": "metrics",
  "params": {}
}

Channels:
- metrics: 实时指标更新
- topics: Topic 变更通知
- consumers: Consumer Group 变更通知
```

## 3. gRPC API（内部通信）

### 3.1 Broker 间通信

```protobuf
service BrokerService {
  rpc FetchReplica(FetchReplicaRequest) returns (FetchReplicaResponse);
  rpc Replicate(ReplicateRequest) returns (ReplicateResponse);
  rpc GetMetadata(GetMetadataRequest) returns (GetMetadataResponse);
}
```

### 3.2 Controller 服务

```protobuf
service ControllerService {
  rpc CreateTopic(CreateTopicRequest) returns (CreateTopicResponse);
  rpc DeleteTopic(DeleteTopicRequest) returns (DeleteTopicResponse);
  rpc UpdateMetadata(UpdateMetadataRequest) returns (UpdateMetadataResponse);
  rpc LeaderAndIsr(LeaderAndIsrRequest) returns (LeaderAndIsrResponse);
}
```

## 4. 错误码

### 4.1 Kafka 标准错误码

- `0`: NONE - 无错误
- `1`: OFFSET_OUT_OF_RANGE - Offset 超出范围
- `2`: CORRUPT_MESSAGE - 消息损坏
- `3`: UNKNOWN_TOPIC_OR_PARTITION - Topic 或 Partition 不存在
- `5`: LEADER_NOT_AVAILABLE - Leader 不可用
- `6`: NOT_LEADER_OR_FOLLOWER - 不是 Leader 或 Follower
- `7`: REQUEST_TIMED_OUT - 请求超时
- `8`: BROKER_NOT_AVAILABLE - Broker 不可用
- `9`: REPLICA_NOT_AVAILABLE - 副本不可用
- `10`: MESSAGE_TOO_LARGE - 消息过大
- `15`: NOT_COORDINATOR - 不是 Coordinator
- `16`: INVALID_TOPIC_EXCEPTION - 无效的 Topic
- `25`: NOT_ENOUGH_REPLICAS - 副本不足
- `26`: NOT_ENOUGH_REPLICAS_AFTER_APPEND - Append 后副本不足

### 4.2 REST API 错误响应

```json
{
  "error": {
    "code": "TOPIC_NOT_FOUND",
    "message": "Topic 'test-topic' does not exist",
    "details": {}
  }
}
```

## 5. 认证和授权

### 5.1 SASL 支持（未来）

- SASL/PLAIN
- SASL/SCRAM-SHA-256
- SASL/SCRAM-SHA-512

### 5.2 TLS/SSL 支持（未来）

- 客户端到 Broker 加密
- Broker 间通信加密

## 6. 限流和配额

### 6.1 Producer 配额

- 每秒消息数限制
- 每秒字节数限制

### 6.2 Consumer 配额

- 每秒字节数限制

### 6.3 请求配额

- 每秒请求数限制

