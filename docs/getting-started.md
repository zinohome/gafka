# Gafka 快速开始指南

## 前置要求

- Go 1.21 或更高版本
- Make（可选，用于构建脚本）
- Docker（用于容器化部署，可选）

## 项目结构

```
gafka/
├── cmd/              # 可执行程序入口
├── internal/         # 内部实现代码
├── pkg/              # 可复用的库代码
├── web/              # Web Console 前端
├── docs/             # 文档
├── tests/            # 测试文件
├── scripts/          # 构建和部署脚本
├── go.mod            # Go 模块定义
└── Makefile          # 构建脚本
```

## 开发环境设置

### 1. 克隆项目

```bash
git clone https://github.com/your-org/gafka.git
cd gafka
```

### 2. 安装依赖

```bash
# 安装 Go 依赖
go mod download

# 安装开发工具（可选）
go install github.com/golangci/golangci-lint/cmd/golangci-lint@latest
```

### 3. 构建项目

```bash
# 使用 Makefile
make build

# 或直接使用 go build
go build -o bin/gafka-broker ./cmd/broker
```

## 运行 Broker

### 单节点模式

```bash
# 使用默认配置
./bin/gafka-broker

# 使用自定义配置文件
./bin/gafka-broker --config config/broker.yaml
```

### 配置文件示例

创建 `config/broker.yaml`：

```yaml
broker:
  id: 1
  host: localhost
  port: 9092
  advertised_host: localhost
  advertised_port: 9092

log:
  dir: ./data
  segment_size: 1073741824  # 1GB
  retention_hours: 168      # 7 days

metadata:
  dir: ./metadata

network:
  max_connections: 10000
  request_timeout_ms: 30000
```

## 使用 Kafka 客户端

### Java 客户端示例

```java
Properties props = new Properties();
props.put("bootstrap.servers", "localhost:9092");
props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

Producer<String, String> producer = new KafkaProducer<>(props);
ProducerRecord<String, String> record = new ProducerRecord<>("test-topic", "key", "value");
producer.send(record);
producer.close();
```

### Go 客户端示例（sarama）

```go
package main

import (
    "github.com/IBM/sarama"
)

func main() {
    config := sarama.NewConfig()
    producer, err := sarama.NewSyncProducer([]string{"localhost:9092"}, config)
    if err != nil {
        panic(err)
    }
    defer producer.Close()

    msg := &sarama.ProducerMessage{
        Topic: "test-topic",
        Value: sarama.StringEncoder("Hello Gafka"),
    }
    producer.SendMessage(msg)
}
```

### Python 客户端示例

```python
from kafka import KafkaProducer

producer = KafkaProducer(bootstrap_servers='localhost:9092')
producer.send('test-topic', b'Hello Gafka')
producer.close()
```

## 运行 Web Console

### 启动后端服务

```bash
./bin/gafka-console --config config/console.yaml
```

### 启动前端（开发模式）

```bash
cd web
npm install
npm start
```

访问 `http://localhost:3000` 查看 Web Console。

## 集群部署

### Docker Compose 示例

创建 `docker-compose.yml`：

```yaml
version: '3.8'

services:
  broker1:
    image: gafka:latest
    ports:
      - "9092:9092"
    environment:
      - BROKER_ID=1
      - BROKER_HOST=broker1
    volumes:
      - ./data/broker1:/data

  broker2:
    image: gafka:latest
    ports:
      - "9093:9092"
    environment:
      - BROKER_ID=2
      - BROKER_HOST=broker2
    volumes:
      - ./data/broker2:/data

  broker3:
    image: gafka:latest
    ports:
      - "9094:9092"
    environment:
      - BROKER_ID=3
      - BROKER_HOST=broker3
    volumes:
      - ./data/broker3:/data

  console:
    image: gafka-console:latest
    ports:
      - "8080:8080"
    environment:
      - BROKER_URLS=broker1:9092,broker2:9092,broker3:9092
```

启动集群：

```bash
docker-compose up -d
```

## 基本操作

### 创建 Topic

```bash
# 使用 CLI
./bin/gafka-cli topic create test-topic --partitions 3 --replication-factor 1

# 或使用 Kafka 客户端
kafka-topics.sh --create --topic test-topic --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
```

### 发送消息

```bash
# 使用 CLI
./bin/gafka-cli producer test-topic --message "Hello Gafka"

# 或使用 Kafka 客户端
kafka-console-producer.sh --topic test-topic --bootstrap-server localhost:9092
```

### 消费消息

```bash
# 使用 CLI
./bin/gafka-cli consumer test-topic --group test-group

# 或使用 Kafka 客户端
kafka-console-consumer.sh --topic test-topic --bootstrap-server localhost:9092 --from-beginning
```

## 开发工作流

### 运行测试

```bash
# 运行所有测试
make test

# 运行特定包的测试
go test ./internal/broker/...

# 运行基准测试
go test -bench=. ./internal/broker/...
```

### 代码检查

```bash
# 运行 linter
make lint

# 格式化代码
make fmt
```

### 构建 Docker 镜像

```bash
# 构建 Broker 镜像
docker build -t gafka:latest -f Dockerfile.broker .

# 构建 Console 镜像
docker build -t gafka-console:latest -f Dockerfile.console .
```

## 故障排查

### 查看日志

```bash
# Broker 日志
tail -f logs/broker.log

# Console 日志
tail -f logs/console.log
```

### 检查端口

```bash
# 检查 Broker 端口
netstat -an | grep 9092

# 检查 Console 端口
netstat -an | grep 8080
```

### 调试模式

```bash
# 启用调试日志
./bin/gafka-broker --log-level debug
```

## 下一步

- 阅读 [架构设计文档](./architecture.md) 了解系统设计
- 阅读 [API 文档](./api.md) 了解 API 详情
- 阅读 [实现计划](./implementation-plan.md) 了解开发路线图
- 查看 [技术选型](./tech-stack.md) 了解技术细节

## 获取帮助

- GitHub Issues：报告问题
- GitHub Discussions：讨论和提问
- 文档：查看完整文档

## 贡献代码

欢迎贡献！请查看 [CONTRIBUTING.md](../CONTRIBUTING.md) 了解如何参与项目开发。

