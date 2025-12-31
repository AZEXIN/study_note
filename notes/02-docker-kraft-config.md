# 02. Docker Compose 下的 KRaft 模式配置详解

本文详细解析 `docker-compose.yml` 中 Kafka KRaft 模式的各项配置。KRaft 模式（Kafka Raft）移除了对 Zookeeper 的依赖，由 Kafka 自身管理元数据。

## 1. 基础配置

```yaml
image: confluentinc/cp-kafka:7.5.0
container_name: kafka
ports:
  - "9092:9092"
```

*   **image**: 使用 Confluent 提供的 Kafka 镜像，版本 7.5.0（对应 Kafka 3.5.x）。
*   **ports**: 映射端口。宿主机访问 `localhost:9092` 会转发到容器内的 `9092`。

## 2. 核心环境变量详解

### 2.1 角色与身份
```yaml
KAFKA_NODE_ID: 1
KAFKA_PROCESS_ROLES: broker,controller
```
*   **KAFKA_NODE_ID**: 每个 Kafka 节点的唯一 ID（类似以前的 `broker.id`）。
*   **KAFKA_PROCESS_ROLES**: 指定该节点充当什么角色。
    *   `broker`: 处理数据读写。
    *   `controller`: 参与元数据管理（Raft 投票）。
    *   在单节点开发模式下，通常同时启用这两个角色。

### 2.2 监听器 (Listeners) —— **最容易踩坑的地方**

Kafka 需要定义两套监听器：一套给内部通信，一套给外部客户端。

```yaml
KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
```

*   **KAFKA_LISTENERS**: Kafka **实际绑定并监听**的接口和端口。
    *   `PLAINTEXT://0.0.0.0:9092`: 监听所有网卡上的 9092 端口（用于数据通信）。
    *   `CONTROLLER://0.0.0.0:9093`: 监听 9093 端口（用于控制器之间的 Raft 通信）。
*   **KAFKA_ADVERTISED_LISTENERS**: Kafka **告诉客户端**（Producer/Consumer）应该连接的地址。
    *   这里设置为 `localhost:9092`。
    *   **原理**: 当你用客户端连接 Kafka 时，Kafka 首次握手后会返回这个地址给你，说：“以后发消息就找这个地址”。
    *   因为我们在本地 Docker 运行，宿主机通过 `localhost` 访问，所以这里必须填 `localhost`。如果是在云服务器上，这里要填公网 IP。
*   **KAFKA_CONTROLLER_LISTENER_NAMES**: 明确指出哪个监听器是给控制器用的（这里是 `CONTROLLER`）。
*   **KAFKA_INTER_BROKER_LISTENER_NAME**: 明确指出哪个监听器是给 Broker 之间同步数据用的（这里是 `PLAINTEXT`）。

### 2.3 KRaft 仲裁配置

```yaml
KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
CLUSTER_ID: MkU3OEVBNTc5ODJCMDEyNDE4NzAwQzUx
```

*   **KAFKA_CONTROLLER_QUORUM_VOTERS**: 定义哪些节点属于 Voter（有投票权的控制器）。
    *   格式: `nodeId@host:port`。
    *   这里配置为 `1@kafka:9093`，表示 ID 为 1 的节点（就是它自己）是唯一的投票者。注意这里用了容器内部的主机名 `kafka`。
*   **CLUSTER_ID**: 一个 Base64 编码的 UUID。
    *   Kafka 集群必须有一个唯一的 ID。
    *   在 KRaft 模式下，如果数据目录是空的，启动时必须指定这个 ID 来初始化格式化存储目录。

### 2.4 其他

```yaml
KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
```

*   这些配置将默认的副本因子从 3 降为 1。
*   **原因**: 我们只有一个 Broker 节点。如果要求副本数为 3，Kafka 会因为找不到另外两个节点而报错或无法创建 Topic。

## 3. Kafka UI 配置

```yaml
environment:
  KAFKA_CLUSTERS_0_NAME: local
  KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:9092
```

*   **KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS**: Kafka UI 容器连接 Kafka 容器的地址。
    *   注意这里填的是 `kafka:9092`（容器名），而不是 `localhost`。因为它们在同一个 Docker 网络里，可以直接通过服务名通信。
