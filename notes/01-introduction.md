# 01. Kafka 简介与核心架构

## 0. 速览（精简版）
- Kafka 是一个高吞吐的分布式流平台，用来做系统解耦、削峰填谷和异步处理。
- 典型用法：生产者把事件写入 Kafka，消费者从 Kafka 拉取并处理，彼此不直接耦合。
- 核心对象：
  - Broker：Kafka 集群中的服务器节点
  - Topic：消息分类的逻辑名
  - Partition：Topic 的物理分片，支撑并行与扩展；只保证分区内有序
  - Producer：发送消息的客户端
  - Consumer：读取消息的客户端
  - Consumer Group：同组内一条消息只被一个消费者处理，用于水平扩展
  - Offset：分区内消息的位点编号，消费者用来标记进度

## 1. Kafka 解决了什么问题？

Apache Kafka 最初由 LinkedIn 开发，现在是一个开源的**分布式流处理平台**。在现代系统架构中，它主要解决了以下几个关键问题：

### 1.1 系统解耦 (Decoupling)
*   **问题**: 在复杂的微服务架构中，如果服务 A 直接调用服务 B，那么 A 就必须知道 B 的存在。如果 B 挂了，A 可能会受到影响（级联故障）。如果后来需要加一个服务 C 也要用 A 的数据，A 就得改代码。
*   **Kafka 的解法**: 生产者（Producer）只管把数据发给 Kafka，不需要知道谁会消费。消费者（Consumer）只管从 Kafka 拿数据。A 和 B 彻底解耦。

### 1.2 削峰填谷 (Peak Clipping)
*   **问题**: 假设你的系统平时每秒处理 100 个请求，但大促期间突然来了 10000 个请求。如果直接打到数据库或后端服务，系统可能会瞬间崩溃。
*   **Kafka 的解法**: 请求先暂存到 Kafka 中。后端服务按照自己的处理能力，从 Kafka 中慢慢拉取数据处理。Kafka 充当了一个巨大的缓冲池。

### 1.3 异步处理 (Asynchronous Processing)
*   **问题**: 用户注册后，需要发邮件、发短信、送优惠券。如果同步做，用户要等很久。
*   **Kafka 的解法**: 用户注册成功写入数据库后，立马返回给用户。同时发一条消息到 Kafka。邮件服务、短信服务订阅这个消息，在后台慢慢处理。

### 1.4 分布式日志与流处理
*   **场景**: 收集成千上万台服务器的日志、监控数据、用户点击流数据。Kafka 的高吞吐量非常适合这种场景。

---

## 2. Kafka 核心架构

Kafka 的架构设计是为了实现**高吞吐**、**高可用**和**可扩展**。

```mermaid
graph LR
    P[Producer 生产者] -->|Push| B(Kafka Cluster)
    B -->|Pull| C[Consumer 消费者]
    
    subgraph "Kafka Cluster (Brokers)"
        B1[Broker 1]
        B2[Broker 2]
        B3[Broker 3]
    end
    
    subgraph "Zookeeper / KRaft"
        Z[Metadata Manager]
    end
    
    Z -.-> B1
    Z -.-> B2
    Z -.-> B3
```

### 2.1 核心组件

#### 1. Broker (代理/节点)
*   Kafka 集群中的一台服务器就是一个 Broker。
*   一个集群由多个 Broker 组成，它们协同工作，分担负载。

#### 2. Topic (主题)
*   **逻辑概念**。消息的分类标签。
*   例如：`order-events` (订单事件), `user-logs` (用户日志)。
*   生产者发送消息时必须指定发给哪个 Topic。

#### 3. Partition (分区) —— 扩展性的关键
*   **物理概念**。一个 Topic 可以被分为多个 Partition。
*   **作用**:
    1.  **存储扩展**: 一个 Topic 的数据量可能很大，一台机器装不下。拆分成 Partition 后，可以分散存储在不同的 Broker 上。
    2.  **并发处理**: 不同的消费者可以同时消费同一个 Topic 下的不同 Partition，从而提高吞吐量。
*   **特性**: 
    *   Partition 内部的消息是有序的（通过 Offset 标识）。
    *   **注意**: Kafka **只保证 Partition 内有序，不保证全局有序**。

#### 4. Offset (偏移量)
*   消息在 Partition 中的唯一标识（一个递增的整数）。
*   消费者通过记录 Offset 来知道自己消费到哪里了。

#### 5. Replica (副本) —— 高可用的关键
*   为了防止数据丢失，每个 Partition 都有多个副本。
*   **Leader Replica**: 负责处理所有的读写请求。
*   **Follower Replica**: 只是被动地从 Leader 同步数据，当 Leader 挂了，Follower 会被选举为新的 Leader。

#### 6. Producer (生产者)
*   向 Kafka 发送消息的客户端应用。
*   生产者决定消息发往哪个 Partition（默认轮询，也可以根据 Key 哈希）。

#### 7. Consumer (消费者) & Consumer Group (消费者组)
*   **Consumer**: 从 Kafka 拉取消息的客户端。
*   **Consumer Group**: Kafka 最独特的设计。
    *   一个 Topic 的消息会被广播给**所有订阅它的 Consumer Group**。
    *   但在**同一个 Consumer Group 内部**，每条消息只会被其中**一个** Consumer 处理（负载均衡）。
    *   **限制**: 一个 Partition 同一时间只能被同一个 Group 内的一个 Consumer 消费。

#### 8. Zookeeper / KRaft
*   **Zookeeper** (旧版): 用于管理集群元数据（谁是 Leader？有哪些 Broker？）。
*   **KRaft** (新版): Kafka 2.8+ 引入，移除 Zookeeper 依赖，使用 Kafka 自身来管理元数据（Raft 协议），架构更简单高效。

---

## 3. 总结图解

假设有一个 Topic 叫 `Logs`，有 3 个分区 (P0, P1, P2)，集群有 3 个 Broker。

| Broker 1 | Broker 2 | Broker 3 |
| :--- | :--- | :--- |
| **P0 (Leader)** | P0 (Follower) | P0 (Follower) |
| P1 (Follower) | **P1 (Leader)** | P1 (Follower) |
| P2 (Follower) | P2 (Follower) | **P2 (Leader)** |

*   **写入**: Producer 往 `Logs` 发消息，会均匀分布到 Broker 1, 2, 3 的 Leader 上。
*   **读取**: Consumer Group A 里的 3 个消费者，会分别连接 Broker 1, 2, 3，并行读取数据。
