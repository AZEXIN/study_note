# Kafka 学习笔记

这是一个用于记录 Kafka 学习过程、笔记和代码示例的项目。

## 📚 学习路线图

### 第一阶段：基础概念 (Basics)
- [x] **[什么是 Kafka?](notes/01-introduction.md)** (消息队列 vs 流处理平台)
- [x] **[核心概念](notes/01-introduction.md)**:
    - Topic (主题)
    - Partition (分区)
    - Offset (偏移量)
    - Broker (代理)
    - Producer (生产者)
    - Consumer (消费者) & Consumer Group (消费者组)
    - Zookeeper / KRaft (元数据管理)
- [x] **[安装与运行](notes/02-docker-kraft-config.md)**:
    - Docker 环境搭建 (KRaft 模式)
    - 命令行工具使用 (kafka-topics, kafka-console-producer, etc.)

### 第二阶段：Java/Client 开发 (Development)
- [ ] **Producer API**:
    - 发送消息 (同步 vs 异步)
    - 序列化 (Serializer)
    - 分区策略 (Partitioner)
- [ ] **Consumer API**:
    - 订阅 Topic
    - 提交 Offset (自动 vs 手动)
    - Rebalance (重平衡)
- [ ] **Spring Boot 集成 (Spring for Kafka)**

### 第三阶段：架构与原理 (Architecture & Internals)
- [ ] **可靠性保证**:
    - ACKS (0, 1, all)
    - 副本机制 (Replication) & ISR
    - 幂等性 Producer
    - 事务 (Transactions)
- [ ] **存储机制**:
    - Log Segment (日志段)
    - 索引 (Index)
    - 日志清理 (Log Compaction / Delete)
- [ ] **高性能原理**:
    - 顺序读写
    - 零拷贝 (Zero Copy)
    - 批量发送

### 第四阶段：高级特性与生态 (Advanced & Ecosystem)
- [ ] **Kafka Connect**: 数据导入导出
- [ ] **Kafka Streams**: 流处理库
- [ ] **KSQL**: 流数据库
- [ ] **集群运维**: 监控、扩容、Rebalance

## 📂 目录结构

- `notes/`: 存放 Markdown 笔记
- `code/`: 存放代码示例 (Java/Python/Go)
- `docker/`: 存放环境配置文件

## 🚀 快速开始

使用 Docker Compose 启动本地 Kafka 环境：

```bash
cd docker
docker-compose up -d
```
