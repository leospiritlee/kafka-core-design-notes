# 第7章 生产者：分区与幂等

**一句话**：生产者主线程经 `拦截器`、`序列化`、`分区器` 把 `ProducerRecord` 攒进 `RecordAccumulator`，Sender 线程按节点重组 `ProducerBatch` 发出；开启 `enable.idempotence` 后，靠 `PID` 加序列号消除重试造成的重复写入。

**为什么需要它**：发送消息有三种模式：发后即忘性能最高、可靠性最差；同步发送阻塞等待，可靠性高但吞吐差；异步发送用 Callback，结果与异常分开处理。语料把可重试异常与不可重试异常分开：`NetworkException`、`LeaderNotAvailableException` 之类可以靠 `retries` 恢复，消息太大这种不行。可重试就带来一个新问题——重试写入可能重复，`幂等性` 因此登场。

**核心结构**：必填参数只有 `bootstrap.servers`、`key.serializer`、`value.serializer`；常用参数还有 `acks`、`max.request.size`、`retries`、`retry.backoff.ms`、`max.in.flight.requests.per.connection`、`compression.type`、`linger.ms`、`buffer.memory` 与 `transactional.id`。分区器在 key 非 null 时用 MurmurHash2 哈希，key 为 null 时在可用分区里轮询；`DefaultPartitioner` 实现 `Partitioner` 接口，也支持用 `partitioner.class` 指定自定义实现。内部架构上，`RecordAccumulator` 为每个分区维护双端队列，`BufferPool` 复用固定大小的 ByteBuffer，`InFlightRequests` 缓存已发出未响应的请求，最大未响应数由 `max.in.flight.requests.per.connection` 控制。

**关键设计**：**一次发送是两条线程接力完成的**。主线程负责创建消息、过滤、序列化、算分区并追加到 accumulator；Sender 线程把「分区 → 批次」重组成「节点 → 请求」，发给具体 broker。这样设计是为了让 `批量` 成立：小的 `ProducerRecord` 拼成大的 `ProducerBatch`，字节更紧凑，请求数更少。幂等则叠在这条链路之上：每个生产者实例分配一个 `PID`，对 <PID, 分区> 维护从 0 单调递增的序列号，broker 靠它识别重复。语料提醒 `幂等性` 不能跨分区，跨分区原子性要靠 `事务`。

**拆解**：

### 一条消息从 send 到 broker

send 返回 Future，可阻塞取结果，也可注册 Callback；消息先过 `拦截器` 的 onSend，再 `序列化` 成字节数组，再由 `分区器` 算分区号，追加到对应分区的双端队列尾部；Sender 从头部取批次，按 `Node` 重组为 ProduceRequest，经 `InFlightRequests` 发出。回调在同一分区内保持顺序，这是分区有序在客户端一侧的延伸。

### 分区器怎么选分区

ProducerRecord 若显式指定 partition，就不走 `分区器`；否则 key 非 null 时对 key 做 MurmurHash2 哈希取分区，同 key 必同分区；key 为 null 时在可用分区中轮询。语料特别区分「所有分区中任选」与「可用分区中任选」：前者包括 key 为 null 时被排除的不可用分区。自定义分区器可实现 `Partitioner` 接口并按业务字段（如仓库 ID）分配。

### 重试、乱序与在途请求

`acks` 非零且 `max.in.flight.requests.per.connection` 大于 1 时，第一批写入失败、第二批成功，随后重试第一批成功，就会出现错序。需要 `消息顺序` 的场合语料建议把在途请求数设为 1，而不是把 acks 调成 0——前者保住了可靠性，代价是吞吐。`retries` 与 `retry.backoff.ms` 要按异常恢复时间估算，避免过早放弃。

### 幂等的边界

开启 `enable.idempotence` 后，KafkaProducer 自动把 `acks` 设为 -1，并要求 `retries` 与在途请求数不被错配；`PID` 与序列号消除的是同一生产者、同一分区内的重试重复。它跨不了分区，也跨不了生产者会话——需要跨分区原子性时用 `transactional.id` 开启 `事务`，也就是第 10 章的主题。

**今天怎么做**：把 `acks`=all、`enable.idempotence`=true 作为基线，在途请求数不超过 5；用 `linger.ms` 与 `batch.size` 调吞吐，用 kafka-producer-perf-test.sh 看 `吞吐量` 与 p99 延迟。

延伸，非语料原文：今天版本默认开启幂等并调整了在途请求数的上限，事务协调器的行为也有变化；参数默认值要按当前版本手册确认，基线判断仍以压测为准。

<div class="chapend" markdown="1">

**容易误解的地方**：以为 KafkaProducer 非线程安全——语料明确说它是线程安全的，非线程安全的是 `KafkaConsumer`；以为 `幂等性` 能跨分区——它只管同一个 <PID, 分区>；以为盲目增大 `max.request.size` 没有代价，它还要与 broker 端 message.max.bytes 联动；还有把发后即忘当成「高性能且可靠」。

**记住这一句**：两条线程接力、按分区攒批、按节点发请求；幂等靠 PID 加序列号只保同分区不重复，跨分区原子性交给事务。

</div>
