# 第5章 副本与 ISR：可用性怎么算

**一句话**：`副本` 一主多从，`leader` 处理读写、`follower` 主动拉取；`ISR` 是与 leader 跟得上的副本集合，`HW` 取 ISR 中最小 `LEO`；`acks`=all 必须和 `min.insync.replicas` 一起看，才谈得上可靠。

**为什么需要它**：完全同步复制要求所有能工作的 follower 都复制完才确认，性能太差；异步复制只要 leader 写入就算成功，leader 一挂就丢数据。语料给出的 `ISR` 是两者的折中：消息先写 leader，follower 再拉取同步，滞后在可配置范围内的留在 ISR，滞后过多的踢到 `OSR`。消费者只能看到 `高水位` 之前的消息，而高水位由 ISR 中最慢的那个副本决定——可用性与一致性由此被算出来，而不是靠感觉。

**核心结构**：分区中所有副本组成 `AR`，与 leader 保持一定程度同步的（含 leader 本身）组成 `ISR`，其余是 `OSR`，即 `AR`=`ISR`+`OSR`；正常情况下 `AR`=`ISR`、OSR 为空。`leader` 负责跟踪 ISR 中所有 follower 的滞后状态，落后太多或失效就剔除，追上后再移回——这就是 `ISR伸缩`。`副本因子` 决定每分区有几份拷贝，`replication.factor` 是 broker 端对应参数；`失效副本` 与 `副本同步` 是日常运维最常见的两种状态。

**关键设计**：**Kafka 的承诺是「写到了 ISR 中的副本」，不是「写到了所有副本」**。`acks` 三个取值：0 不等待响应，吞吐最大也最容易丢；1 默认值，leader 写入即响应，leader 崩溃且 follower 未复制时丢消息；-1（all）等待 ISR 中所有副本写入，可靠性最强，但若 ISR 只剩 leader，就退化成 acks=1。所以 all 必须与 `min.insync.replicas` 联动——后者规定 ISR 至少要有几个副本，不足时直接拒绝写入。语料还给了 `unclean.leader.election.enable` 这个红线开关：允许落后副本上位能换可用性，但必然丢数据。

**拆解**：

### 一份消息写几份才算成功

acks=0 时生产者发完不等响应；acks=1 时 leader 写入就回成功；acks=all 时等 ISR 全部写入。语料特别提醒 acks 是字符串类型，写成整数会报错。三种取值的差别不在「快多少」，而在「leader 崩溃那一瞬间，数据还在不在」——这正是 `消息丢失` 最常见的时间窗口。

### ISR 的进出条件

leader 维护 follower 的滞后状态，滞后过多或失效就踢出 ISR；追上后从 `OSR` 移回。判定依赖滞后范围的配置，语料在可靠性章节把 `失效副本`、`ISR伸缩` 与 `LEO`、`HW` 放在一起讲，因为三者描述的是同一件事的不同侧面：副本跟不上，HW 就推进不了，消费者就看不到新消息。

### unclean 选举的代价

`unclean.leader.election.enable` 设为 true，允许 ISR 之外的副本被选为 leader。好处是 ISR 空了也能继续服务，代价是选出的 leader 缺少已确认消息，必然丢数据。语料明确把保持 false 作为生产红线——这是一个用一致性换可用性的开关，不能默认打开。

### 分区数、副本数与可用性

一台 broker 宕机时，它承载的所有 leader 分区要同时切换，切换期间分区不可用；`副本数` 越多，一份数据越不容易彻底丢失，但写入要转发更多份、元数据也更多。语料在主题与分区章节提醒：分区数越多，leader 选举与故障恢复越慢——高可用不是把 `replication.factor` 拉满就完了，它要在写入成本与恢复时间之间取平衡。

**今天怎么做**：可靠性基线是 `replication.factor`=3、`min.insync.replicas`=2、`unclean.leader.election.enable`=false，再配 `acks`=all；监控 `UnderReplicatedPartitions` 看 ISR 是否长期不足。

延伸，非语料原文：今天版本对 ISR 收缩与扩张的默认判定时间做了调整，具体数值要按当前版本手册确认；但「acks=all 只在 ISR 足够时才有意义」这条判断没有变。

<div class="chapend" markdown="1">

**容易误解的地方**：以为 acks=all 就绝不丢——ISR 只剩 leader 时它会退化成 acks=1；以为 ISR 越大越好，忽略了写入要转发更多份；以为 `follower` 也能对外服务，实际读写只走 leader；还有把 unclean 选举当成「提高可用性」的常规手段，它其实是一致性红线。

**记住这一句**：acks=all 说的是 ISR 全部写入，不是所有副本写入；ISR 剩几个、min.insync.replicas 卡在几、unclean 开不开，三者合起来才是 Kafka 的可用性答案。

</div>
