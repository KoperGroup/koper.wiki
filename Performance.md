# Performance

## Test Goal

1. Find performance Hotspot of Koper
2. Find the maximum throughput and the minimum dispatch time under different dispatcher number
3. Find the average receiving time under usual scene

## Test Plan
1. Monitor the thread info and call tree with jprofiler
2. Gather the throughput and dispatch cost under excess message producing speed
3. Gather the receiving time under normal message producing speed

## Test Architecture

In order to avoiding performance interference, we use separate hosts to run producer, consumer, kafka broker, zookeeper, jprofiler monitor. All the host communicate through intranet, so the network bandwidth is not the bottle-neck.

## Test Implemention

### Scene 1：Performance Hostspot

We use 4 producer process to produce messages, each process run with 1 thread and 0ms sleeping time.
 
When the CPU and network are all busy：
![](https://raw.githubusercontent.com/wiki/KoperGroup/koper/images/koper-nload.png)
![](https://raw.githubusercontent.com/wiki/KoperGroup/koper/images/koper-htop.png)

The call tree is below：
![](https://raw.githubusercontent.com/wiki/KoperGroup/koper/images/koper-stack.png)

The threads status is：
![](https://raw.githubusercontent.com/wiki/KoperGroup/koper/images/koper-thread.png)

### Scene 2：Maximum Throughput

We use 4 producer process to produce messages, each process run with 1 thread and 0ms sleeping time.

The throughput of consumer under different DispatcherThreads is shown below:

DispatcherThreads num | Throughput | Dispatch time
--- | --- | --- 
1	| 20000 TPS	| 0 ms
16	| 45000 TPS	| 1 ms
32	| 50251 TPS	| 1 ms
32（without jprofiler）	| 60000 TPS	| 1 ms
48	| 41493 TPS	| 1 ms

### 场景3：接收耗时

启动一个生产者进程，每个生产者使用2个线程，以间隔时间为200ms发送消息，记录消息的平均收发耗时。
 
生产者默认参数：

```
compression.codec = none
batch.num.messages = 200
send.buffer.bytes = 100*1024
```

生产者优化参数：

```
compression.codec = gzip
batch.num.messages = 1
send.buffer.bytes = 128
```

测试结果：

compression.codec | batch.num.messages | send.buffer.bytes | 收发时间
--- | --- | --- |---
none	| 200	| 100*1024	| 200 ms
gzip	| 1	| 128	| 18 ms


## 测试结论

1. koper 框架性能热点主要在使用 fastjson 序列化和反序列化的部分
2. koper 框架的吞吐率受到 dispatcher 的个数配置影响，按照经验值在 kafka channel 数量两倍的时候吞吐率最高
3. koper 框架的本地分发开销相当低，只有0~1ms
4. koper 框架接收消息的实时性良好
5. kafka 生产者的参数会影响消息收发的实时性，当批次最小发送数和发送缓存都较小的时候，消息能够更快到达消费者