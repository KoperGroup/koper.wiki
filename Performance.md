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

### Scene 3：Receiving Time

We start 1 producer process, each process run with 2 threads and 200ms sleeping time.
 
Default Producer Config：

```
compression.codec = none
batch.num.messages = 200
send.buffer.bytes = 100*1024
```

Optimized Producer Config：

```
compression.codec = gzip
batch.num.messages = 1
send.buffer.bytes = 128
```

Results：

compression.codec | batch.num.messages | send.buffer.bytes | Receiving Time
--- | --- | --- |---
none	| 200	| 100*1024	| 200 ms
gzip	| 1	| 128	| 18 ms


## Conclusion

1. The hotspot of Koper is serialization and deserialization with fastjson
2. The throughput is influenced by dispatcher number, it usually reaches the maximum value when dispatcher number is double as the kafka partition number
3. The local dispatch time of Koper is very low
4. The receiving delay of Koper is also very low
5. The parameters of kafka producer affect the receiving delay, choosing smaller batch.num.messages and send.buffer.bytes can make the delay lesser