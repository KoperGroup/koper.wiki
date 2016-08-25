# Koper Developer Guide
### 1. What to contribute?
#### 1)  Fix bug or enhance Koper
 Any bug fix or function enhancement is welcomed. Feel free to Fork the source code and commit your pull request.
 
#### 2) Contribute other MQ provider
   See section 3.

### 2. How does it work?
#### 2.1 Koper Micro-Architecture

![](https://raw.githubusercontent.com/wiki/ZhaimeGroup/koper/images/micro-arch1.png)
#### 2.2 Project Introdction
* koper-core
* koper-kafka
* koper-aop
* koper-dataevent

#### 2.3 Key component and code

#### 2.4 Transmition Protocol
 Json style MsgBean protocol.
 Refer to [MsgBean](https://github.com/ZhaimeGroup/koper/blob/master/koper-core/src/main/java/com/zhaimi/message/MsgBean.java)

### 3. Contribute other MQ provider
 Koper provides a Kafka provider implementation by default, but also provides high extensibility. You can implement other MQ provider easily, such as RabbitMQ, RocketMQ, ActiveMQ etc.

 ![](https://raw.githubusercontent.com/wiki/ZhaimeGroup/koper/images/koper-extend.png)

 For examele, if you need to integrated with legacy RabbitMQ, you just need to write two provider classes 
 ```RabbitSender``` and ```RabbitReceiver``` by implementing two interfaces:

[MessageSender](https://github.com/ZhaimeGroup/koper/blob/master/koper-core/src/main/java/com/zhaimi/koper/sender/MessageSender.java): `public interface MessageSender `

[MessageReceiver](https://github.com/ZhaimeGroup/koper/blob/master/koper-core/src/main/java/com/zhaimi/koper/client/MessageReceiver.java): `public interface MessageReceiver `
 
 Write another provider, refer to the source code of Kafka provider for more details. [KafkaSender](https://github.com/ZhaimeGroup/koper/blob/master/koper-kafka/src/main/java/com/zhaimi/koper/kafka/KafkaSender.java), [KafkaReceiver](https://github.com/ZhaimeGroup/koper/blob/master/koper-kafka/src/main/java/com/zhaimi/koper/kafka/KafkaReceiver.java).
 