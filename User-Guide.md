# Koper User Guide #

## 1. Program with Koper Listener model ##
This section will show you how to integrate Koper with your application.

Before we start, you should install Koper libraries in local repository by execute command:
```
mvn install
```

### 1.1 Use case ###

We will create 2 projects
``` 
project "MemberSignup"  as message producer program 
project "MemberListener"  as message listener(consumer) program 
```

### 1.2 Develop message producer
Create project "MemberSignup", and then follow the steps below
####   1) Add dependency
``` scala
<dependency>
    <groupId>com.zhaimi</groupId>
    <artifactId>zm-message</artifactId>
    <version>1.1.0</version>
</dependency>
<dependency>
    <groupId>com.zhaimi</groupId>
    <artifactId>zm-message-kafka</artifactId>
    <version>1.1.0</version>
</dependency>
```

####   2) Producer config
context-data-producer.xml
``` java
<beans>
    <context:component-scan base-package="com.zhaimi"/>

    <!-- 载入属性文件 -->
    <context:property-placeholder ignore-unresolvable="true" location="classpath:kafka/kafka-data-producer.properties"/>

    <bean id="producerProperties" class="org.springframework.beans.factory.config.PropertiesFactoryBean">
        <property name="properties">
            <props>
                <prop key="metadata.broker.list">${metadata.broker.list}</prop>
                <prop key="topic.metadata.refresh.interval.ms">${topic.metadata.refresh.interval.ms}</prop>
                <prop key="message.send.max.retries">${message.send.max.retries}</prop>
                <prop key="serializer.class">${serializer.class}</prop>
                <prop key="request.required.acks">${request.required.acks}</prop>
                <prop key="producer.type">${producer.type}</prop>
            </props>
        </property>
    </bean>

    <bean id="messageSender" class="com.zhaimi.message.kafka.KafkaSender">
        <property name="properties" ref="producerProperties"/>
    </bean>
</beans>
```

`${}` placeholder is load from config file kafka/kafka-data-producer.properties.

** Tip We have provide a open Kafka Server(120.26.225.169:9092),you can use it directly without anything to modify.

But you need to modify property `metadata.broker.list` if you want to use your own.
** 

~~~ scala
metadata.broker.list=120.26.225.169:9092
topic.metadata.refresh.interval.ms=3600000
message.send.max.retries=5
request.required.acks=1
serializer.class=kafka.serializer.StringEncoder
# sync同步调用，async异步调用
producer.type=async
~~~

####   3) Create business service
``` java 
public interface MemberService {
    void signup(Member member);
}
```

####   4) Send message
After a member signs up, we send a message to MQ. As a decoupling design pattern, we don't care about who will receive and handle this message.
``` java
@Service
public class MemberServiceImpl implements MemberService {

    @Autowired
    private MemberMapper memberMapper;
    private static final String MEMBER_SIGNUP_TOPIC = "com.zhaimi.message.demo.message.notifyMemberAfterSignup";

    @Autowired
    private MessageSender messageSender;

    public void signup(Member member) {
        memberMapper.createMember(member);
        messageSender.send(MEMBER_SIGNUP_TOPIC, "Signed up successfully! " + member.getPhoneNo());
    }
}
```
 
### 1.3 Develop listener (consumer)
  According to project manager, after member signing up, the system should nofity the user by SMS. So we need to subscribe the message and satisfy the requirement. 

 Create project "MemberSignupListener". And then follow the steps below.
####   1) Add dependecny
``` scala
<dependency>
    <groupId>com.zhaimi</groupId>
    <artifactId>zm-message</artifactId>
    <version>1.1.0</version>
</dependency>
<dependency>
    <groupId>com.zhaimi</groupId>
    <artifactId>zm-message-kafka</artifactId>
    <version>1.1.0</version>
</dependency>
```

####   2) Consumer config

context-data-consumer.xml
``` java
<beans>
    <context:component-scan base-package="com.zhaimi">
        <!-- ignore this class because this file is prepared for consumer.  -->
        <context:exclude-filter type="assignable" expression="com.zhaimi.test.koper.message.MsgProducer"/>
    </context:component-scan>

    <!-- 载入属性文件 -->
    <context:property-placeholder ignore-unresolvable="true" location="classpath:kafka/kafka-data-consumer.properties"/>

    <!-- 消息监听者收集器 -->
    <bean id="messageListenerBeanPostProcessor" class="com.zhaimi.message.MessageListenerBeanPostProcessor"/>

    <bean id="consumerProperties" class="org.springframework.beans.factory.config.PropertiesFactoryBean">
        <property name="properties">
            <props>
                <prop key="zookeeper.connect">${zookeeper.connect}</prop>
                <prop key="group.id">${group.id}</prop>
                <prop key="zookeeper.session.timeout.ms">${zookeeper.session.timeout.ms}</prop>
                <prop key="zookeeper.sync.time.ms">${zookeeper.sync.time.ms}</prop>
                <prop key="auto.commit.interval.ms">${auto.commit.interval.ms}</prop>
            </props>
        </property>
    </bean>

    <bean id="router" class="com.zhaimi.message.router.RandomRouter"/>

    <bean id="messageCenter" class="com.zhaimi.message.DefaultMessageCenter">
        <constructor-arg index="0" value="1"/>
        <constructor-arg index="1" ref="router"/>
    </bean>

    <bean id="consumerLauncher" class="com.zhaimi.message.client.DefaultConsumerLauncher">
        <property name="properties" ref="consumerProperties"/>
        <property name="autoStart" value="true"/>
        <property name="partitions" value="${num.partitions}"/>
        <property name="dispatcherThreads" value="${dispatcherThreads}"/>
        <property name="messageCenter" ref="messageCenter"/>
        <property name="messageReceiverClass" value="com.zhaimi.message.kafka.KafkaReceiver"/>
        <property name="messageDispatcherClass" value="com.zhaimi.message.DefaultMessageDispatcher"/>
    </bean>
</beans>
```

`${}` placeholder is load from config file kafka/kafka-data-consumer.properties.

If you have local zookeeper server, you can replace `zookeeper.connect` by yours.

``` scala
zookeeper.connect=120.26.225.169:2181
group.id=zm_message_framework_test
zookeeper.session.timeout.ms=400000
zookeeper.sync.time.ms=500
auto.commit.interval.ms=1000
num.partitions=16
dispatcherThreads=20
```

####    3) Create listener
   ``` java
@Component
public class MemberSignupListener extends AbstractMessageListener {

    @Autowired
    private SmsService smsService;

    private final Logger logger = LoggerFactory.getLogger(getClass());

    @Listen(topic = "com.zhaimi.message.demo.message.notifyMemberAfterSignup")
    @Override
    public void onMessage(String msg) {
        logger.info("Got msg, msg: {}", msg);
        smsService.sendSms(msg);
    }
}
   ```
**Tip** We use a injected SmsService to send SMS to gateway. You can replace it with yours.

### 1.4 Run message listener program
  For observation convinient, we start Listener program first. Then when program "MemberSignup" runs and sends message, this listener will receive the message instantly.

Create executable class as listener launcher.
``` java
public class MemberSignUpListenerDemo {

    public static void main(String[] args) {
        final ApplicationContext context =
                new ClassPathXmlApplicationContext("classpath:kafka/context-data-consumer.xml");

        final ConsumerLauncher consumerLauncher = context.getBean(ConsumerLauncher.class);
        // we have close the switch in context-data-consumer.xml profile(autoStart) temporary
        consumerLauncher.start();

    }
}
```
 Then run this class MemberSignUpListenerDemo in you IDE.

### 1.5 Run message producer

#### 1) Create MemberSignUpDemo as a producer laucher

``` java
public class MemberSignUpDemo {

    public static void main(String[] args) {
        final ApplicationContext context =
                new ClassPathXmlApplicationContext("classpath:kafka/context-data-producer.xml");
        final MemberService memberService = context.getBean(MemberService.class);
        Member member = new Member();
        member.setName("LeBron James");
        member.setPhoneNo("15097300863");
        memberService.signup(member);
    }
}
```

2) Run MemberSignUpDemo in your IDE. MemberSignUpDemo will call `memberService.signup(member)` and send a message to MQ. Then we turn to consumer console. If everything is OK, the console will show

"`Got msg, msg: Signed up successfully! 15097300863`".

U GOT IT?!   
We have implemented a entire application includes messsage producer and consumer.


## 2. Program with Koper Data Event Model ##

`Data Event Model` is another highlighted feature of Koper. It provides a more natural and friendly programming model.

Generally, Data Event Model is used for Data Access Object (DAO) operation.

With AOP machanism, when object(such as DAO) method is invoked, Koper will intercept the invocation, encapsulate a message and send to Kafka.

Method             |   Kafka Topic       | 
:-------------------|:---------------:|
updateOrder （Before) |   com.xxx.xxx.OrderMapperImpl.updateOrder_B      |
updateOrder （After） |    com.xxx.xxx.OrderMapperImpl.updateOrder    |
updateOrder （AfterThrowing）|  com.xxx.xxx.OrderMapperImpl.updateOrder_X   |

If DataEventListener wants to listen updateOrder(Before) action,

the response method would be 

```Java
public void onUpdateOrder_B(Order order)
{       }
```

If DataEventListener wants to listen updateOrder(After) action,

the response method would be 
```Java
 public void onUpdateOrder(Order order) 
{}
```

If DataEventListener wants to listen updateOrder(AfterThrowing) action,

the response method would be 
```Java
 public void onUpdateOrder_X(Order order,DataEvent event)
 {}
```

### 2.2 Develop message producer
 Usually, a typical use case is OrderController->OrderService->OrderDao. Here we will use Data Event Model on OrderDao as an example.
#### 1) Add dependency
 ``` java
<dependency>
    <groupId>com.zhaimi</groupId>
    <artifactId>zm-message</artifactId>
    <version>1.0.0</version>
</dependency>
<dependency>
    <groupId>com.zhaimi</groupId>
    <artifactId>zm-message-dataevent</artifactId>
    <version>1.0.0</version>
</dependency>
<dependency>
    <groupId>com.zhaimi</groupId>
    <artifactId>zm-message-kafka</artifactId>
    <version>1.0.0</version>
</dependency>
```

#### 2) Producer config

context-data-producer.xml

 ``` java
<beans>
    <context:component-scan base-package="com.zhaimi"/>
    <!-- 载入属性文件 -->
    <context:property-placeholder ignore-unresolvable="true" location="classpath:kafka/kafka-data-producer.properties"/>

    <bean id="producerProperties" class="org.springframework.beans.factory.config.PropertiesFactoryBean">
        <property name="properties">
            <props>
                <prop key="metadata.broker.list">${metadata.broker.list}</prop>
                <prop key="topic.metadata.refresh.interval.ms">${topic.metadata.refresh.interval.ms}</prop>
                <prop key="message.send.max.retries">${message.send.max.retries}</prop>
                <prop key="serializer.class">${serializer.class}</prop>
                <prop key="request.required.acks">${request.required.acks}</prop>
                <prop key="producer.type">${producer.type}</prop>
            </props>
        </property>
    </bean>

    <bean id="messageSender" class="com.zhaimi.message.kafka.KafkaSender">
        <property name="properties" ref="producerProperties"/>
    </bean>
</beans>
```

context-data-aop.xml
AOP machanism is used to trigger data event when method is invoked.
``` java
<beans>
    <!-- 启动AspectJ支持 -->
    <aop:aspectj-autoproxy/>

    <bean id="beforeSendMessageAdvice" class="com.zhaimi.message.aop.SendMsgBeforeInvokeAdvice"/>
    <bean id="afterSendMessageAdvice" class="com.zhaimi.message.aop.SendMsgAfterInvokeAdvice"/>
    <bean id="exceptionSendMessageAdvice" class="com.zhaimi.message.aop.SendMsgAfterExceptionAdvice"/>

    <aop:config>
        <!-- 方法调用后发送消息 -->
        <aop:pointcut id="insertAfterSendMsgPointCut"
                      expression="execution(* com.zhaimi..mapper.impl.*MapperImpl.insert*(..))"/>

        <!-- 2. after 切面 -->
        <aop:aspect id="insertAfterSendMsgPointCutAspect" ref="afterSendMessageAdvice">
            <aop:around pointcut-ref="insertAfterSendMsgPointCut" method="around"/>
        </aop:aspect>

    </aop:config>
</beans>

```

`${}` placeholder is load from config kafka/kafka-data-producer.properties.

If you have local kafka server, you can replace `metadata.broker.list` by yours.

~~~ scala
metadata.broker.list=120.26.225.169:9092
topic.metadata.refresh.interval.ms=3600000
message.send.max.retries=5
request.required.acks=1
serializer.class=kafka.serializer.StringEncoder
# sync同步调用，async异步调用
producer.type=async
~~~

#### 3) Create business service

``` java
public interface OrderMapper {
    Integer insertOrder(Order order);
}
```

#### 4) Send message

 When we invoke OrderMapperImpl.insertOrder method, Koper
 will encapsulate a message to kafka server. 
  * Topic format is `package name + class name + method name
  * Message is the parameters of the method( in this case, message is order )
``` java
@Repository
public class OrderMapperImpl implements OrderMapper {
    @Override
    public Integer insertOrder(Order order) {
        sqlSessionTemplate.insert("OrderMapper.insert", order);
        return 1;
    }
}
```

### 2.3 Develop listener(consumer)
  Then we need to do something to respond to the event.
####  1) Add dependency
 ``` java
<dependency>
    <groupId>com.zhaimi</groupId>
    <artifactId>zm-message</artifactId>
    <version>${zm-message-version}</version>
</dependency>
<dependency>
    <groupId>com.zhaimi</groupId>
    <artifactId>zm-message-dataevent</artifactId>
    <version>1.0.0</version>
</dependency>
<dependency>
    <groupId>com.zhaimi</groupId>
    <artifactId>zm-message-kafka</artifactId>
    <version>${zm-message-kafka-version}</version>
</dependency>
```
#### 2) Consumer config

context-data-consumer.xml

``` java
<beans>
    <context:component-scan base-package="com.zhaimi">
        <!-- ignore this class because this file is prepared for consumer.  -->
        <context:exclude-filter type="assignable" expression="com.zhaimi.message.demo.message.service.MemberService"/>
    </context:component-scan>

    <!-- 载入属性文件 -->
    <context:property-placeholder ignore-unresolvable="true" location="classpath:kafka/kafka-data-consumer.properties"/>

    <!-- 消息监听者收集器-->
    <bean id="messageListenerBeanPostProcessor" class="com.zhaimi.message.event.DataEventListenerPostProcessor"/>

    <bean id="consumerProperties" class="org.springframework.beans.factory.config.PropertiesFactoryBean">
        <property name="properties">
            <props>
                <prop key="zookeeper.connect">${zookeeper.connect}</prop>
                <prop key="group.id">${group.id}</prop>
                <prop key="zookeeper.session.timeout.ms">${zookeeper.session.timeout.ms}</prop>
                <prop key="zookeeper.sync.time.ms">${zookeeper.sync.time.ms}</prop>
                <prop key="auto.commit.interval.ms">${auto.commit.interval.ms}</prop>
            </props>
        </property>
    </bean>

    <bean id="router" class="com.zhaimi.message.router.RandomRouter"/>

    <bean id="messageCenter" class="com.zhaimi.message.DefaultMessageCenter">
        <constructor-arg index="0" value="1"/>
        <constructor-arg index="1" ref="router"/>
    </bean>

    <bean id="consumerLauncher" class="com.zhaimi.message.client.DefaultConsumerLauncher">
        <property name="properties" ref="consumerProperties"/>
        <property name="autoStart" value="true"/>
        <property name="partitions" value="${num.partitions}"/>
        <property name="dispatcherThreads" value="${dispatcherThreads}"/>
        <property name="messageCenter" ref="messageCenter"/>
        <property name="messageReceiverClass" value="com.zhaimi.message.kafka.KafkaReceiver"/>
        <property name="messageDispatcherClass" value="com.zhaimi.message.event.DataEventMessageDispatcher"/>
    </bean>
</beans>
```

`${}` placeholder is load from config file kafka/kafka-data-consumer.properties.

If you have local zookeeper server, you can replace `zookeeper.connect` by yours.

``` scala
zookeeper.connect=120.26.225.169:2181
group.id=zm_message_framework_test
zookeeper.session.timeout.ms=400000
zookeeper.sync.time.ms=500
auto.commit.interval.ms=1000
num.partitions=16
dispatcherThreads=20
```

 3) Create listener

``` java
@Component
@DataListener(dataObject = "com.zhaimi.message.demo.dataevent.mapper.impl.OrderMapperImpl")
public class OrderListener {
    public void onInsertOrder(Order order) {
        System.out.println("orderNo : " + order.getOrderNo());
        System.out.println("create time : " + order.getCreatedTime());
    }
}
```

### 3.4 Run message listener application

####  1) Create execuable class as listener launcher.
  ``` java
  public class OrderMapperDataEventDemo {

    public static void main(String[] args) {
        final ApplicationContext context =
                new ClassPathXmlApplicationContext("classpath:kafka/context-data-consumer.xml");

        final ConsumerLauncher consumerLauncher = context.getBean(ConsumerLauncher.class);
        // we have close the switch in context-data-consumer.xml profile(autoStart) temporary
        consumerLauncher.start();

    }
}
```
  2) Execute OrderMapperDataEventDemo.main method
* It will start consumer and wait for some message to come.

### 3.5 Run message Producer

####  1) Create executable class as Listener launcher

   ``` java
public class OrderDataEventDemo {

    public static void main(String[] args) {
        final ApplicationContext context =
                new ClassPathXmlApplicationContext(
                        "classpath:kafka/context-data-aop.xml",
                        "classpath:kafka/context-data-producer.xml");
        final OrderService orderService = context.getBean(OrderService.class);

        final String orderNo = "201608161919222";
        final String createdTime = LocalDateTime.now().toString();
        Order order = new Order();
        order.setId(100);
        order.setOrderNo(orderNo);
        order.setCreatedTime(createdTime);
        //---call data operation, it will trigger a data event
        orderService.insertOrder(order);
    }
}
```
  2) Run OrderDataEventDemo 
* It will send a message to kafka after the method is invoked.
    * Topic: com.zhaimi.message.demo.dataevent.mapper.impl.OrderMapperImpl.insertOrder

Listener console will print
``` java
orderNo : 201608161919222
create time : 2016-08-17T14:10:13.971
```
U GOT IT!  
Now we have finished the data event demo development.

## 3. Advanced Programming with two model 

TODO.....
