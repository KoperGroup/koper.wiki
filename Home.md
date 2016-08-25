English | [中文](https://github.com/KoperGroup/koper/wiki/主页)
 
Koper is a MQ-based and event-driven distributed framework.

* [Quick Start](https://github.com/ZhaimeGroup/koper/wiki/Quick-Start)
* [User Guide](https://github.com/ZhaimeGroup/koper/wiki/User-Guide)
* [Developer Guide](https://github.com/ZhaimeGroup/koper/wiki/Developer-Guide)
  
# What does Koper look like?

## 1. Listener Model
Member signup example. When a member signups, a message is send to MQ.
```Java
   messageSender.send("zhaimi.memberSignup", "Signed up successfully! " + member.getPhoneNo());
```
A consumer subscribes the topic and handle the message.

 ``` java
 @Component
 public class MemberSignupListener extends AbstractMessageListener {

    @Autowired
    private SmsService smsService;

    @Listen(topic = "zhaimi.memberSignup")
    public void onMessage(String msg) {
        smsService.sendSms(msg);
    }
    
 }
 ```

## 2. Data Event Model
 Order example. 


 Data Event machanism can intercept method invocation of DAO object and send it as data event. 
 ```Java
orderDao.insertOrder( order);
orderDao.updateOrder( order);
 ```
 DataListener responds to the event.
 ``` java
 @Component
 @DataListener(dataObject = "com.zhaimi.message.demo.dataevent.dao.impl.OrderDaoImpl")
 public class OrderListener {
    // data event: onInsertOrder
    public void onInsertOrder(Order order) {
        System.out.println("orderNo : " + order.getOrderNo());
        System.out.println("create time : " + order.getCreatedTime());
        // do some other operations
    }
    //data event: onUpdateOrder
    public void onUpdateOrder(Order order) {
        System.out.println("orderNo : " + order.getOrderNo());
        // do some other operations such as cache refresh
    }
   //data event: exception on updateOrder
    public void onUpdateOrder_X(Order order, DataEvent event) {
       String ex = event.getException();
       System.out.println("onUpdateOrder exception :" +ex);
    }
 }
 ```
