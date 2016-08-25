   **Koper** is designed to support distributed asynchronous programming based on Message Queue and Event Driven Architecture. It's suitable for the following scenarios:
 * Internet Web Application
 * System analysis
 * Data analysis & process

  We'll introduce the most common use cases of message and event programming and see how Koper can help you to to design and code.

###1. Asynchronous Business Process
   As we know, when we use synchronized invocation the caller must block and wait util the invocation returns. This model requires it takes more time. On the other hand, if the invocation failed, the main task would also failed.

   While asynchronous invocation allows you not to wait and execute next command immediately. Further more, the main task won't fail if the invocation failed. So that, it's a great approach to increase the availability of large-scale web application. The example code in [Quick Start]() show a good demo of  Asynchronous Business Process.

   Given another use case that after member pay the order system will modify the order status from WAIT_TO_PAID to be PAID.

```Java
@Servie
public class PaidOrderMessageListener extends AbstractMessageListener {
     @Autowired
     private OrderDao orderDao;

    @Listen(topic = "customer.payOrder")
    public void onMessage(Order order) {
       order.setStatus( PAID );
       orderDao.update( order );
    }
}
```

###2. Distributed Data Update or Cache Update
When a SKU,i.e Product is updated, dependent Item info need to be updated with it. The following UpdateItemsListener listen to topic "sync.product" and update corresponding item.

```Java
@Service
public class UpdateItemsListener extends AbstractMessageListener {
    private final static Logger logger = LoggerFactory.getLogger(UpdateItemsListener.class);
    @Autowired
    private ItemProxyService itemProxyService;

    @Listen(topic = "sync.product")
    public void onMessage(VProduct vProduct) {
        try {
            itemProxyService.syncItems(vProduct);
        } catch (InvalidArgumentException e) {
            logger.debug("同步商品信息失败:{}", message);
        }
    }
}
```
###2. Distributed Cache Update
```Java
 @Listen(topic = "sync.product")
    public void onMessage(VProduct vProduct) {
        try {
            redis.del("VProduct:"+vProduct.getId());
        } catch (InvalidArgumentException e) {
            logger.debug("同步商品信息失败:{}", message);
        }
    }
```

###3. Data Log

###4. Business Monitor and Alarm
```Java
@Component
@DataListener(dataObject = "com.zhaimi.message.demo.dataevent.dao.impl.OrderMapperImpl")
public class OrderListener  {
    // Counter plus 1 to redis cache with key "order_totals"
    // You can get "order_totals" to show Total Order Number on another place
    public void onInsertOrder(Order order) {
    	Long orderTotoals =  redis.incr("order_totals");
    }
}
```
###5. Intermediation for Big Data

###6. Other cases
    Feel free to share your design and case on [Koper's Wiki]().
