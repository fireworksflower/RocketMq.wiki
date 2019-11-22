### 第一种：用Java代码实现

**1.引入依赖**
```
  <dependency>
        <groupId>org.apache.rocketmq</groupId>
        <artifactId>rocketmq-client</artifactId>
        <version>vv4.5.0</version>
  </dependency>
```
**2.发消息**
```
/**
 * 用java代码实现发送RocketMQ消息
 */
@Controller
public class SendRocketMqByJava {

//异步发送
  public static void main(String[] args) throws RemotingException, MQClientException, InterruptedException {

      // 创建producer 实例，必填参数groupId
      VVDefaultProducer producer = new VVDefaultProducer("P_HA_CMS_AUDITOBJ");

// 如果在apollo中没有进行相关配置，想快速测试，可以使用加如下两行注释部分
 producer.setUseApolloConfig(false);
 producer.setNamesrvAddr("192.168.3.17:9876");

// 启动生产者实例
      producer.start();
      JSONObject object = new JSONObject();

      object.put("name", "huahua");
      object.put("age", "9");
      String str = object.toString();

// 创建消息
      final Message msg = new Message("T_HA_CMS_AUDITOBJ", "tagA", str.getBytes());

/**
 * 异步发送消息
 * 需要实现SendCallback，消息发送结束会回调Callback实例
 * onSuccess() 方法为消息发送成功回调此方法
 * onException() 方法为发送失败，出现异常调用此方法
 */
      producer.send(msg, new SendCallback() {
          @Override
          public void onSuccess(SendResult sendResult) {
              System.out.printf("%s%n", sendResult);
          }

          @Override
          public void onException(Throwable e) {
              e.printStackTrace();
          }
      });

      Thread.sleep(1000);
// 关闭生产者实例
      producer.shutdown();
  }
}
```

**3.接收消息**
```
/**
 * 用java代码实现接受RocketMQ消息
 */
public class ReviceRocketMqByJava {


  public static void main(String[] args) throws MQClientException, InterruptedException {
      // 构建Consumer实例, 构造方法必填参数groupId
      VVDefaultPushConsumer consumer = new VVDefaultPushConsumer("C_HA_CMS_AUDITOBJ");
// 如果在apollo中没有进行相关配置，想快速测试，可以使用加如下两行注释部分
 consumer.setUseApolloConfig(false);
 consumer.setNamesrvAddr("192.168.3.17:9876");
// 设置订阅的Topic
      consumer.subscribe("T_HA_CMS_AUDITOBJ");
    /** 创建并注册处理消息的Listener 实现consumeMessage方法，处理消息并返回处理结果 */
    consumer.registerMessageListener(
        new MessageListenerConcurrently() {
          @Override
          public ConsumeConcurrentlyStatus consumeMessage(
              List<MessageExt> msgs, ConsumeConcurrentlyContext context) {
            if (null != msgs && msgs.size() > 0) {
              String jsonStr = "";
              System.out.printf("%s%n", msgs);
              for (int j = 0; j < msgs.size(); j++) {
                MessageExt msg = msgs.get(j);
                byte[] body = msg.getBody();
                jsonStr = new String(body);
                System.out.println(jsonStr);
              }
            }

            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
          }
        });
      consumer.start();
      Thread.sleep(1000 * 100);
// 关闭消费者实例
      consumer.shutdown();

  }
}
```

###  第二种：基于spring实现  

**1.在apollo中配置相关属性** 

**2.在项目resources目录下新建META-INF目录，在这个目录下新建一个文件app.properties**
```
app.id=vv-common-mq
env=DEV
apollo.meta=http://114.123.41.178:8080
``` 
**3.引入依赖**
```
 <dependency>
          <groupId>org.apache.rocketmq</groupId>
          <artifactId>rocketmq-client</artifactId>
          <version>vv4.5.0</version>
      </dependency>


      <dependency>
          <groupId>com.ctrip.framework.apollo</groupId>
          <artifactId>apollo-client</artifactId>
          <version>1.3.0</version>
      </dependency>
      <dependency>
          <groupId>com.ctrip.framework.apollo</groupId>
          <artifactId>apollo-core</artifactId>
          <version>1.3.0</version>
      </dependency>

      <dependency>
          <groupId>com.google.guava</groupId>
          <artifactId>guava</artifactId>
          <version>19.0</version>
      </dependency>

      <dependency>
          <groupId>com.google.inject</groupId>
          <artifactId>guice</artifactId>
          <version>4.1.0</version>
      </dependency>
```

**4.配置生产者和消费者的xml**
```
  <!--发送消息配置-->
    <bean id="producer" class="org.apache.rocketmq.client.vvproducer.VVDefaultProducer" init-method="start" destroy-method="shutdown">
    <constructor-arg name="groupId" value="P_HA_CMS_AUDITOBJ"></constructor-arg>
    </bean>

    <!--消费消息配置-->
    <bean id="consumernew" class="org.apache.rocketmq.client.vvconsumer.VVDefaultPushConsumer" init-method="start" destroy-method="shutdown">
        <constructor-arg name="groupId" value="C_HAC_CMS_AUDITOBJ"></constructor-arg>
        <property name="messageListener" ref="receiveListener"></property>
    </bean>

    <bean id="receiveListener" class="com.hh.xmlmode.ReviceRocketMqListener"></bean>
```

**5.发送消息代码**
```
@Controller
public class SendRocketMqByBean {

    @Autowired
    private VVDefaultProducer producer;


    @ResponseBody
    @RequestMapping("sendRocketMqMethod")
    public void sendRocketMqMethod() throws InterruptedException, RemotingException, MQClientException, MQBrokerException {

        JSONObject object = new JSONObject();

        object.put("name", "huahua");
        object.put("age", "9");
        String str = object.toString();
      // 创建消息
      final Message msg = new Message("T_HA_CMS_AUDITOBJ", "tagA", str.getBytes());

// 同步发送消息，并获取发送返回结果
      SendResult sendResult = producer.send(msg);
      System.out.printf("%s%n", sendResult);
  }
}
```

**6.接收消息代码**
```
public class ReviceRocketMqListener implements MessageListenerConcurrently{
    @Override
    public ConsumeConcurrentlyStatus consumeMessage(List<MessageExt> msgs, ConsumeConcurrentlyContext consumeConcurrentlyContext) {
        if (null != msgs && msgs.size() > 0) {
            String jsonStr = "";
            System.out.printf("%s%n", msgs);
            for (int j = 0; j < msgs.size(); j++) {
                MessageExt msg = msgs.get(j);
                byte[] body = msg.getBody();
                jsonStr = new String(body);
                System.out.println(jsonStr);
            }
        }
        return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;

    }

}
```
上面两种方式都可以用，偏向于用基于spring的方式实现。