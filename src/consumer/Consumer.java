package consumer;

import broker.Message;

import java.lang.reflect.Member;
import java.util.UUID;

public class Consumer {
    String id=UUID.randomUUID().toString();
    ConsumerManager consumerManager= ConsumerManager.getInstance();

    public Consumer()
    {
        this.consumerManager.addConsumer(this,null);
    }

    public Consumer(String consumerGroupId)
    {
        this.consumerManager.addConsumer(this,consumerGroupId);
    }

    public void receive(Message msg)
    {
        System.out.println("I have receive this msg:"+msg.getContent()+ "  at:"+msg.getCreatedAt());
    }



}
