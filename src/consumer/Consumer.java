package consumer;

import broker.Broker;
import broker.Message;

import java.lang.reflect.Member;
import java.util.Objects;
import java.util.UUID;

public class Consumer {
    String id=UUID.randomUUID().toString();
    ConsumerManager consumerManager= ConsumerManager.getInstance();
    Broker broker=Broker.getInstance();

    public Consumer() throws Exception {

        this.consumerManager.addConsumer(this,null);
        broker.subscribe(this);
    }

    public Consumer(String consumerGroupId) throws Exception {

        this.consumerManager.addConsumer(this,consumerGroupId);
        broker.subscribe(this);
    }

    public void receive(Message msg)
    {
        System.out.println("I have receive this msg:"+msg.getContent()+ "  at:"+msg.getCreatedAt());
    }

    @Override
    public boolean equals(Object o) {
        if (o == null || getClass() != o.getClass()) return false;
        Consumer consumer = (Consumer) o;
        return Objects.equals(id, consumer.id) ;
    }

    @Override
    public int hashCode() {
        return Objects.hash(id);
    }

    @Override
    public String toString() {
        try {
            return "Consumer{" +
                    "id='" + id + '\'' +
                    ", consumerGroupID="+consumerManager.getConsumerGroupOfConsumer(this).getConsumerGroupId()+'\''+
                    '}';
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
