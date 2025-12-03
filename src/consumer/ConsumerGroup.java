package consumer;

import java.util.List;
import java.util.UUID;


public class ConsumerGroup {

    List<Consumer> consumers;
    String consumerId;

    public ConsumerGroup(String consumerId)
    {
        this.consumerId=consumerId;
    }

    public ConsumerGroup()
    {
        this.consumerId= UUID.randomUUID().toString();
    }


    public void addConsumer(Consumer consumer)
    {
        this.consumers.add(consumer);
    }

    public String getConsumerGroupId(){
        return consumerId;
    }
}
