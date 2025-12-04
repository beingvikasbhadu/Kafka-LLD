package consumer;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;


public class ConsumerGroup {

    List<Consumer> consumers;
    String id;

    public ConsumerGroup(String id)
    {
        this.id=id;
        this.consumers=new ArrayList<>();
    }

    public ConsumerGroup()
    {
        this.id= UUID.randomUUID().toString();
        this.consumers=new ArrayList<>();

    }


    public void addConsumer(Consumer consumer)
    {

        this.consumers.add(consumer);

    }

    public String getConsumerGroupId(){
        return id;
    }

    @Override
    public String toString() {
        return "ConsumerGroup{" +
                "consumers=" + consumers +
                ", id='" + id + '\'' +
                '}';
    }
}
