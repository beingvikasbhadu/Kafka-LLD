package consumer;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class ConsumerManager {

    private static ConsumerManager instance;
    Map<Consumer, ConsumerGroup> consumerConsumerGroupMap=new HashMap<>();

    public static ConsumerManager getInstance()
    {
        if(instance==null)
             instance=new ConsumerManager();
        return instance;
    }

    public void addConsumer(Consumer consumer, String consumerGroupId)
    {
        if(consumerGroupId==null)  consumerConsumerGroupMap.put(consumer,new ConsumerGroup());

        Optional<ConsumerGroup> consumerGroup=filterConsumerGroupById(consumerGroupId);
        if(consumerGroup.isPresent())
            consumerConsumerGroupMap.put(consumer,consumerGroup.get());
        else
            consumerConsumerGroupMap.put(consumer,new ConsumerGroup(consumerGroupId));
    }

    public ConsumerGroup getConsumerGroupOfConsumer(Consumer consumer)
    {

             return consumerConsumerGroupMap.get(consumer);

    }


    public Optional<ConsumerGroup> filterConsumerGroupById(String consumerGroupId)
    {
        return consumerConsumerGroupMap.values().stream().filter(consumerGroup -> consumerGroup.getConsumerGroupId()==consumerGroupId).findFirst();
    }

}
