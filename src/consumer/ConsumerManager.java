package consumer;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class ConsumerManager {

    private static ConsumerManager instance;
    Map<Consumer, ConsumerGroup> consumerConsumerGroupMap=new HashMap<>();

    private ConsumerManager()
    {
        this.consumerConsumerGroupMap=new HashMap<>();
    }

    public static ConsumerManager getInstance()
    {
        if(instance==null)
             instance=new ConsumerManager();
        return instance;
    }

    public void addConsumer(Consumer consumer, String consumerGroupId)
    {
        if(consumerGroupId==null)  {

            ConsumerGroup  newConsumerGroup=new ConsumerGroup();
            newConsumerGroup.addConsumer(consumer);
            consumerConsumerGroupMap.put(consumer,newConsumerGroup);
        }
        else {

            Optional<ConsumerGroup> consumerGroup = filterConsumerGroupById(consumerGroupId);
            if (consumerGroup.isPresent()) {
                consumerGroup.get().addConsumer(consumer);
                consumerConsumerGroupMap.put(consumer, consumerGroup.get());
            } else {
                ConsumerGroup newConsumerGroup = new ConsumerGroup(consumerGroupId);
                newConsumerGroup.addConsumer(consumer);
                consumerConsumerGroupMap.put(consumer, newConsumerGroup);
            }

        }
    }

    public ConsumerGroup getConsumerGroupOfConsumer(Consumer consumer) throws Exception
    {

             if(consumerConsumerGroupMap.containsKey(consumer))
                return consumerConsumerGroupMap.get(consumer);
             else
                 throw new Exception("Consumer:"+consumer +" does not exist!");

    }


    public Optional<ConsumerGroup> filterConsumerGroupById(String consumerGroupId)
    {
        return consumerConsumerGroupMap.values().stream().filter(consumerGroup -> consumerGroup.getConsumerGroupId()==consumerGroupId).findFirst();
    }


    public Map<Consumer, ConsumerGroup> getConsumerConsumerGroupMap() {
        return consumerConsumerGroupMap;
    }
}
