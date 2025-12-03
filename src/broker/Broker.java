package broker;

import java.util.*;
import java.util.stream.Collectors;

import consumer.Consumer;
import consumer.ConsumerManager;

// Kafka saya that from a one partition can be consumed by only one consumer from a single consumer group
// each consumer (even individual will belong a consumer group with some random group id) belongs to some consumer group
public class Broker {
    private static Broker instance=null;
    List<Topic> topics;
    Map<String, List<Consumer>> topicTypeToConsumerMap;
    Map<Partition,List<Consumer>> partitionConsumerMap;
    ConsumerManager consumerManager=ConsumerManager.getInstance();

    private Broker()
    {
        this.topics=new ArrayList<>();
        this.topicTypeToConsumerMap=new HashMap<>();
    }

    public static Broker getInstance()
    {
        if(instance==null)
            instance=new Broker();
        return instance;
    }

    public void subscribe(Consumer consumer) throws  Exception
    {

        String consumerGroupIdOfIncomingConsumer=consumerManager.getConsumerGroupOfConsumer(consumer).getConsumerGroupId();

        for(Topic topic: topics)
        {
            for(Partition partition: topic.getPartitions())
            {
               Boolean isExist= this.doesThisPartitionHasThisConsumerGroupId(partition,consumerGroupIdOfIncomingConsumer);

               if(isExist)
               {
                   // this partition can't have this consumer
                   continue;
               }
               else {
                   // check if partition exist in mapping or not if exist then add consumer in existing otherwise first create new array and then add consumer
                   partitionConsumerMap.computeIfAbsent(partition,key->new ArrayList<>()).add(consumer);
               }
            }
        }
    }

    public Boolean doesThisPartitionHasThisConsumerGroupId(Partition partition,String consumerGroupId) throws Exception
    {
        if(partitionConsumerMap.containsKey(partition))
        {
         List<Consumer> consumers=    partitionConsumerMap.values().stream().filter(listOfConsumer ->
                            listOfConsumer.stream()
                                    .anyMatch(c ->
                                            consumerManager.getConsumerGroupOfConsumer(c)
                                                    .getConsumerGroupId()
                                                    .equals(consumerGroupId)
                                    )
                    ).findFirst().orElse(null);
         return consumers != null;
        }
        else
          return false;

    }



    public void addTopic(Topic topic) throws Exception
    {
        if(topics.contains(topic))
            throw new Exception("This topic already exist!");
        this.topics.add(topic);

    }

    public void notifySubscribersWithoutPartitionId(String topicType, Message message) throws Exception {
        Topic topic=filterTopicsByTopicType(topicType);
        if(topic==null)
            topic=new Topic(topicType);
        topic.addMessageWithoutPartitionId(message);
        this.sendMessageToAllConsumerOfThisPartitionId(topic.getPartitionById(0),message);

    }


    public void notifySubscribersWithPartitionId(String topicType, Message message,Integer partitionId) throws Exception {
        Topic topic=filterTopicsByTopicType(topicType);
        if(topic!=null)
        {
            if(topic.getTotalParition()<=partitionId)
                throw new Exception("partitionID:"+partitionId + " does not exist for topic:"+topicType);
            topic.addMessageWithPartitionId(message,partitionId);
            this.sendMessageToAllConsumerOfThisPartitionId(topic.getPartitionById(partitionId),message);
        }
        else
            throw new Exception("Topic:"+topicType+"  does not exist!");

    }

    public void sendMessageToAllConsumerOfThisPartitionId(Partition partition, Message message)
    {

        List<Consumer> consumers=partitionConsumerMap.getOrDefault(partition,null);
        if(consumers!=null)
            consumers.forEach(c->c.receive(message));
    }
    public Topic  filterTopicsByTopicType(String topicType) throws Exception
    {
        return topics.stream().filter(topic-> Objects.equals(topic.getTopicType(), topicType)).findFirst().orElse(null);

    }
}
