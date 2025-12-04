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
    Map<Partition,List<Consumer>> partitionConsumerMap;
    ConsumerManager consumerManager=ConsumerManager.getInstance();

    private Broker()
    {
        this.topics=new ArrayList<>();
        this.partitionConsumerMap=new HashMap<>();
    }

    public static Broker getInstance()
    {
        if(instance==null)
            instance=new Broker();
        return instance;
    }

    public void subscribe(Consumer consumer) throws  Exception
    {
//        System.out.println("# of topics:"+topics.size());
        String consumerGroupIdOfIncomingConsumer=consumerManager.getConsumerGroupOfConsumer(consumer).getConsumerGroupId();

        for(Topic topic: topics)
        {
            for(Partition partition: topic.getPartitions())
            {
               Boolean isExist= this.doesThisPartitionHasThisConsumerGroupId(partition,consumerGroupIdOfIncomingConsumer);

               if(isExist)
               {
                   System.out.println("Is exist true hai!");
                   // this partition can't have this consumer
                   continue;
               }
               else {
//                   System.out.println("this partition gonna connect with this consumer:"+partition +" consumer:"+consumer);
                   // check if partition exist in mapping or not if exist then add consumer in existing otherwise first create new array and then add consumer
                   partitionConsumerMap.computeIfAbsent(partition,key->new ArrayList<>()).add(consumer);
               }
            }
        }
    }

    public Boolean doesThisPartitionHasThisConsumerGroupId(Partition partition,String consumerGroupId) throws Exception
    {
//        System.out.println("HHH:"+partition);
        if(partitionConsumerMap.containsKey(partition))
        {

         boolean consumers=    partitionConsumerMap.get(partition).stream().anyMatch(c ->
                                            {
                                                try {
                                                    return consumerManager.getConsumerGroupOfConsumer(c)
                                                            .getConsumerGroupId()
                                                            .equals(consumerGroupId);
                                                } catch (Exception e) {
                                                    throw new RuntimeException(e);
                                                }
                                            }
                                    );


//         System.out.println("founded consumers:"+consumers+" in partition:"+partition);
         return consumers;
        }
        else{
//            System.out.println("12");
            return false;
        }


    }



    public void addTopic(Topic topic) throws Exception
    {
        if(topics.stream().anyMatch(topic1-> Objects.equals(topic1.getTopicType(), topic.getTopicType())))
            throw new Exception("This topic already exist!");
        this.topics.add(topic);
        allocateNewTopicToConsumers(topic);

    }

    public void notifySubscribers(String topicType, Message message) throws Exception {
        Topic topic=filterTopicsByTopicType(topicType);
        if(topic==null) {
            topic = new Topic(topicType);
            this.topics.add(topic);
            allocateNewTopicToConsumers(topic);
         }
        topic.addMessageWithoutPartitionId(message);
        this.sendMessageToAllConsumerOfThisPartition(topic.getPartitionById(0),message);

    }


    public void notifySubscribers(String topicType, Message message,Integer partitionId) throws Exception {
        Topic topic=filterTopicsByTopicType(topicType);
        if(topic!=null)
        {
            topic.addMessageWithPartitionId(message,partitionId);
            this.sendMessageToAllConsumerOfThisPartition(topic.getPartitionById(partitionId),message);
        }
        else
            throw new Exception("Topic:"+topicType+"  does not exist!");

    }

    public void sendMessageToAllConsumerOfThisPartition(Partition partition, Message message)
    {
//        System.out.println("partitoin:"+partition+ "    message:"+message);
//        System.out.println(partitionConsumerMap);

        List<Consumer> consumers=partitionConsumerMap.getOrDefault(partition,null);
//        System.out.println("consuemrs:"+consumers);
        if(consumers!=null)
            consumers.forEach(c->c.receive(message));
    }
    public Topic  filterTopicsByTopicType(String topicType) throws Exception
    {
        return topics.stream().filter(topic-> Objects.equals(topic.getTopicType(), topicType)).findFirst().orElse(null);

    }

    public void allocateNewTopicToConsumers(Topic topic) throws Exception {
        List<Partition> partitions=topic.getPartitions();

        List<Consumer> consumers= new ArrayList<>(ConsumerManager.getInstance().getConsumerConsumerGroupMap().keySet());
       for(Consumer consumer: consumers)
       {

           String consumerGroupId=ConsumerManager.getInstance().getConsumerGroupOfConsumer(consumer).getConsumerGroupId();


           for(Partition partition:partitions)
           {
               if(doesThisPartitionHasThisConsumerGroupId(partition,consumerGroupId))
               {
                   // exist
                   // skip

                   continue;
               }
               else
               {
//                   System.out.println("this partition gonna connect with this consumer:"+partition +" consumer:"+consumer);

                   // check if partition exist in mapping or not if exist then add consumer in existing otherwise first create new array and then add consumer
                   partitionConsumerMap.computeIfAbsent(partition,key->new ArrayList<>()).add(consumer);
               }
           }

       }
    }

    public List<Topic> getTopics() {
        return topics;
    }

    public Map<Partition, List<Consumer>> getPartitionConsumerMap() {
        return partitionConsumerMap;
    }
}
