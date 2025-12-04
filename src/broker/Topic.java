package broker;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

public class Topic {
    List<Partition> partitions;
    String topicTpye;
    Integer defaultPartitionIdToPushMsg=0;

    public  Topic(String topicTpye)
    {
        // by default--> always one partition
        this.partitions=new ArrayList<>();
        Partition defaultPartition=new Partition(0);
        this.partitions.add(defaultPartition);
        this.topicTpye=topicTpye;

    }


    public Topic(String topicTpye, Integer numberOfPartition)
    {
        this.partitions=new ArrayList<>();

        for(int i=0;i<numberOfPartition;i++)
             this.partitions.add(new Partition(i));
        this.topicTpye=topicTpye;
    }

    public List<Partition> getPartitions() {
        return partitions;
    }

    public String getTopicType() {
        return topicTpye;
    }

    public void addMessageWithoutPartitionId(Message msg)
    {
        // if id is not mentioned for partition
        // then kafka will do rebalancing
        Partition partition=this.getPartitionById((defaultPartitionIdToPushMsg++)%getTotalParition());
        partition.storeNewMsg(msg);
    }

    public void addMessageWithPartitionId(Message msg, Integer partitionId) throws Exception
    {
        if(partitionId<getTotalParition())
        {
            // if id is mentioned for partition
            // then kafka will do direct push to partition
            Partition partition = this.getPartitionById(partitionId);
            partition.storeNewMsg(msg);
        }
        else
        {
            throw new Exception("Partition id is not valid!");
        }

    }

    public List<Partition> getAllPartition()
    {
        return this.partitions;
    }

    public Partition getPartitionById(Integer id)
    {
        return this.partitions.get(id);
    }

    public Integer getTotalParition()
    {
        return this.partitions.size();
    }



    @Override
    public boolean equals(Object o) {
        if (o == null || getClass() != o.getClass()) return false;
        Topic topic = (Topic) o;
        return  Objects.equals(topicTpye, topic.topicTpye);
    }



    @Override
    public String toString() {
        return "Topic{" +
                "partitions=" + partitions +
                ", topicTpye='" + topicTpye + '\'' +
                '}';
    }
}
