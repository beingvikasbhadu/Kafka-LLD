import broker.Broker;
import broker.Message;
import broker.Topic;
import consumer.Consumer;
import producer.Producer;

//TIP To <b>Run</b> code, press <shortcut actionId="Run"/> or
// click the <icon src="AllIcons.Actions.Execute"/> icon in the gutter.
public class Main {
    public static void main(String[] args) {
        try {
            Producer producer1 = new Producer();
            Message msg1 = new Message("Hi! this is Kafka lld demo");
//            producer1.sendMessage("topic1", msg1);
            Consumer consumer1 = new Consumer();
            Consumer consumer2 = new Consumer();
            System.out.println("fully runs!");
            Message msg2=new Message("this is my second message!");
            producer1.sendMessage("topic1",msg1);
            Topic topic= new Topic("topic2",5);
            Broker.getInstance().addTopic(topic);

           producer1.sendMessage("topic2",msg2);
            producer1.sendMessage("topic2",msg2);
            producer1.sendMessage("topic2",msg2);
            producer1.sendMessage("topic2",msg2);
            producer1.sendMessage("topic2",msg2);
            producer1.sendMessage("topic2",msg2);


           System.out.println(Broker.getInstance().getPartitionConsumerMap());
        }
        catch (Exception e)
        {
            System.out.println("ERROR:"+e.getMessage());
        }
    }
}