package producer;

import broker.Broker;
import broker.Message;

import java.util.UUID;

public class Producer {
    Broker broker=Broker.getInstance();
    String id;

    public Producer()
    {
        this.id= UUID.randomUUID().toString();
    }

    public void sendMessage(String topicType, Message msg) throws Exception {

        broker.notifySubscribers(topicType,msg);
    }

    public void sendMessage(String topicType, Message msg, Integer partitionId) throws Exception {
        broker.notifySubscribers(topicType,msg,partitionId);
    }

}
