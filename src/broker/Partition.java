package broker;

import java.util.ArrayList;
import java.util.List;

public class Partition {
    static Integer cnt=0;
    Integer id;
    List<Message> msgs;

    public Partition()
    {
        this.id=cnt++;
        this.msgs=new ArrayList<>();
    }

    public void storeNewMsg(Message msg)
    {
        this.msgs.add(msg);
    }
    
    public List<Message> getAllMsgs()
    {
        return this.msgs;
    }

}
