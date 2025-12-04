package broker;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

public class Partition {
    String uniqueId= UUID.randomUUID().toString();

    Integer id;
    List<Message> msgs;

    public Partition(Integer id)
    {
        this.id=id;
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

    @Override
    public boolean equals(Object o) {
        if (o == null || getClass() != o.getClass()) return false;
        Partition partition = (Partition) o;
        return Objects.equals(id, partition.id) && Objects.equals(uniqueId,partition.uniqueId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id,uniqueId);
    }

    @Override
    public String toString() {
        return "Partition{" +
                "id=" + id +
                ", msgs=" + msgs +
                '}';
    }
}
