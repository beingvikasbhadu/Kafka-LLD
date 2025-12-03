package broker;

import java.time.LocalDateTime;

public class Message {
    String content;
    LocalDateTime createdAt;

    public Message(String content)
    {
        this.content=content;
        this.createdAt=LocalDateTime.now();
    }

    public String getContent()
    {
        return this.content;
    }

    public LocalDateTime getCreatedAt()
    {
        return this.createdAt;
    }

     @Override
    public String toString() {
        return "Message{" +
                "content='" + content + '\'' +
                ", createdAt=" + createdAt +
                '}';
    }
}
