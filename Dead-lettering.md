# Dead-lettering

With dead-lettering enabled, non-transient errors don't stop consumers. Instead, the failed intake of messages is sent to a separate "dead-lettering" topic and consumer continues accumulating the next messages.

## Configuration

### Settings:

Specify a topic designated for "dead letters" in the `appsettings.json`:
```js
{
  "Kafka": {
    "ConsumerGroups": [{
       "GroupId": "<group-1>",
       "ErrorHandling": {
          "DeadLettering": {
            "TopicName": "xxx" // <-- supply value here
          }
       }
    }]
  }
}
```

**Note:** the topic must exist, the library doesn't create it automatically.

It is also possible to have "dead-lettering" topic in another Kafka cluster:
```js
"DeadLettering": {
  "ConnectionString": "bbb", // <-- another cluster's conn string
  "TopicName": "xxx"
}
```

### Options:

Specify dead-lettering options (Program.cs):
```csharp
services.AddKafkaEventLoop(ctx.Configuration, o => o
    .HasConsumerGroup("<group-1>", cgOptions => cgOptions
        .HasMessageType<MyMessage>()
        .HasJsonMessageDeserializer()
        .HasController<MyController>()
        .HasDeadLettering(dlOptions => dlOptions
          .HasJsonDeadLetterMessageSerializer() // <-- json format
          .Build())
        .Build())
    .Build());
```

Instead of using json format for dead-letters you can also implement your own message serializer:
```csharp
.HasDeadLettering(dlOptions => dlOptions
  .HasCustomDeadLetterMessageSerializer<MySerializer>()
  .Build())
```

```csharp
public class MySerializer : ISerializer<MyMessage>
{
  public byte[] Serialize(MyMessage data, SerializationContext context)
  {
    // convert message instance to byte data
  }
}
```

## Behavior explained

### What messages are sent?

When non-transient error happens the whole intake of messages will be sent to the "dead-lettering" topic even if your controller was able to process some of these messages. This is done to simplify "dead-lettering" and avoid putting constraints to your controller.

If you would like to have the possibility to mark individual messages as "dead" so that only these messages are sent to the "dead-lettering" topic, please create a feature request or contribute.

### How messages are sent?

By default, messages are sent in parallel. As the result, the order of messages is not preserved.

If you must preserve the order of messages they should be sent sequentially. This will result in much slower "dead-lettering". You can enable that in the `appsettings.json`:
```js
"DeadLettering": {
  "SendSequentially": true
}
```

### Acknowledgement

By default, messages are sent with `Acks.Leader` level of acknowledgement and delivery reports are enabled.

You can change it by overriding the underlying producer config:

```csharp
.HasDeadLettering(dlOptions => dlOptions
  .HasKafkaConfig(p => p.Acks = Acks.None)
  .HasKafkaConfig(p => p.EnableDeliveryReports = false)
  .Build())
```

### What if dead-lettering fails?

If there was an error when publishing messages to the "dead-lettering" topic, the consumer restarts, accumulates the same messages again and transfers them to your controller. This may result in [duplicate message processing](https://github.com/artemut/kafka-event-loop-dotnet/wiki/duplicate-message-processing). Eventually your controller will get to the "dirty" message and throw, thus the "dead-lettering" publish will be attempted again.

## Dead-letters processing

You can also consume and process messages from the "dead-lettering" topic in the same .NET Worker Service.

### 1. Add new consumer group to the `appsettings.json`:
```js
{
  "Kafka": {
    "ConsumerGroups": [{
       "GroupId": "<main-group>",
       "TopicName": "<main-topic>",
       "ErrorHandling": {
          "DeadLettering": {
            "TopicName": "<dead-lettering-topic>" // <-- dead-lettering topic
          }
       }
    },{
        "GroupId": "<dead-lettering-group>",
        "TopicName": "<dead-lettering-topic>" // <-- dead-lettering topic
    }]
  }
}
```

### 2. Create a separate controller and implement "dead message" processing:
```csharp
public class MyDeadMessageController : IKafkaController<MyMessage>
{
    public Task ProcessAsync(MessageInfo<MyMessage>[] messages, CancellationToken token)
    {
        // process your "dead" messages
    }
}
```

### 3. Configure options for new consumer group:
```csharp
services.AddKafkaEventLoop(ctx.Configuration, o => o
    .HasConsumerGroup("<main-group>", cgOptions => cgOptions
        .HasMessageType<MyMessage>()
        .HasJsonMessageDeserializer()
        .HasController<MyController>()
        .HasDeadLettering(dlOptions => dlOptions
          .HasJsonDeadLetterMessageSerializer()
          .Build())
        .Build())
    .HasConsumerGroup("<dead-lettering-group>", cgOptions => cgOptions
        .HasMessageType<MyMessage>()
        .HasJsonMessageDeserializer()
        .HasController<MyDeadMessageController>()
        .Build())
    .Build());
```