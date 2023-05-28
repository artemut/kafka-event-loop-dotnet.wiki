# One-to-one streaming

## Feature explained

The library allows you to send X messages to a separate topic "B" for each X consumed messages from the main topic "A". The order of messages within the same partition is preserved.

This is useful in a scenario when you receive "raw" messages in a topic "A" but now you want to enrich them with additional information and send them to a topic "B" where the actual processing will take place.

Both topics ("A" and "B") must have the same number of partitions.

Example:

<table>
  <tr>
    <th>Topic A, partition 0</th>
    <th>Topic A, partition 1</th>
    <th>Topic B, partition 0</th>
    <th>Topic B, partition 1</th>
  </tr>
  <tr>
    <td>raw message 1</td>
    <td></td>
    <td></td>
    <td></td>
  </tr>
  <tr>
    <td></td>
    <td>raw message 2</td>
    <td></td>
    <td></td>
  </tr>
  <tr>
    <td>raw message 3</td>
    <td></td>
    <td></td>
    <td></td>
  </tr>
  <tr>
    <td></td>
    <td>raw message 4</td>
    <td></td>
    <td></td>
  </tr>
  <tr>
    <td colspan="2">4 raw messages are consumed</td>
    <td></td>
    <td></td>
  </tr>
  <tr>
    <td></td>
    <td></td>
    <td colspan="2">4 extended messages are streamed</td>
  </tr>
  <tr>
    <td></td>
    <td></td>
    <td>ext. message 1</td>
    <td>ext. message 2</td>
  </tr>
  <tr>
    <td></td>
    <td></td>
    <td>ext. message 3</td>
    <td>ext. message 4</td>
  </tr>
</table>

In this example:
- Each raw message from the topic "A" has a corresponding extended message in the topic "B".
- The partition is preserved. Raw messages 1 and 3 exist in partition 0 (topic "A"), so do their extended versions - they are published to the partition 0 (topic "B"). The same is for messages 2 and 4 (partition 1 is preserved).
- The order within partition is preserved. Raw message 3 goes after raw message 1, so do their extended versions - extended message 3 goes after extended message 1. The same is for messages 2 and 4.

## How to use:

### Configuration

Update your `appsettings.json` to specify the destination topic where you want to stream messages to:
```js
{
  "Kafka": {
    "ConsumerGroups": [{
       "GroupId": "<group-1>",
       "Streaming": {
          "TopicName": "xxx" // <-- supply value here
       }
    }]
  }
}
```

**Note:** the topic must exist, the library doesn't create it automatically.

It is also possible to have the destination topic in another Kafka cluster:
```js
"Streaming": {
  "ConnectionString": "bbb", // <-- another cluster's conn string
  "TopicName": "xxx"
}
```

### Controller

Create your controller and inherit it from the `OneToOneStreamingController<TInMessage, TOutMessage>`:
- `TInMessage` - type of the incoming messages,
- `TOutMessage` - type of the outgoing messages.

```csharp
public class MyStreamingController : OneToOneStreamingController<MyRawMessage, MyExtendedMessage>
{
    protected override Task<OneToOneLink<MyRawMessage, MyExtendedMessage>[]> BuildOutgoingMessagesAsync(
        MessageInfo<MyRawMessage>[] messages,
        CancellationToken cancellationToken)
    {
        var results = messages
            .Select(rawMessage =>
            {
                var extendedMessage = ...; // <-- create extended message
                return new OneToOneLink<MyRawMessage, MyExtendedMessage>(rawMessage, extendedMessage)
            })
            .ToArray();
        return Task.FromResult(results);
    }
}
```

### Consumer group options

Specify streaming options for your consumer group (Program.cs):
```csharp
services.AddKafkaEventLoop(ctx.Configuration, o => o
    .HasConsumerGroup("<group-1>", cgOptions => cgOptions
        .HasMessageType<MyMessage>()
        .HasJsonMessageDeserializer()
        .HasController<MyStreamingController>() // <-- controller
        .HasStreaming<MyExtendedMessage>(sOptions => sOptions
          .HasJsonOutMessageSerializer() // <-- json format
          .Build())
        .Build())
    .Build());
```

Instead of using json format for streamed messages you can also implement your own message serializer:
```csharp
.HasStreaming<MyExtendedMessage>(sOptions => sOptions
  .HasCustomOutMessageSerializer<MySerializer>()
  .Build())
```

```csharp
public class MySerializer : ISerializer<MyExtendedMessage>
{
  public byte[] Serialize(MyExtendedMessage data, SerializationContext context)
  {
    // convert message instance to byte data
  }
}
```

## Behavior explained

### How messages are sent?

Messages that belong to the same partition are sent sequentially to preserve their order.

Messages from different partitions are sent in parallel.

### Acknowledgement

By default, messages are sent with `Acks.Leader` level of acknowledgement and delivery reports are enabled.

You can change it by overriding the underlying producer config:

```csharp
.HasStreaming<MyExtendedMessage>(sOptions => sOptions
  .HasKafkaConfig(p => p.Acks = Acks.None)
  .HasKafkaConfig(p => p.EnableDeliveryReports = false)
  .Build())
```

### What if streaming fails?

If there was an error when publishing messages to the destination topic, the consumer restarts, accumulates the same messages again and transfers them to your controller. This may result in [duplicate message processing](https://github.com/artemut/kafka-event-loop-dotnet/wiki/duplicate-message-processing).