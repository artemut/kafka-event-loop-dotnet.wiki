# Intake and intake strategies

## Intake
Intake means the "portion" of messages that consumer accumulates and then sends to your controller for processing.

It can be considered as a "unit of work":
- consumer gradually accumulates messages over time,
- at some point the configured intake strategy signals that it is enough to accumulate messages,
- your controller receives the whole intake (`MessageInfo<T>[] messages`) and should process them,
- after successful processing, the consumer commits offsets for this intake of messages so that these messages are not consumed anymore by your consumer group,
- the process of accumulation starts over, and so on.

Intake is bound to a single consumer. Even when you have multiple parallel consumers, each of them accumulates its own intake of messages in parallel.

## Intake strategy
Intake strategy decides when it is enough to accumulate messages.

The library has 3 build-in intake strategies:
- *FixedSize* - process every X messages,
- *FixedInterval* - process messages every Y milliseconds,
- *MaxSizeWithTimeout* - process either every X messages or every Y milliseconds, depending on what happens first.

You specify one of them in the `appsettings.json` file. See [Settings](https://github.com/artemut/kafka-event-loop-dotnet/wiki/settings) article for more details.

**Note**: when using *FixedInterval* or *MaxSizeWithTimeout* it is possible to not have any new messages accumulated during the configured time interval. In this case, the controller is not invoked to avoid redundant instantiation of the controller and its dependencies.

## Custom intake strategy
It is also possible to implement your intake strategy:

### 1. Implement `IKafkaIntakeStrategy<TMessage>` interface:

Here is an example of custom intake strategy that stops message accumulation when:
- there is a message with Id divisible by 7
- or after 10 seconds

```csharp
public class MyIntakeStrategy : IKafkaIntakeStrategy<MyMessage>
{
    private IKafkaIntakeCancellation _cancellation;

    public void OnConsumeStarting(IKafkaIntakeCancellation cancellation)
    {
        _cancellation = cancellation;
        _cancellation.CancelAfter(TimeSpan.FromSeconds(10));
    }

    public void OnNewMessageConsumed(MessageInfo<MyMessage> messageInfo)
    {
        if (messageInfo.Value.Id % 7 == 0)
            _cancellation.Cancel();
    }
}
```

Flow:
- when new round of message intake starts the `OnConsumeStarting` is invoked,
- it receives `IKafkaIntakeCancellation` object which you should use to signal intake cancellation,
- you can either schedule its cancellation after a certain period of time (`CancelAfter`),
- or you can cancel it when a certain message arrives (`OnNewMessageConsumed` is invoked).

### 2. Register your intake strategy (Program.cs):

```csharp
services.AddKafkaEventLoop(ctx.Configuration, o => o
    .HasConsumerGroup("<your-consumer-group-id>", cgOptions => cgOptions
        .HasMessageType<MyMessage>()
        .HasJsonMessageDeserializer()
        .HasController<MyController>()
        .HasCustomIntakeStrategy<MyIntakeStrategy>() // <---- strategy registration
        .Build())
    .Build());
```

You should remove any built-in strategy configuration from the `appsettings.json` for your consumer group.

### Lifetime of the custom intake strategy

A new instance of your custom intake strategy will be created for each intake.

### Thread-safety of the custom intake strategy

Your custom intake strategy will not be called by multiple threads in parallel:
- `OnConsumeStarting` method is called only once - when intake is starting,
- `OnNewMessageConsumed` method is called for each new consumed message which happens sequentially.

## Custom intake strategy with partial intake

In some cases, you have to accumulate more messages then you want to process due to uneven partition distribution.

For example, if you want to process all the messages that are published to the topic within an hour (i.e. from HH:00:00 to HH:59:59) and you have multiple partitions in the topic, you will face the fact that messages from some partitions might be accumulated faster than from the other partitions.

In this case, you have to continue consuming messages from "accumulated" partitions in order to accumulate all the partitions eventually. However, you don't want to receive the "excessive" messages in your controller. You don't want to commit their offsets either, as you want to process them in the next intake.

The library allows you to circumvent this behavior by calling the method `StopIntakeForPartition` on the cancellation object when you know that the given partition is accumulated.

You can also specify if the current message should be included in the intake:
- specify `true` if the current message is the *LAST* message in the partition for the *CURRENT* intake,
- specify `false` if the current message is the *FIRST* message in the partition for the *NEXT* intake.

```csharp
public void OnNewMessageConsumed(MessageInfo<MyMessage> messageInfo)
{
    _cancellation.StopIntakeForPartition(messageInfo, include: bool);
}
```

So, for the above example when you want to accumulate message for each hour the code might look like this:

```csharp
public class EachHourIntakeStrategy : IKafkaIntakeStrategy<MyMessage>
{
    private const int ExpectedNumberOfPartitions = 10;

    private IKafkaIntakeCancellation _cancellation;
    private Dictionary<int, MessageInfo<MyMessage>> _partitionToLastMessage = new();
    private int _collectedNumberOfPartitions;

    public void OnConsumeStarting(IKafkaIntakeCancellation cancellation)
    {
        _cancellation = cancellation;
    }

    public void OnNewMessageConsumed(MessageInfo<MyMessage> messageInfo)
    {
        var partition = messageInfo.Partition;
        if (!_partitionToLastMessage.TryGetValue(partition, out var previousMessageInfo))
        {
            _partitionToLastMessage[partition] = messageInfo;
            return;
        }

        if (messageInfo.EventTimeUtc.Hour == previousMessageInfo.EventTimeUtc.Hour)
        {
            _partitionToLastMessage[partition] = messageInfo;
            return;
        }

        // Current message is from the next hour,
        // so we don't want any new messages from this partition.
        // Also, we don't want to include the current message either
        _cancellation.StopIntakeForPartition(messageInfo, include: false);
        _collectedNumberOfPartitions++;

        if (_collectedNumberOfPartitions < ExpectedNumberOfPartitions)
        {
            return;
        }

        // All the partitions are collected now
        _cancellation.Cancel();
    }
}
```

**Note:** in the above example we assume that the topic uses `LogAppendTime` when assigning message timestamps. This provides guarantee that any next message never has less timestamp (`EventTimeUtc`) than the previous one.