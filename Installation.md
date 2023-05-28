# Installation

**Important:** the library is compatible with .NET 6 and higher.

## 1. Install one of the following nuget packages into your .NET Worker Service:
* `Kafka.EventLoop` - if you use the default IoC-container provided by Microsoft.
* `Kafka.EventLoop.Autofac` - if you use Autofac IoC-container.

## 2. Create your controller class and implement `IKafkaController<TMessage>` interface, where `TMessage` is a type of messages that you want to consume and process.

Example:
```csharp
public class MyController : IKafkaController<MyMessage>
{
    public Task ProcessAsync(MessageInfo<MyMessage>[] messages, CancellationToken token)
    {
        // process your messages
    }
}
```

Read more about [kafka controllers](https://github.com/artemut/kafka-event-loop-dotnet/wiki/controller-and-message-processing).

## 3. Register `Kafka.EventLoop` components in your application host (Program.cs):

### If you use the default IoC-container:
```csharp
Host
    .CreateDefaultBuilder(args)
    .ConfigureServices((ctx, services) =>
    {
        services.AddKafkaEventLoop(ctx.Configuration, o => o
            .HasConsumerGroup("<your-consumer-group-id>", cgOptions => cgOptions
                .HasMessageType<MyMessage>()
                .HasJsonMessageDeserializer()
                .HasController<MyController>()
                .Build())
            .Build());
    })
    .Build()
    .Run();
```

### Or, if you use Autofac:
```csharp
Host
    .CreateDefaultBuilder(args)
    .UseServiceProviderFactory(new AutofacServiceProviderFactory())
    .ConfigureContainer<ContainerBuilder>((ctx, builder) =>
    {
        builder.AddKafkaEventLoop(ctx.Configuration, o => o
            .HasConsumerGroup("<your-consumer-group-id>", cgOptions => cgOptions
                .HasMessageType<MyMessage>()
                .HasJsonMessageDeserializer()
                .HasController<MyController>()
                .Build())
            .Build());
    })
    .ConfigureServices((ctx, services) =>
    {
        services.AddKafkaHostedService();
    })
    .Build()
    .Run();
```

## 4. Update your `appsettings.json` with required settings:

Please follow [this article](https://github.com/artemut/kafka-event-loop-dotnet/wiki/settings).