# Error handling

The library handles different types of errors:
- errors that may occur during communication with Kafka (see [Kafka errors](https://github.com/artemut/kafka-event-loop-dotnet/wiki/kafka-errors)),
- errors that may occur in your controller during message processing:
  - transient errors (see [Transient processing errors](https://github.com/artemut/kafka-event-loop-dotnet/wiki/transient-processing-errors)),
  - non-transient errors (see [Non-transient processing errors](https://github.com/artemut/kafka-event-loop-dotnet/wiki/non-transient-processing-errors)).