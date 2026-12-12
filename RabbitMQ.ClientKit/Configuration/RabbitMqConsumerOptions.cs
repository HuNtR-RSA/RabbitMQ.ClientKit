namespace RabbitMQ.ClientKit.Configuration;

/// <summary>
/// Defines how a RabbitMQ subscription should be created.
/// </summary>
public sealed class RabbitMqConsumerOptions
{
    /// <summary>
    /// Gets the queue name to subscribe to.
    /// </summary>
    public string QueueName { get; init; } = string.Empty;

    /// <summary>
    /// Gets the logical consumer name used by reusable channel providers.
    /// </summary>
    public string? ConsumerName { get; init; }

    /// <summary>
    /// Gets the explicit RabbitMQ consumer tag.
    /// </summary>
    public string ConsumerTag { get; init; } = string.Empty;

    /// <summary>
    /// Gets a value indicating whether deliveries are auto-acknowledged by RabbitMQ.
    /// </summary>
    public bool AutoAck { get; init; }

    /// <summary>
    /// Gets the prefetch count applied to the channel before subscribing.
    /// </summary>
    public ushort PrefetchCount { get; init; } = 1;

    /// <summary>
    /// Gets a value indicating whether the prefetch setting is global to the channel.
    /// </summary>
    public bool GlobalPrefetch { get; init; }

    /// <summary>
    /// Gets a value indicating whether the consumer is exclusive.
    /// </summary>
    public bool Exclusive { get; init; }

    /// <summary>
    /// Gets a value indicating whether the consumer should ignore messages published by the same connection.
    /// </summary>
    public bool NoLocal { get; init; }

    /// <summary>
    /// Gets a value indicating whether failed message handling should requeue the delivery.
    /// </summary>
    public bool RequeueOnFailure { get; init; } = true;

    /// <summary>
    /// Gets the maximum number of times this consumer may retry a single message (a <c>Requeue</c> result, a requeue on
    /// failure, <c>NackAsync(requeue: true)</c>, <c>RequeueAsync</c>, or <c>DelayRetryAsync</c>) before the delivery is
    /// rejected without requeue so the queue's dead-letter policy applies. <see langword="null"/> (the default) keeps the
    /// previous behavior of retrying forever. Use it for quorum queues: <c>x-delivery-limit</c> does not count AMQP 0-9-1
    /// requeues, and does not count <c>DelayRetryAsync(..., deliveryFailed: false)</c> either.
    /// Counts are kept in memory per consumer instance, keyed by queue and message id (or a hash of the body when there is
    /// no message id), so set <see cref="RabbitMqMessageProperties.MessageId"/> when publishing. They reset on restart and
    /// are not shared between competing consumers.
    /// </summary>
    public int? MaxRequeueAttempts { get; init; }

    /// <summary>
    /// Gets how many retries of one message trigger a warning log (and again each time the count doubles) when a logger is
    /// available. Defaults to 10; zero disables the warning. Only meaningful when manual acknowledgement is used.
    /// </summary>
    public int RequeueWarningThreshold { get; init; } = 10;

    /// <summary>
    /// Gets the optional consumer arguments passed to RabbitMQ.
    /// </summary>
    public IDictionary<string, object?>? Arguments { get; init; }

    /// <summary>
    /// Gets the topology that should be declared before subscribing.
    /// </summary>
    public RabbitMqTopologyOptions? Topology { get; init; }

    /// <summary>
    /// Gets the AMQP protocol used to consume from the queue.
    /// <see cref="RabbitMqConsumerProtocol.Amqp10"/> is required for
    /// <c>DelayRetryAsync</c> on a quorum queue. Default is AMQP 0-9-1.
    /// </summary>
    public RabbitMqConsumerProtocol Protocol { get; init; } = RabbitMqConsumerProtocol.Amqp091;

    internal string ResolveConsumerName() => string.IsNullOrWhiteSpace(ConsumerName) ? QueueName : ConsumerName;

    internal void Validate()
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(QueueName);

        if (MaxRequeueAttempts < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxRequeueAttempts), MaxRequeueAttempts, "MaxRequeueAttempts cannot be negative.");
        }

        ArgumentOutOfRangeException.ThrowIfNegative(RequeueWarningThreshold);
    }

    internal bool TracksRetries(bool hasLogger)
        => !AutoAck && (MaxRequeueAttempts.HasValue || (hasLogger && RequeueWarningThreshold > 0));
}
