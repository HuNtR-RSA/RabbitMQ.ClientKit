using System.Text;
using Microsoft.Extensions.Logging;
using RabbitMQ.AMQP.Client;
using RabbitMQ.AMQP.Client.Impl;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.ClientKit.Channel;
using RabbitMQ.ClientKit.Configuration;
using RabbitMQ.ClientKit.Connection;
using RabbitMQ.ClientKit.Models;
using RabbitMQ.ClientKit.Serialization;
using RabbitMQ.ClientKit.Topology;

namespace RabbitMQ.ClientKit.Consuming;

/// <summary>
/// Creates RabbitMQ consumer subscriptions for strongly typed message handlers.
/// </summary>
public sealed class RabbitMqConsumer
(
    IRabbitMqConsumerChannelProvider consumerChannelProvider,
    IRabbitMqSerializer serializer,
    IRabbitMqAmqp10ConnectionManager? amqp10ConnectionManager = null,
    ILogger? logger = null
)
{
    private readonly IRabbitMqConsumerChannelProvider _consumerChannelProvider = consumerChannelProvider ?? throw new ArgumentNullException(nameof(consumerChannelProvider));
    private readonly IRabbitMqSerializer _serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
    private readonly IRabbitMqAmqp10ConnectionManager? _amqp10ConnectionManager = amqp10ConnectionManager;
    private readonly ILogger? _logger = logger;
    private readonly RabbitMqRetryTracker _retryTracker = new();

    /// <summary>
    /// Initializes a consumer without a logger. Kept so code compiled against earlier versions keeps binding.
    /// </summary>
    /// <param name="consumerChannelProvider">The consumer channel provider.</param>
    /// <param name="serializer">The payload serializer.</param>
    /// <param name="amqp10ConnectionManager">The optional AMQP 1.0 connection manager.</param>
    public RabbitMqConsumer
    (
        IRabbitMqConsumerChannelProvider consumerChannelProvider,
        IRabbitMqSerializer serializer,
        IRabbitMqAmqp10ConnectionManager? amqp10ConnectionManager
    ) : this(consumerChannelProvider, serializer, amqp10ConnectionManager, null)
    {
    }

    internal ILogger? Logger => _logger;

    internal RabbitMqRetryTracker RetryTracker => _retryTracker;

    /// <summary>
    /// Subscribes to a queue and dispatches deliveries to the provided handler.
    /// </summary>
    /// <typeparam name="T">The payload type.</typeparam>
    /// <param name="handler">The async message handler.</param>
    /// <param name="options">The consumer options describing queue behavior and topology.</param>
    /// <param name="cancellationToken">The cancellation token for the subscribe operation.</param>
    /// <returns>The active consumer subscription.</returns>
    public Task<RabbitMqConsumerSubscription> SubscribeAsync<T>
    (
        Func<RabbitMqReceivedMessage<T>, CancellationToken, Task<RabbitMqConsumeResult>> handler,
        RabbitMqConsumerOptions options,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(handler);

        options.Validate();

        return options.Protocol == RabbitMqConsumerProtocol.Amqp10
            ? SubscribeAmqp10Async(options, handler, cancellationToken)
            : SubscribeAmqp091Async(options, handler, cancellationToken);
    }

    private async Task<RabbitMqConsumerSubscription> SubscribeAmqp091Async<T>
    (
        RabbitMqConsumerOptions options,
        Func<RabbitMqReceivedMessage<T>, CancellationToken, Task<RabbitMqConsumeResult>> handler,
        CancellationToken cancellationToken
    )
    {
        var lease = await _consumerChannelProvider.RentAsync(options.ResolveConsumerName(), cancellationToken);
        var subscriptionCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        try
        {
            var channel = lease.Channel;

            if (options.Topology is not null)
            {
                await RabbitMqTopologyInitializer.InitializeAsync(channel, options.Topology, cancellationToken);
            }

            if (options.PrefetchCount > 0)
            {
                await channel.BasicQosAsync(0, options.PrefetchCount, options.GlobalPrefetch, cancellationToken);
            }

            var subscriptionToken = subscriptionCts.Token;
            var consumer = new AsyncEventingBasicConsumer(channel);
            consumer.ReceivedAsync += (_, args) => HandleMessageAsync(channel, args, options, handler, subscriptionToken);

            var consumerTag = await channel.BasicConsumeAsync
            (
                options.QueueName,
                options.AutoAck,
                options.ConsumerTag,
                options.NoLocal,
                options.Exclusive,
                options.Arguments,
                consumer,
                cancellationToken
            );

            return new RabbitMqConsumerSubscription(lease, channel, consumerTag, subscriptionCts);
        }
        catch
        {
            subscriptionCts.Dispose();
            await lease.DisposeAsync();
            throw;
        }
    }

    private async Task<RabbitMqConsumerSubscription> SubscribeAmqp10Async<T>
    (
        RabbitMqConsumerOptions options,
        Func<RabbitMqReceivedMessage<T>, CancellationToken, Task<RabbitMqConsumeResult>> handler,
        CancellationToken cancellationToken
    )
    {
        if (_amqp10ConnectionManager is null)
        {
            throw new InvalidOperationException(
                "AMQP 1.0 consumption requires an IRabbitMqAmqp10ConnectionManager. Subscribe with RabbitMqConsumerProtocol.Amqp10 on a client that owns an AMQP 1.0 connection.");
        }

        if (options.Topology is not null)
        {
            await DeclareTopologyAsync(options, cancellationToken);
        }

        var connection = await _amqp10ConnectionManager.GetConnectionAsync(cancellationToken);
        var subscriptionCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        try
        {
            var subscriptionToken = subscriptionCts.Token;
            var builder = connection.ConsumerBuilder()
                .Queue(options.QueueName)
                .MessageHandler((context, message) => HandleAmqp10MessageAsync(context, message, options, handler, subscriptionToken));

            if (options.PrefetchCount > 0)
            {
                builder = builder.InitialCredits(options.PrefetchCount);
            }

            builder = builder.SettleStrategy
            (
                options.AutoAck ? ConsumerSettleStrategy.PreSettled : ConsumerSettleStrategy.ExplicitSettle
            );

            var consumer = await builder.BuildAndStartAsync(cancellationToken);
            return new RabbitMqConsumerSubscription(new Amqp10ConsumerSession(consumer, subscriptionCts));
        }
        catch
        {
            subscriptionCts.Dispose();
            throw;
        }
    }

    private async Task DeclareTopologyAsync(RabbitMqConsumerOptions options, CancellationToken cancellationToken)
    {
        var lease = await _consumerChannelProvider.RentAsync(options.ResolveConsumerName(), cancellationToken);
        try
        {
            await RabbitMqTopologyInitializer.InitializeAsync(lease.Channel, options.Topology!, cancellationToken);
        }
        finally
        {
            await lease.DisposeAsync();
        }
    }

    private async Task HandleMessageAsync<T>
    (
        IChannel channel,
        BasicDeliverEventArgs args,
        RabbitMqConsumerOptions options,
        Func<RabbitMqReceivedMessage<T>, CancellationToken, Task<RabbitMqConsumeResult>> handler,
        CancellationToken cancellationToken
    )
    {
        var body = args.Body.ToArray();
        var guard = CreateRetryGuard(options, args.BasicProperties.MessageId, body);
        var delivery = options.AutoAck
            ? null
            : new RabbitMqDeliveryHandle(channel, args.DeliveryTag, _serializer, guard);
        try
        {
            var payload = _serializer.Deserialize<T>(body);
            var message = new RabbitMqReceivedMessage<T>
            (
                payload,
                CreateMessageContext(args),
                body,
                delivery
            );

            var result = await handler(message, cancellationToken);

            if (!options.AutoAck && result.Disposition != RabbitMqConsumeDisposition.Handled && !(delivery?.IsSettled ?? false))
            {
                await ApplyConsumeResultAsync(channel, args.DeliveryTag, result, guard, cancellationToken);
            }
        }
        catch
        {
            if (!options.AutoAck && !(delivery?.IsSettled ?? false) && channel.IsOpen)
            {
                // The guard remembers its decision, so a settlement that already charged this delivery
                // (and then failed) is not charged again here.
                var requeue = options.RequeueOnFailure && (guard?.TryBeginRetry() ?? true);
                await channel.BasicNackAsync(args.DeliveryTag, false, requeue, CancellationToken.None);
                if (!requeue)
                {
                    guard?.Complete();
                }
            }

            throw;
        }
    }

    private async Task HandleAmqp10MessageAsync<T>
    (
        IContext context,
        IMessage message,
        RabbitMqConsumerOptions options,
        Func<RabbitMqReceivedMessage<T>, CancellationToken, Task<RabbitMqConsumeResult>> handler,
        CancellationToken cancellationToken
    )
    {
        var body = ReadBody(message);
        var guard = CreateRetryGuard(options, TryGet(message.MessageId), body);
        var delivery = options.AutoAck
            ? null
            : new RabbitMqAmqp10DeliveryHandle(context, ResolveDelayedRetrySupport(options), guard);
        try
        {
            var payload = _serializer.Deserialize<T>(body);
            var received = new RabbitMqReceivedMessage<T>
            (
                payload,
                CreateAmqp10MessageContext(message),
                body,
                delivery
            );

            var result = await handler(received, cancellationToken);

            if (!options.AutoAck && result.Disposition != RabbitMqConsumeDisposition.Handled && !(delivery?.IsSettled ?? false))
            {
                await ApplyAmqp10ConsumeResultAsync(delivery!, result, cancellationToken);
            }
        }
        catch
        {
            if (delivery is null || delivery.IsSettled)
            {
                throw;
            }

            await delivery.NackAsync(options.RequeueOnFailure, CancellationToken.None);

            throw;
        }
    }

    private RabbitMqRetryGuard? CreateRetryGuard(RabbitMqConsumerOptions options, object? messageId, ReadOnlyMemory<byte> body)
        => options.TracksRetries(_logger is not null)
            ? new RabbitMqRetryGuard
            (
                _retryTracker,
                options.QueueName,
                messageId,
                body,
                options.MaxRequeueAttempts,
                options.RequeueWarningThreshold,
                _logger
            )
            : null;

    private static async Task ApplyConsumeResultAsync
    (
        IChannel channel,
        ulong deliveryTag,
        RabbitMqConsumeResult result,
        RabbitMqRetryGuard? guard,
        CancellationToken cancellationToken
    )
    {
        switch (result.Disposition)
        {
            case RabbitMqConsumeDisposition.Ack:
                await channel.BasicAckAsync(deliveryTag, false, cancellationToken);
                guard?.Complete();
                break;
            case RabbitMqConsumeDisposition.Reject:
                await channel.BasicRejectAsync(deliveryTag, false, cancellationToken);
                guard?.Complete();
                break;
            case RabbitMqConsumeDisposition.Requeue:
                var requeue = guard?.TryBeginRetry() ?? true;
                await channel.BasicNackAsync(deliveryTag, false, requeue, cancellationToken);
                if (!requeue)
                {
                    guard?.Complete();
                }

                break;
            case RabbitMqConsumeDisposition.Handled:
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(result), result.Disposition, "Unknown consume disposition.");
        }
    }

    private static Task ApplyAmqp10ConsumeResultAsync
    (
        IRabbitMqDeliveryHandle delivery,
        RabbitMqConsumeResult result,
        CancellationToken cancellationToken
    )
        => result.Disposition switch
        {
            RabbitMqConsumeDisposition.Ack => delivery.AckAsync(cancellationToken),
            RabbitMqConsumeDisposition.Reject => delivery.RejectAsync(cancellationToken),
            RabbitMqConsumeDisposition.Requeue => delivery.NackAsync(requeue: true, cancellationToken),
            RabbitMqConsumeDisposition.Handled => Task.CompletedTask,
            _ => throw new ArgumentOutOfRangeException(nameof(result), result.Disposition, "Unknown consume disposition.")
        };

    private static bool? ResolveDelayedRetrySupport(RabbitMqConsumerOptions options)
    {
        var queue = options.Topology?.Queue?.Name == options.QueueName
            ? options.Topology.Queue
            : options.Topology?.Queues.FirstOrDefault(candidate => candidate.Name == options.QueueName);

        if (queue?.Arguments?.TryGetValue("x-queue-type", out var queueType) is not true)
        {
            return null;
        }

        return string.Equals(queueType?.ToString(), "quorum", StringComparison.Ordinal);
    }

    private static RabbitMqMessageContext CreateMessageContext(BasicDeliverEventArgs args)
    {
        var headers = args.BasicProperties.Headers is null
            ? new Dictionary<string, object?>()
            : new Dictionary<string, object?>(args.BasicProperties.Headers);

        DateTimeOffset? timestamp = null;
        if (args.BasicProperties.IsTimestampPresent())
        {
            timestamp = DateTimeOffset.FromUnixTimeSeconds(args.BasicProperties.Timestamp.UnixTime);
        }

        return new RabbitMqMessageContext
        {
            AppId = args.BasicProperties.AppId,
            ConsumerTag = args.ConsumerTag,
            ContentType = args.BasicProperties.ContentType,
            ContentEncoding = args.BasicProperties.ContentEncoding,
            Type = RabbitMqPropertyMapping.ResolveAmqp091Type(args.BasicProperties.Type, headers),
            Expiration = args.BasicProperties.Expiration,
            CorrelationId = args.BasicProperties.CorrelationId,
            DeliveryTag = args.DeliveryTag,
            Exchange = args.Exchange,
            Headers = headers,
            MessageId = args.BasicProperties.MessageId,
            Redelivered = args.Redelivered,
            ReplyTo = args.BasicProperties.ReplyTo,
            RoutingKey = args.RoutingKey,
            TimestampUtc = timestamp
        };
    }

    private static RabbitMqMessageContext CreateAmqp10MessageContext(IMessage message)
    {
        var deliveryCount = TryGet(message.DeliveryCount);
        var headers = TryGetProperties(message);
        var creationTime = TryGet(message.CreationTime);

        return new RabbitMqMessageContext
        {
            AppId = RabbitMqPropertyMapping.ResolveAmqp10AppId(message),
            Type = RabbitMqPropertyMapping.ResolveAmqp10Type(message),
            ContentType = TryGet(message.ContentType),
            ContentEncoding = TryGet(message.ContentEncoding),
            CorrelationId = TryGet(message.CorrelationId)?.ToString(),
            DeliveryCount = deliveryCount,
            Headers = headers,
            MessageId = TryGet(message.MessageId)?.ToString(),
            Redelivered = deliveryCount > 0,
            ReplyTo = TryGet(message.ReplyTo),
            TimestampUtc = creationTime == default ? null : new DateTimeOffset(DateTime.SpecifyKind(creationTime, DateTimeKind.Utc))
        };
    }

    private static ReadOnlyMemory<byte> ReadBody(IMessage message)
    {
        try
        {
            return message.Body();
        }
        catch (InvalidCastException)
        {
            return Encoding.UTF8.GetBytes(message.BodyAsString());
        }
        catch (InvalidOperationException)
        {
            return Encoding.UTF8.GetBytes(message.BodyAsString());
        }
    }

    private static T? TryGet<T>(Func<T> getter)
    {
        try
        {
            return getter();
        }
        catch (FieldNotSetException)
        {
            return default;
        }
        catch (NullReferenceException)
        {
            return default;
        }
    }

    private static IReadOnlyDictionary<string, object?> TryGetProperties(IMessage message)
    {
        try
        {
            var properties = message.Properties();
            var headers = new Dictionary<string, object?>(properties.Count);
            foreach (var pair in properties)
            {
                var key = pair.Key?.ToString();
                if (key is not null)
                {
                    headers[key] = pair.Value;
                }
            }

            return headers;
        }
        catch (FieldNotSetException)
        {
            return new Dictionary<string, object?>();
        }
    }
}
