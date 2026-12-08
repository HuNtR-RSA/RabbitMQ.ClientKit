using System.Globalization;
using System.Text;
using Amqp.Framing;
using RabbitMQ.AMQP.Client;
using RabbitMQ.AMQP.Client.Impl;
using RabbitMQ.Client;
using RabbitMQ.ClientKit.Channel;
using RabbitMQ.ClientKit.Configuration;
using RabbitMQ.ClientKit.Connection;
using RabbitMQ.ClientKit.Models;
using RabbitMQ.ClientKit.Serialization;
using RabbitMQ.ClientKit.Topology;

namespace RabbitMQ.ClientKit.Publishing;

/// <summary>
/// Publishes strongly typed messages to RabbitMQ.
/// </summary>
public sealed class RabbitMqPublisher
(
    IRabbitMqProducerChannelProvider producerChannelProvider,
    IRabbitMqSerializer serializer,
    IRabbitMqAmqp10ConnectionManager? amqp10ConnectionManager = null
)
{
    private readonly IRabbitMqProducerChannelProvider _producerChannelProvider = producerChannelProvider ?? throw new ArgumentNullException(nameof(producerChannelProvider));
    private readonly IRabbitMqSerializer _serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
    private readonly IRabbitMqAmqp10ConnectionManager? _amqp10ConnectionManager = amqp10ConnectionManager;

    /// <summary>
    /// Initializes a publisher that uses AMQP 0-9-1 publishing only.
    /// </summary>
    public RabbitMqPublisher(
        IRabbitMqProducerChannelProvider producerChannelProvider,
        IRabbitMqSerializer serializer)
        : this(producerChannelProvider, serializer, null)
    {
    }

    /// <summary>
    /// Publishes a payload using the supplied options.
    /// </summary>
    /// <typeparam name="T">The payload type.</typeparam>
    /// <param name="message">The payload to publish.</param>
    /// <param name="options">The publish options describing routing, topology, and properties.</param>
    /// <param name="cancellationToken">The cancellation token for the publish operation.</param>
    public async Task PublishAsync<T>(T message, RabbitMqPublishOptions options, CancellationToken cancellationToken = default)
    {
        ValidateOptions(options);

        if (options.HasScheduledDelivery)
        {
            await PublishDelayedAsync(_serializer.Serialize(message), _serializer.ContentType, options, cancellationToken);
            return;
        }

        await using var lease = await _producerChannelProvider.RentAsync
        (
            options.PublisherConfirms,
            options.ConfirmTimeout,
            cancellationToken
        );

        await InitializeTopologyAsync(lease.Channel, options, cancellationToken);

        await PublishCoreAsync
        (
            lease.Channel,
            _serializer.Serialize(message),
            _serializer.ContentType,
            options,
            cancellationToken
        );
    }

    /// <summary>
    /// Publishes a raw byte payload without running serialization.
    /// </summary>
    /// <param name="body">The raw payload to publish.</param>
    /// <param name="options">The publish options describing routing, topology, and properties.</param>
    /// <param name="cancellationToken">The cancellation token for the publish operation.</param>
    public async Task PublishAsync(ReadOnlyMemory<byte> body, RabbitMqPublishOptions options, CancellationToken cancellationToken = default)
    {
        ValidateOptions(options);

        if (options.HasScheduledDelivery)
        {
            await PublishDelayedAsync(body, null, options, cancellationToken);
            return;
        }

        await using var lease = await _producerChannelProvider.RentAsync(
            options.PublisherConfirms,
            options.ConfirmTimeout,
            cancellationToken);

        await InitializeTopologyAsync(lease.Channel, options, cancellationToken);

        await PublishCoreAsync
        (
            lease.Channel,
            body,
            null,
            options,
            cancellationToken
        );
    }

    /// <summary>
    /// Publishes multiple payloads using the supplied options.
    /// </summary>
    /// <typeparam name="T">The payload type.</typeparam>
    /// <param name="messages">The payloads to publish.</param>
    /// <param name="options">The publish options describing routing, topology, and properties shared by the batch.</param>
    /// <param name="cancellationToken">The cancellation token for the publish operation.</param>
    public async Task<RabbitMqPublishBatchResult> PublishBatchAsync<T>(IEnumerable<T> messages, RabbitMqPublishOptions options, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        ValidateOptions(options);

        if (options.HasScheduledDelivery)
        {
            return await PublishDelayedBatchAsync(
                messages,
                message => _serializer.Serialize(message),
                _serializer.ContentType,
                options,
                cancellationToken);
        }

        using var enumerator = messages.GetEnumerator();
        if (!enumerator.MoveNext())
        {
            return RabbitMqPublishBatchResult.Empty;
        }

        IRabbitMqChannelLease lease;
        try
        {
            lease = await _producerChannelProvider.RentAsync
            (
                options.PublisherConfirms,
                options.ConfirmTimeout,
                cancellationToken
            );
        }
        catch
        {
            return RabbitMqPublishBatchResult.NotSent;
        }

        await using (lease)
        {
            try
            {
                await InitializeTopologyAsync(lease.Channel, options, cancellationToken);
            }
            catch
            {
                return RabbitMqPublishBatchResult.NotSent;
            }

            var attempted = 0;
            var confirmed = 0;
            try
            {
                do
                {
                    var body = _serializer.Serialize(enumerator.Current);
                    attempted++;
                    await PublishCoreAsync
                    (
                        lease.Channel,
                        body,
                        _serializer.ContentType,
                        options,
                        cancellationToken
                    );
                    confirmed++;
                }
                while (enumerator.MoveNext());

                return RabbitMqPublishBatchResult.Confirmed(confirmed);
            }
            catch
            {
                return attempted == 0
                    ? RabbitMqPublishBatchResult.NotSent
                    : RabbitMqPublishBatchResult.Unconfirmed(attempted, confirmed);
            }
        }
    }

    /// <summary>
    /// Publishes multiple raw byte payloads using the supplied options.
    /// </summary>
    /// <param name="messages">The raw payloads to publish.</param>
    /// <param name="options">The publish options describing routing, topology, and properties shared by the batch.</param>
    /// <param name="cancellationToken">The cancellation token for the publish operation.</param>
    public async Task<RabbitMqPublishBatchResult> PublishBatchAsync(IEnumerable<ReadOnlyMemory<byte>> messages, RabbitMqPublishOptions options, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        ValidateOptions(options);

        if (options.HasScheduledDelivery)
        {
            return await PublishDelayedBatchAsync(messages, body => body, null, options, cancellationToken);
        }

        using var enumerator = messages.GetEnumerator();
        if (!enumerator.MoveNext())
        {
            return RabbitMqPublishBatchResult.Empty;
        }

        IRabbitMqChannelLease lease;
        try
        {
            lease = await _producerChannelProvider.RentAsync
            (
                options.PublisherConfirms,
                options.ConfirmTimeout,
                cancellationToken
            );
        }
        catch
        {
            return RabbitMqPublishBatchResult.NotSent;
        }

        await using (lease)
        {
            try
            {
                await InitializeTopologyAsync(lease.Channel, options, cancellationToken);
            }
            catch
            {
                return RabbitMqPublishBatchResult.NotSent;
            }

            var attempted = 0;
            var confirmed = 0;
            try
            {
                do
                {
                    attempted++;
                    await PublishCoreAsync
                    (
                        lease.Channel,
                        enumerator.Current,
                        null,
                        options,
                        cancellationToken
                    );
                    confirmed++;
                }
                while (enumerator.MoveNext());

                return RabbitMqPublishBatchResult.Confirmed(confirmed);
            }
            catch
            {
                return RabbitMqPublishBatchResult.Unconfirmed(attempted, confirmed);
            }
        }
    }

    /// <summary>
    /// Declares the specified topology on a producer channel without publishing any messages.
    /// </summary>
    /// <param name="topology">The topology to declare.</param>
    /// <param name="cancellationToken">The cancellation token for the declaration operation.</param>
    public async Task DeclareAsync(RabbitMqTopologyOptions topology, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(topology);

        await using var lease = await _producerChannelProvider.RentAsync
        (
            publisherConfirmationsEnabled: false,
            confirmTimeout: null,
            cancellationToken
        );

        await RabbitMqTopologyInitializer.InitializeAsync(lease.Channel, topology, cancellationToken);
    }

    private async Task InitializeTopologyAsync(IChannel channel, RabbitMqPublishOptions options, CancellationToken cancellationToken)
    {
        if (options.Topology is not null)
        {
            await RabbitMqTopologyInitializer.InitializeAsync(channel, options.Topology, cancellationToken);
        }
    }

    private static async Task PublishCoreAsync
    (
        IChannel channel,
        ReadOnlyMemory<byte> body,
        string? defaultContentType,
        RabbitMqPublishOptions options,
        CancellationToken cancellationToken
    )
    {
        var properties = options.Properties?.ToBasicProperties() ?? new BasicProperties { Persistent = true };

        if (string.IsNullOrWhiteSpace(properties.ContentType) && !string.IsNullOrWhiteSpace(defaultContentType))
        {
            properties.ContentType = defaultContentType;
        }

        await channel.BasicPublishAsync
        (
            options.ExchangeName,
            options.ResolveRoutingKey(),
            options.Mandatory,
            properties,
            body,
            cancellationToken
        );
    }

    private static void ValidateOptions(RabbitMqPublishOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
    }

    private async Task PublishDelayedAsync(
        ReadOnlyMemory<byte> body,
        string? defaultContentType,
        RabbitMqPublishOptions options,
        CancellationToken cancellationToken)
    {
        var connection = await GetDelayedPublishConnectionAsync(cancellationToken);
        await DeclareTopologyAsync(options, cancellationToken);
        using var publisher = await CreateAmqp10PublisherAsync(connection, options, cancellationToken);
        await PublishAmqp10Async(publisher, body, defaultContentType, options, cancellationToken);
    }

    private async Task<RabbitMqPublishBatchResult> PublishDelayedBatchAsync<T>(
        IEnumerable<T> messages,
        Func<T, ReadOnlyMemory<byte>> serialize,
        string? defaultContentType,
        RabbitMqPublishOptions options,
        CancellationToken cancellationToken)
    {
        using var enumerator = messages.GetEnumerator();
        if (!enumerator.MoveNext())
        {
            return RabbitMqPublishBatchResult.Empty;
        }

        IPublisher publisher;
        try
        {
            var connection = await GetDelayedPublishConnectionAsync(cancellationToken);
            await DeclareTopologyAsync(options, cancellationToken);
            publisher = await CreateAmqp10PublisherAsync(connection, options, cancellationToken);
        }
        catch
        {
            return RabbitMqPublishBatchResult.NotSent;
        }

        using (publisher)
        {
            var attempted = 0;
            var confirmed = 0;
            try
            {
                do
                {
                    var body = serialize(enumerator.Current);
                    attempted++;
                    await PublishAmqp10Async(publisher, body, defaultContentType, options, cancellationToken);
                    confirmed++;
                }
                while (enumerator.MoveNext());

                return RabbitMqPublishBatchResult.Confirmed(confirmed);
            }
            catch
            {
                return attempted == 0
                    ? RabbitMqPublishBatchResult.NotSent
                    : RabbitMqPublishBatchResult.Unconfirmed(attempted, confirmed);
            }
        }
    }

    private async Task DeclareTopologyAsync(RabbitMqPublishOptions options, CancellationToken cancellationToken)
    {
        if (options.Topology is null)
        {
            return;
        }

        await using var lease = await _producerChannelProvider.RentAsync(false, null, cancellationToken);
        await RabbitMqTopologyInitializer.InitializeAsync(
            lease.Channel,
            CreateDelayedTopology(options),
            cancellationToken);
    }

    private static RabbitMqTopologyOptions CreateDelayedTopology(RabbitMqPublishOptions options)
    {
        var topology = options.Topology!;
        return new RabbitMqTopologyOptions
        {
            Exchange = topology.Exchange,
            Queue = topology.Queue is null ? null : RequireQuorumQueue(topology.Queue),
            Queues = topology.Queues
                .Select(queue => queue.Name == options.QueueName ? RequireQuorumQueue(queue) : queue)
                .ToArray(),
            Bindings = topology.Bindings
        };
    }

    private static RabbitMqQueueOptions RequireQuorumQueue(RabbitMqQueueOptions queue)
    {
        if (!queue.Durable)
        {
            throw new InvalidOperationException(
                $"Delayed publishing requires queue '{queue.Name}' to be durable because it must be a quorum queue.");
        }

        var arguments = queue.Arguments is null
            ? new Dictionary<string, object?>()
            : new Dictionary<string, object?>(queue.Arguments);

        if (arguments.TryGetValue("x-queue-type", out var queueType) &&
            !string.Equals(queueType?.ToString(), "quorum", StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"Delayed publishing requires queue '{queue.Name}' to be a quorum queue, not '{queueType}'.");
        }

        arguments.TryAdd("x-queue-type", "quorum");
        return new RabbitMqQueueOptions
        {
            Name = queue.Name,
            Durable = queue.Durable,
            Exclusive = queue.Exclusive,
            AutoDelete = queue.AutoDelete,
            Arguments = arguments
        };
    }

    private async ValueTask<RabbitMQ.AMQP.Client.IConnection> GetDelayedPublishConnectionAsync(
        CancellationToken cancellationToken)
    {
        if (_amqp10ConnectionManager is null)
        {
            throw new InvalidOperationException(
                "Delayed publishing requires an AMQP 1.0 connection. Construct the client with an IRabbitMqAmqp10ConnectionManager.");
        }

        var connection = await _amqp10ConnectionManager.GetConnectionAsync(cancellationToken);
        var brokerVersionText = GetBrokerVersion(connection.Properties);
        if (!TryParseBrokerVersion(brokerVersionText, out var brokerVersion))
        {
            throw new InvalidOperationException(
                "Delayed publishing requires RabbitMQ 4.4 or newer, but the broker version could not be determined.");
        }

        if (brokerVersion < new Version(4, 4))
        {
            throw new InvalidOperationException(
                $"Delayed publishing requires RabbitMQ 4.4 or newer; connected broker is {brokerVersionText}.");
        }

        return connection;
    }

    private static async Task<IPublisher> CreateAmqp10PublisherAsync(
        RabbitMQ.AMQP.Client.IConnection connection,
        RabbitMqPublishOptions options,
        CancellationToken cancellationToken)
    {
        var builder = connection.PublisherBuilder();

        if (!string.IsNullOrWhiteSpace(options.ExchangeName))
        {
            builder = builder.Exchange(options.ExchangeName);
            var routingKey = options.ResolveRoutingKey();
            if (!string.IsNullOrWhiteSpace(routingKey))
            {
                builder = builder.Key(routingKey);
            }
        }
        else
        {
            builder = builder.Queue(options.ResolveRoutingKey());
        }

        return await builder.BuildAsync(cancellationToken);
    }

    private static string? GetBrokerVersion(IReadOnlyDictionary<string, object> properties)
    {
        foreach (var key in new[] { "version", "rabbitmq.version", "rabbitmq_version" })
        {
            if (properties.TryGetValue(key, out var value))
            {
                return value.ToString();
            }
        }

        return null;
    }

    private static bool TryParseBrokerVersion(string? value, out Version version)
    {
        if (!string.IsNullOrWhiteSpace(value))
        {
            var separator = value.IndexOfAny(['-', '+']);
            var normalized = separator < 0 ? value : value[..separator];
            return Version.TryParse(normalized, out version!);
        }

        version = new Version();
        return false;
    }

    private static async Task PublishAmqp10Async(
        IPublisher publisher,
        ReadOnlyMemory<byte> body,
        string? defaultContentType,
        RabbitMqPublishOptions options,
        CancellationToken cancellationToken)
    {
        var message = CreateAmqp10Message(body, defaultContentType, options);
        var result = await publisher.PublishAsync(message, cancellationToken);
        if (result.Outcome.State != OutcomeState.Accepted)
        {
            throw new InvalidOperationException(
                $"AMQP 1.0 publish was {result.Outcome.State.ToString().ToLowerInvariant()}. {result.Outcome.Error}");
        }
    }

    private static IMessage CreateAmqp10Message(
        ReadOnlyMemory<byte> body,
        string? defaultContentType,
        RabbitMqPublishOptions options)
    {
        var properties = options.Properties;
        var message = new AmqpMessage(body.ToArray());

        var contentType = properties?.ContentType;
        if (string.IsNullOrWhiteSpace(contentType))
        {
            contentType = defaultContentType;
        }

        if (!string.IsNullOrWhiteSpace(contentType))
        {
            message.ContentType(contentType);
        }

        if (properties is not null)
        {
            if (!string.IsNullOrWhiteSpace(properties.ContentEncoding))
            {
                message.ContentEncoding(properties.ContentEncoding);
            }

            if (!string.IsNullOrWhiteSpace(properties.MessageId))
            {
                message.MessageId(properties.MessageId);
            }

            if (!string.IsNullOrWhiteSpace(properties.CorrelationId))
            {
                message.CorrelationId(properties.CorrelationId);
            }

            if (!string.IsNullOrWhiteSpace(properties.ReplyTo))
            {
                message.ReplyTo(properties.ReplyTo);
            }

            if (!string.IsNullOrWhiteSpace(properties.UserId))
            {
                message.UserId(Encoding.UTF8.GetBytes(properties.UserId));
            }

            if (!string.IsNullOrWhiteSpace(properties.Type))
            {
                message.Subject(properties.Type);
            }

            if (properties.TimestampUtc.HasValue)
            {
                message.CreationTime(properties.TimestampUtc.Value.UtcDateTime);
            }

            if (properties.Headers is not null)
            {
                foreach (var (key, value) in properties.Headers)
                {
                    if (value is not null)
                    {
                        message.Property(key, value);
                    }
                }
            }

            if (!string.IsNullOrWhiteSpace(properties.AppId))
            {
                throw new NotSupportedException(
                    "AppId has no equivalent AMQP 1.0 standard property and is not supported for delayed publishing.");
            }

            if (!string.IsNullOrWhiteSpace(properties.Expiration))
            {
                if (!long.TryParse(properties.Expiration, NumberStyles.None, CultureInfo.InvariantCulture, out var ttlMilliseconds) ||
                    ttlMilliseconds < 0)
                {
                    throw new InvalidOperationException(
                        "Expiration must be a non-negative whole number of milliseconds for delayed publishing.");
                }

                message.AbsoluteExpiryTime(DateTimeOffset.UtcNow.AddMilliseconds(ttlMilliseconds).UtcDateTime);
            }
        }

        message.Durable(properties?.Persistent ?? true);
        if (properties?.Priority is { } priority)
        {
            message.NativeMessage.Header = message.NativeMessage.Header is { } header
                ? header
                : new Header();
            message.NativeMessage.Header.Priority = priority;
        }

        if (options.HasScheduledDelivery)
        {
            message.Annotation
            (
                "x-opt-delivery-time",
                options.ResolveDeliveryTime(DateTimeOffset.UtcNow).ToUnixTimeMilliseconds()
            );
        }

        return message;
    }
}