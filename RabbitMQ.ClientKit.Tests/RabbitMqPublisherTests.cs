using NSubstitute;
using NSubstitute.ExceptionExtensions;
using RabbitMQ.AMQP.Client;
using RabbitMQ.Client;
using RabbitMQ.ClientKit.Channel;
using RabbitMQ.ClientKit.Configuration;
using RabbitMQ.ClientKit.Connection;
using RabbitMQ.ClientKit.Models;
using RabbitMQ.ClientKit.Publishing;
using RabbitMQ.ClientKit.Serialization;
using RabbitMQ.ClientKit.Tests.Support;

namespace RabbitMQ.ClientKit.Tests;

public sealed class RabbitMqPublisherTests
{
    [Fact]
    public async Task PublishAsync_UsesQueueNameAsRoutingKeyAndSerializerContentType()
    {
        var provider = Substitute.For<IRabbitMqProducerChannelProvider>();
        var lease = Substitute.For<IRabbitMqChannelLease>();
        var channel = Substitute.For<IChannel>();
        var serializer = Substitute.For<IRabbitMqSerializer>();
        var body = new ReadOnlyMemory<byte>([1, 2, 3]);

        lease.Channel.Returns(channel);
        provider.RentAsync(Arg.Any<bool>(), Arg.Any<TimeSpan?>(), Arg.Any<CancellationToken>())
            .Returns(new ValueTask<IRabbitMqChannelLease>(lease));
        serializer.Serialize(Arg.Any<TestMessage>()).Returns(body);
        serializer.ContentType.Returns("application/json");

        var publisher = new RabbitMqPublisher(provider, serializer);

        await publisher.PublishAsync(
            new TestMessage { Value = "hello" },
            new RabbitMqPublishOptions
            {
                QueueName = "orders.created",
                Properties = new RabbitMqMessageProperties
                {
                    CorrelationId = "corr-1"
                }
            });

        await channel.Received(1).BasicPublishAsync
        (
            string.Empty,
            "orders.created",
            false,
            Arg.Is<BasicProperties>
            (
                properties =>
                    properties.ContentType == "application/json" &&
                    properties.CorrelationId == "corr-1" &&
                    properties.Persistent
            ),
            body,
            Arg.Any<CancellationToken>()
        );

        await lease.Received(1).DisposeAsync();
    }

    [Fact]
    public async Task PublishAsync_RawBytes_DoesNotCallSerializer()
    {
        var provider = Substitute.For<IRabbitMqProducerChannelProvider>();
        var lease = Substitute.For<IRabbitMqChannelLease>();
        var channel = Substitute.For<IChannel>();
        var serializer = Substitute.For<IRabbitMqSerializer>();
        var body = new ReadOnlyMemory<byte>([9, 8, 7]);

        lease.Channel.Returns(channel);
        provider.RentAsync
        (
            Arg.Any<bool>(),
            Arg.Any<TimeSpan?>(),
            Arg.Any<CancellationToken>()
        ).Returns(new ValueTask<IRabbitMqChannelLease>(lease));

        var publisher = new RabbitMqPublisher(provider, serializer);

        await publisher.PublishAsync
        (
            body,
            new RabbitMqPublishOptions
            {
                QueueName = "orders.raw"
            }
        );

        serializer.DidNotReceive().Serialize(Arg.Any<object>());
        await channel.Received(1).BasicPublishAsync
        (
            string.Empty,
            "orders.raw",
            false,
            Arg.Is<BasicProperties>(p => p.Persistent),
            body,
            Arg.Any<CancellationToken>()
        );
    }

    [Fact]
    public async Task PublishAsync_Delay_TakesPrecedenceOverDeliverAt()
    {
        var provider = Substitute.For<IRabbitMqProducerChannelProvider>();
        var serializer = Substitute.For<IRabbitMqSerializer>();
        var connectionManager = Substitute.For<IRabbitMqAmqp10ConnectionManager>();
        var connection = Substitute.For<RabbitMQ.AMQP.Client.IConnection>();
        var builder = Substitute.For<IPublisherBuilder>();
        var amqpPublisher = Substitute.For<IPublisher>();
        var body = new ReadOnlyMemory<byte>([1, 2, 3]);
        IMessage? publishedMessage = null;

        serializer.Serialize(Arg.Any<TestMessage>()).Returns(body);
        serializer.ContentType.Returns("application/json");
        connectionManager.GetConnectionAsync(Arg.Any<CancellationToken>())
            .Returns(new ValueTask<RabbitMQ.AMQP.Client.IConnection>(connection));
        connection.Properties.Returns(new Dictionary<string, object> { ["version"] = "4.4.0" });
        connection.PublisherBuilder().Returns(builder);
        builder.Exchange("orders").Returns(builder);
        builder.Key("orders.created").Returns(builder);
        builder.BuildAsync(Arg.Any<CancellationToken>()).Returns(amqpPublisher);
        amqpPublisher.PublishAsync(Arg.Any<IMessage>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                publishedMessage = call.Arg<IMessage>();
                return Task.FromResult(new PublishResult(
                    publishedMessage,
                    new PublishOutcome(OutcomeState.Accepted, null)));
            });

        var beforePublish = DateTimeOffset.UtcNow;
        var publisher = new RabbitMqPublisher(provider, serializer, connectionManager);

        await publisher.PublishAsync(
            new TestMessage { Value = "delayed" },
            new RabbitMqPublishOptions
            {
                ExchangeName = "orders",
                RoutingKey = "orders.created",
                Delay = TimeSpan.FromMilliseconds(2500),
                DeliverAt = beforePublish.AddDays(-1),
                Properties = new RabbitMqMessageProperties
                {
                    Headers = new Dictionary<string, object?> { ["tenant"] = "north" },
                    Expiration = "30000",
                    Priority = 4,
                    Type = "order-created"
                }
            });

        Assert.NotNull(publishedMessage);
        Assert.Equal("application/json", publishedMessage.ContentType());
        Assert.Equal("north", publishedMessage.Property("tenant"));
        Assert.Equal("order-created", publishedMessage.Subject());
        Assert.Equal(body.ToArray(), publishedMessage.Body());
        Assert.Equal(4, ((RabbitMQ.AMQP.Client.Impl.AmqpMessage)publishedMessage).NativeMessage.Header.Priority);
        Assert.InRange(
            publishedMessage.AbsoluteExpiryTime(),
            beforePublish.AddSeconds(29).UtcDateTime,
            DateTimeOffset.UtcNow.AddSeconds(31).UtcDateTime);

        var deliveryTime = (long)publishedMessage.Annotation("x-opt-delivery-time");
        Assert.InRange(
            deliveryTime,
            beforePublish.AddMilliseconds(2500).ToUnixTimeMilliseconds(),
            DateTimeOffset.UtcNow.AddMilliseconds(2500).ToUnixTimeMilliseconds());
        await amqpPublisher.Received(1).PublishAsync(publishedMessage, Arg.Any<CancellationToken>());
        await provider.DidNotReceive().RentAsync(
            Arg.Any<bool>(),
            Arg.Any<TimeSpan?>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_DeliverAt_PublishesAmqp10MessageAtAbsoluteTime()
    {
        var provider = Substitute.For<IRabbitMqProducerChannelProvider>();
        var serializer = Substitute.For<IRabbitMqSerializer>();
        var connectionManager = Substitute.For<IRabbitMqAmqp10ConnectionManager>();
        var connection = Substitute.For<RabbitMQ.AMQP.Client.IConnection>();
        var builder = Substitute.For<IPublisherBuilder>();
        var amqpPublisher = Substitute.For<IPublisher>();
        var body = new ReadOnlyMemory<byte>([4, 5, 6]);
        var deliverAt = new DateTimeOffset(2035, 6, 7, 8, 9, 10, 123, TimeSpan.FromHours(2));
        IMessage? publishedMessage = null;

        connectionManager.GetConnectionAsync(Arg.Any<CancellationToken>())
            .Returns(new ValueTask<RabbitMQ.AMQP.Client.IConnection>(connection));
        connection.Properties.Returns(new Dictionary<string, object> { ["version"] = "4.4.0" });
        connection.PublisherBuilder().Returns(builder);
        builder.Queue("orders.scheduled").Returns(builder);
        builder.BuildAsync(Arg.Any<CancellationToken>()).Returns(amqpPublisher);
        amqpPublisher.PublishAsync(Arg.Any<IMessage>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                publishedMessage = call.Arg<IMessage>();
                return Task.FromResult(new PublishResult(
                    publishedMessage,
                    new PublishOutcome(OutcomeState.Accepted, null)));
            });

        var publisher = new RabbitMqPublisher(provider, serializer, connectionManager);

        await publisher.PublishAsync(
            body,
            new RabbitMqPublishOptions
            {
                QueueName = "orders.scheduled",
                DeliverAt = deliverAt
            });

        Assert.NotNull(publishedMessage);
        Assert.Equal(deliverAt.ToUnixTimeMilliseconds(), publishedMessage.Annotation("x-opt-delivery-time"));
        await provider.DidNotReceive().RentAsync(
            Arg.Any<bool>(),
            Arg.Any<TimeSpan?>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_Delay_MapsAppIdToGroupIdAndTypeToBasicTypeAnnotation()
    {
        var provider = Substitute.For<IRabbitMqProducerChannelProvider>();
        var serializer = Substitute.For<IRabbitMqSerializer>();
        var connectionManager = Substitute.For<IRabbitMqAmqp10ConnectionManager>();
        var connection = Substitute.For<RabbitMQ.AMQP.Client.IConnection>();
        var builder = Substitute.For<IPublisherBuilder>();
        var amqpPublisher = Substitute.For<IPublisher>();
        IMessage? publishedMessage = null;

        connectionManager.GetConnectionAsync(Arg.Any<CancellationToken>())
            .Returns(new ValueTask<RabbitMQ.AMQP.Client.IConnection>(connection));
        connection.Properties.Returns(new Dictionary<string, object> { ["version"] = "4.4.0" });
        connection.PublisherBuilder().Returns(builder);
        builder.Queue("orders.created").Returns(builder);
        builder.BuildAsync(Arg.Any<CancellationToken>()).Returns(amqpPublisher);
        amqpPublisher.PublishAsync(Arg.Any<IMessage>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                publishedMessage = call.Arg<IMessage>();
                return Task.FromResult(new PublishResult(
                    publishedMessage,
                    new PublishOutcome(OutcomeState.Accepted, null)));
            });

        var publisher = new RabbitMqPublisher(provider, serializer, connectionManager);

        await publisher.PublishAsync(
            new ReadOnlyMemory<byte>([1]),
            new RabbitMqPublishOptions
            {
                QueueName = "orders.created",
                Delay = TimeSpan.FromSeconds(1),
                Properties = new RabbitMqMessageProperties { AppId = "orders-api", Type = "order-created" }
            });

        Assert.NotNull(publishedMessage);
        Assert.Equal("orders-api", publishedMessage.GroupId());
        Assert.Equal("order-created", publishedMessage.Annotation("x-basic-type"));
        Assert.Equal("order-created", publishedMessage.Subject());
    }

    [Fact]
    public async Task PublishAsync_Delay_DeclaresPrimaryQueueAsQuorum()
    {
        var provider = Substitute.For<IRabbitMqProducerChannelProvider>();
        var lease = Substitute.For<IRabbitMqChannelLease>();
        var channel = Substitute.For<IChannel>();
        var serializer = Substitute.For<IRabbitMqSerializer>();
        var connectionManager = Substitute.For<IRabbitMqAmqp10ConnectionManager>();
        var connection = Substitute.For<RabbitMQ.AMQP.Client.IConnection>();
        var builder = Substitute.For<IPublisherBuilder>();
        var amqpPublisher = Substitute.For<IPublisher>();

        lease.Channel.Returns(channel);
        provider.RentAsync(false, null, Arg.Any<CancellationToken>())
            .Returns(new ValueTask<IRabbitMqChannelLease>(lease));
        connectionManager.GetConnectionAsync(Arg.Any<CancellationToken>())
            .Returns(new ValueTask<RabbitMQ.AMQP.Client.IConnection>(connection));
        connection.Properties.Returns(new Dictionary<string, object> { ["version"] = "4.4.0" });
        connection.PublisherBuilder().Returns(builder);
        builder.Queue("orders.created").Returns(builder);
        builder.BuildAsync(Arg.Any<CancellationToken>()).Returns(amqpPublisher);
        amqpPublisher.PublishAsync(Arg.Any<IMessage>(), Arg.Any<CancellationToken>())
            .Returns(call => Task.FromResult(
                new PublishResult(call.Arg<IMessage>(), new PublishOutcome(OutcomeState.Accepted, null))));

        var publisher = new RabbitMqPublisher(provider, serializer, connectionManager);
        await publisher.PublishAsync(
            new TestMessage(),
            new RabbitMqPublishOptions
            {
                QueueName = "orders.created",
                Delay = TimeSpan.FromSeconds(1),
                Topology = new RabbitMqTopologyOptions
                {
                    Queue = new RabbitMqQueueOptions
                    {
                        Name = "orders.created",
                        Arguments = new Dictionary<string, object?> { ["x-delivery-limit"] = 5 }
                    }
                }
            });

        await channel.Received(1).QueueDeclareAsync(
            "orders.created",
            true,
            false,
            false,
            Arg.Is<IDictionary<string, object?>>(arguments =>
                (string)arguments["x-queue-type"]! == "quorum" &&
                (int)arguments["x-delivery-limit"]! == 5),
            false,
            false,
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_Delay_RejectsExplicitClassicPrimaryQueue()
    {
        var provider = Substitute.For<IRabbitMqProducerChannelProvider>();
        var lease = Substitute.For<IRabbitMqChannelLease>();
        var channel = Substitute.For<IChannel>();
        var serializer = Substitute.For<IRabbitMqSerializer>();
        var connectionManager = Substitute.For<IRabbitMqAmqp10ConnectionManager>();
        var connection = Substitute.For<RabbitMQ.AMQP.Client.IConnection>();

        lease.Channel.Returns(channel);
        provider.RentAsync(false, null, Arg.Any<CancellationToken>())
            .Returns(new ValueTask<IRabbitMqChannelLease>(lease));
        connectionManager.GetConnectionAsync(Arg.Any<CancellationToken>())
            .Returns(new ValueTask<RabbitMQ.AMQP.Client.IConnection>(connection));
        connection.Properties.Returns(new Dictionary<string, object> { ["version"] = "4.4.0" });

        var publisher = new RabbitMqPublisher(provider, serializer, connectionManager);
        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            publisher.PublishAsync(
                new TestMessage(),
                new RabbitMqPublishOptions
                {
                    QueueName = "orders.created",
                    Delay = TimeSpan.FromSeconds(1),
                    Topology = new RabbitMqTopologyOptions
                    {
                        Queue = new RabbitMqQueueOptions
                        {
                            Name = "orders.created",
                            Arguments = new Dictionary<string, object?>
                            {
                                ["x-queue-type"] = "classic"
                            }
                        }
                    }
                }));

        Assert.Contains("quorum", exception.Message);
        await channel.DidNotReceive().QueueDeclareAsync(
            Arg.Any<string>(),
            Arg.Any<bool>(),
            Arg.Any<bool>(),
            Arg.Any<bool>(),
            Arg.Any<IDictionary<string, object?>>(),
            Arg.Any<bool>(),
            Arg.Any<bool>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_Delay_RejectsRabbitMqBefore44()
    {
        var provider = Substitute.For<IRabbitMqProducerChannelProvider>();
        var serializer = Substitute.For<IRabbitMqSerializer>();
        var connectionManager = Substitute.For<IRabbitMqAmqp10ConnectionManager>();
        var connection = Substitute.For<RabbitMQ.AMQP.Client.IConnection>();

        connectionManager.GetConnectionAsync(Arg.Any<CancellationToken>())
            .Returns(new ValueTask<RabbitMQ.AMQP.Client.IConnection>(connection));
        connection.Properties.Returns(new Dictionary<string, object> { ["version"] = "4.3.9" });

        var publisher = new RabbitMqPublisher(provider, serializer, connectionManager);
        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            publisher.PublishAsync(
                new TestMessage(),
                new RabbitMqPublishOptions
                {
                    QueueName = "orders.created",
                    Delay = TimeSpan.FromSeconds(1)
                }));

        Assert.Contains("4.4", exception.Message);
        Assert.Contains("4.3.9", exception.Message);
        connection.DidNotReceive().PublisherBuilder();
        await provider.DidNotReceive().RentAsync(
            Arg.Any<bool>(),
            Arg.Any<TimeSpan?>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_NegativeDelay_RejectsBeforeRentingChannel()
    {
        var provider = Substitute.For<IRabbitMqProducerChannelProvider>();
        var serializer = Substitute.For<IRabbitMqSerializer>();
        var publisher = new RabbitMqPublisher(provider, serializer);

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            publisher.PublishAsync(
                new TestMessage(),
                new RabbitMqPublishOptions
                {
                    ExchangeName = "orders.delayed",
                    RoutingKey = "orders.created",
                    Delay = TimeSpan.FromMilliseconds(-1)
                }));

        await provider.DidNotReceive().RentAsync(
            Arg.Any<bool>(),
            Arg.Any<TimeSpan?>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_RejectsOptionsWithoutExchangeRoutingKeyOrQueue()
    {
        var provider = Substitute.For<IRabbitMqProducerChannelProvider>();
        var serializer = Substitute.For<IRabbitMqSerializer>();
        var publisher = new RabbitMqPublisher(provider, serializer);

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            publisher.PublishAsync(new TestMessage(), new RabbitMqPublishOptions()));

        await provider.DidNotReceive().RentAsync(Arg.Any<bool>(), Arg.Any<TimeSpan?>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishBatchAsync_EmptyBatch_ReturnsEmpty()
    {
        var provider = Substitute.For<IRabbitMqProducerChannelProvider>();
        var serializer = Substitute.For<IRabbitMqSerializer>();
        var publisher = new RabbitMqPublisher(provider, serializer);

        var result = await publisher.PublishBatchAsync(Array.Empty<TestMessage>(), new RabbitMqPublishOptions
        {
            QueueName = "orders.created"
        });

        Assert.Equal(RabbitMqPublishBatchStatus.Confirmed, result.Status);
        Assert.Equal(0, result.AttemptedCount);
        Assert.Equal(0, result.ConfirmedCount);
        await provider.DidNotReceive().RentAsync(Arg.Any<bool>(), Arg.Any<TimeSpan?>(), Arg.Any<CancellationToken>());
        serializer.DidNotReceive().Serialize(Arg.Any<TestMessage>());
    }

    [Fact]
    public async Task PublishBatchAsync_RentThrows_ReturnsNotSent()
    {
        var provider = Substitute.For<IRabbitMqProducerChannelProvider>();
        var serializer = Substitute.For<IRabbitMqSerializer>();
        provider.RentAsync
        (
            Arg.Any<bool>(),
            Arg.Any<TimeSpan?>(),
            Arg.Any<CancellationToken>()
        ).Returns(_ => ValueTask.FromException<IRabbitMqChannelLease>(new InvalidOperationException("pool exhausted")));

        var publisher = new RabbitMqPublisher(provider, serializer);

        var result = await publisher.PublishBatchAsync
        (
            [new TestMessage { Value = "one" }],
            new RabbitMqPublishOptions { QueueName = "orders.created" }
        );

        Assert.Equal(RabbitMqPublishBatchStatus.NotSent, result.Status);
        Assert.Equal(0, result.AttemptedCount);
        Assert.Equal(0, result.ConfirmedCount);
    }

    [Fact]
    public async Task PublishBatchAsync_DeclareThrows_ReturnsNotSent()
    {
        var provider = Substitute.For<IRabbitMqProducerChannelProvider>();
        var lease = Substitute.For<IRabbitMqChannelLease>();
        var channel = Substitute.For<IChannel>();
        var serializer = Substitute.For<IRabbitMqSerializer>();

        channel.QueueDeclareAsync(Arg.Any<string>(), Arg.Any<bool>(), Arg.Any<bool>(), Arg.Any<bool>(), Arg.Any<IDictionary<string, object?>>(), Arg.Any<bool>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new InvalidOperationException("declare failed"));

        lease.Channel.Returns(channel);
        provider.RentAsync
        (
            Arg.Any<bool>(),
            Arg.Any<TimeSpan?>(),
            Arg.Any<CancellationToken>()
        ).Returns(new ValueTask<IRabbitMqChannelLease>(lease));

        var publisher = new RabbitMqPublisher(provider, serializer);

        var result = await publisher.PublishBatchAsync
        (
            [new TestMessage { Value = "one" }],
            new RabbitMqPublishOptions
            {
                QueueName = "orders.created",
                Topology = new RabbitMqTopologyOptions
                {
                    Queue = new RabbitMqQueueOptions { Name = "orders.created" }
                }
            }
        );

        Assert.Equal(RabbitMqPublishBatchStatus.NotSent, result.Status);
        Assert.Equal(0, result.AttemptedCount);
        Assert.Equal(0, result.ConfirmedCount);
    }

    [Fact]
    public async Task PublishBatchAsync_FirstPublishThrows_ReturnsUnconfirmed10()
    {
        var provider = Substitute.For<IRabbitMqProducerChannelProvider>();
        var lease = Substitute.For<IRabbitMqChannelLease>();
        var channel = Substitute.For<IChannel>();
        var serializer = Substitute.For<IRabbitMqSerializer>();
        var body = new ReadOnlyMemory<byte>([1, 2, 3]);

        channel.BasicPublishAsync
        (
            Arg.Any<string>(),
            Arg.Any<string>(),
            Arg.Any<bool>(),
            Arg.Any<BasicProperties>(),
            Arg.Any<ReadOnlyMemory<byte>>(),
            Arg.Any<CancellationToken>()
        ).Returns(_ => ValueTask.FromException(new TimeoutException("confirm timed out")));

        lease.Channel.Returns(channel);
        provider.RentAsync
        (
            Arg.Any<bool>(),
            Arg.Any<TimeSpan?>(),
            Arg.Any<CancellationToken>()
        ).Returns(new ValueTask<IRabbitMqChannelLease>(lease));

        serializer.Serialize(Arg.Any<TestMessage>()).Returns(body);

        var publisher = new RabbitMqPublisher(provider, serializer);

        var result = await publisher.PublishBatchAsync
        (
            [new TestMessage { Value = "one" }, new TestMessage { Value = "two" }],
            new RabbitMqPublishOptions { QueueName = "orders.created" }
        );

        Assert.Equal(RabbitMqPublishBatchStatus.Unconfirmed, result.Status);
        Assert.Equal(1, result.AttemptedCount);
        Assert.Equal(0, result.ConfirmedCount);
    }

    [Fact]
    public async Task PublishBatchAsync_FirstSerializationThrows_ReturnsNotSent()
    {
        var provider = Substitute.For<IRabbitMqProducerChannelProvider>();
        var lease = Substitute.For<IRabbitMqChannelLease>();
        var channel = Substitute.For<IChannel>();
        var serializer = Substitute.For<IRabbitMqSerializer>();

        lease.Channel.Returns(channel);
        provider.RentAsync
        (
            Arg.Any<bool>(),
            Arg.Any<TimeSpan?>(),
            Arg.Any<CancellationToken>()
        ).Returns(new ValueTask<IRabbitMqChannelLease>(lease));

        serializer.Serialize(Arg.Any<TestMessage>()).Returns(_ => throw new InvalidOperationException("serialize failed"));

        var publisher = new RabbitMqPublisher(provider, serializer);

        var result = await publisher.PublishBatchAsync
        (
            [new TestMessage { Value = "one" }],
            new RabbitMqPublishOptions { QueueName = "orders.created" }
        );

        Assert.Equal(RabbitMqPublishBatchStatus.NotSent, result.Status);
        Assert.Equal(0, result.AttemptedCount);
        Assert.Equal(0, result.ConfirmedCount);
        await channel.DidNotReceive().BasicPublishAsync
        (
            Arg.Any<string>(),
            Arg.Any<string>(),
            Arg.Any<bool>(),
            Arg.Any<BasicProperties>(),
            Arg.Any<ReadOnlyMemory<byte>>(),
            Arg.Any<CancellationToken>()
        );
    }

    [Fact]
    public async Task PublishBatchAsync_AllSucceed_ReturnsConfirmedN()
    {
        var provider = Substitute.For<IRabbitMqProducerChannelProvider>();
        var lease = Substitute.For<IRabbitMqChannelLease>();
        var channel = Substitute.For<IChannel>();
        var serializer = Substitute.For<IRabbitMqSerializer>();
        var body = new ReadOnlyMemory<byte>([1, 2, 3]);
        var messages = new[]
        {
            new TestMessage { Value = "one" },
            new TestMessage { Value = "two" }
        };

        lease.Channel.Returns(channel);
        provider.RentAsync
        (
            Arg.Any<bool>(),
            Arg.Any<TimeSpan?>(),
            Arg.Any<CancellationToken>()
        ).Returns(new ValueTask<IRabbitMqChannelLease>(lease));

        serializer.Serialize(Arg.Any<TestMessage>()).Returns(body);
        serializer.ContentType.Returns("application/json");

        var publisher = new RabbitMqPublisher(provider, serializer);

        var result = await publisher.PublishBatchAsync
        (
            messages,
            new RabbitMqPublishOptions
            {
                QueueName = "orders.created"
            }
        );

        Assert.Equal(RabbitMqPublishBatchStatus.Confirmed, result.Status);
        Assert.Equal(2, result.AttemptedCount);
        Assert.Equal(2, result.ConfirmedCount);
        await provider.Received(1).RentAsync(Arg.Any<bool>(), Arg.Any<TimeSpan?>(), Arg.Any<CancellationToken>());
        await channel.Received(2).BasicPublishAsync
        (
            string.Empty,
            "orders.created",
            false,
            Arg.Any<BasicProperties>(),
            body,
            Arg.Any<CancellationToken>()
        );

        await lease.Received(1).DisposeAsync();
    }

    [Fact]
    public async Task DeclareAsync_DeclaresQueueAndQueuesWithoutPublishing()
    {
        var provider = Substitute.For<IRabbitMqProducerChannelProvider>();
        var lease = Substitute.For<IRabbitMqChannelLease>();
        var channel = Substitute.For<IChannel>();
        var serializer = Substitute.For<IRabbitMqSerializer>();

        lease.Channel.Returns(channel);
        provider.RentAsync
        (
            Arg.Any<bool>(),
            Arg.Any<TimeSpan?>(),
            Arg.Any<CancellationToken>()
        ).Returns(new ValueTask<IRabbitMqChannelLease>(lease));

        var publisher = new RabbitMqPublisher(provider, serializer);

        var topology = new RabbitMqTopologyOptions
        {
            Queue = new RabbitMqQueueOptions { Name = "main-queue", Durable = true },
            Queues =
            [
                new RabbitMqQueueOptions { Name = "failed-queue", Durable = true },
                new RabbitMqQueueOptions { Name = "invalid-queue", Durable = true }
            ]
        };

        await publisher.DeclareAsync(topology);

        await channel.Received(1).QueueDeclareAsync("main-queue", true, false, false, Arg.Any<IDictionary<string, object?>>(), false, false, Arg.Any<CancellationToken>());
        await channel.Received(1).QueueDeclareAsync("failed-queue", true, false, false, Arg.Any<IDictionary<string, object?>>(), false, false, Arg.Any<CancellationToken>());
        await channel.Received(1).QueueDeclareAsync("invalid-queue", true, false, false, Arg.Any<IDictionary<string, object?>>(), false, false, Arg.Any<CancellationToken>());
        await channel.DidNotReceive().BasicPublishAsync
        (
            Arg.Any<string>(),
            Arg.Any<string>(),
            Arg.Any<bool>(),
            Arg.Any<BasicProperties>(),
            Arg.Any<ReadOnlyMemory<byte>>(),
            Arg.Any<CancellationToken>()
        );
    }
}