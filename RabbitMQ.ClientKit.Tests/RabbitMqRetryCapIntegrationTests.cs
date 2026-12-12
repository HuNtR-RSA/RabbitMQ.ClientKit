using System.Collections.Concurrent;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using RabbitMQ.ClientKit.Configuration;
using RabbitMQ.ClientKit.Models;
using RabbitMQ.ClientKit.Tests.Support;

namespace RabbitMQ.ClientKit.Tests;

/// <summary>
/// Verifies, against a real quorum queue with <c>x-delivery-limit</c> and a dead-letter exchange, that the retry cap
/// and unroutable options close the gaps where the broker alone never dead-letters a message.
/// </summary>
[Collection(RabbitMq44AlpineContainerCollection.Name)]
public sealed class RabbitMqRetryCapIntegrationTests(RabbitMq44AlpineContainerFixture fixture)
{
    private static readonly TimeSpan WaitTimeout = TimeSpan.FromSeconds(30);

    [ContainerRuntimeFact]
    [Trait("Category", "Integration")]
    public async Task Amqp091_RequeueResult_WithMaxRequeueAttempts_DeadLettersAfterCap()
    {
        var topology = CreateDeadLetterTopology(out var queueName, out var deadLetterQueueName);
        var attempts = 0;

        await using var client = new RabbitMqClient(fixture.CreateConnectionOptions("RabbitMQ.ClientKit.RetryCap.Requeue"));
        await using var subscription = await client.SubscribeAsync<TestMessage>(
            (_, _) =>
            {
                Interlocked.Increment(ref attempts);
                return Task.FromResult(RabbitMqConsumeResult.Requeue);
            },
            new RabbitMqConsumerOptions
            {
                QueueName = queueName,
                ConsumerName = queueName,
                Protocol = RabbitMqConsumerProtocol.Amqp091,
                MaxRequeueAttempts = 3,
                Topology = topology
            });

        var deadLettered = await SubscribeToDeadLetterQueueAsync(client, deadLetterQueueName);
        await client.PublishAsync(new TestMessage { Value = "poison" }, new RabbitMqPublishOptions { QueueName = queueName, PublisherConfirms = true });

        Assert.Equal("poison", (await deadLettered.WaitAsync(WaitTimeout)).Value);
        Assert.Equal(4, Volatile.Read(ref attempts));
    }

    [ContainerRuntimeFact]
    [Trait("Category", "Integration")]
    public async Task Amqp091_HandlerThrows_WithRequeueOnFailureAndMaxRequeueAttempts_DeadLettersAfterCap()
    {
        var topology = CreateDeadLetterTopology(out var queueName, out var deadLetterQueueName);
        var attempts = 0;

        await using var client = new RabbitMqClient(fixture.CreateConnectionOptions("RabbitMQ.ClientKit.RetryCap.Throw"));
        await using var subscription = await client.SubscribeAsync<TestMessage>(
            (_, _) =>
            {
                Interlocked.Increment(ref attempts);
                throw new InvalidOperationException("boom");
            },
            new RabbitMqConsumerOptions
            {
                QueueName = queueName,
                ConsumerName = queueName,
                Protocol = RabbitMqConsumerProtocol.Amqp091,
                RequeueOnFailure = true,
                MaxRequeueAttempts = 2,
                Topology = topology
            });

        var deadLettered = await SubscribeToDeadLetterQueueAsync(client, deadLetterQueueName);
        await client.PublishAsync(new TestMessage { Value = "throws" }, new RabbitMqPublishOptions { QueueName = queueName, PublisherConfirms = true });

        Assert.Equal("throws", (await deadLettered.WaitAsync(WaitTimeout)).Value);
        Assert.Equal(3, Volatile.Read(ref attempts));
    }

    [ContainerRuntimeFact]
    [Trait("Category", "Integration")]
    public async Task Amqp10_DelayRetryWithoutDeliveryFailure_WithMaxRequeueAttempts_DeadLettersAfterCap()
    {
        var topology = CreateDeadLetterTopology(out var queueName, out var deadLetterQueueName);
        var attempts = 0;

        await using var client = new RabbitMqClient(fixture.CreateConnectionOptions("RabbitMQ.ClientKit.RetryCap.DelayRetry"));
        await using var subscription = await client.SubscribeAsync<TestMessage>(
            async (message, cancellationToken) =>
            {
                Interlocked.Increment(ref attempts);
                await message.Delivery!.DelayRetryAsync(TimeSpan.FromMilliseconds(200), deliveryFailed: false, cancellationToken);
                return RabbitMqConsumeResult.Handled;
            },
            new RabbitMqConsumerOptions
            {
                QueueName = queueName,
                ConsumerName = queueName,
                Protocol = RabbitMqConsumerProtocol.Amqp10,
                MaxRequeueAttempts = 2,
                Topology = topology
            });

        var deadLettered = await SubscribeToDeadLetterQueueAsync(client, deadLetterQueueName);
        await client.PublishAsync(new TestMessage { Value = "delayed" }, new RabbitMqPublishOptions { QueueName = queueName, PublisherConfirms = true });

        Assert.Equal("delayed", (await deadLettered.WaitAsync(WaitTimeout)).Value);
        Assert.Equal(3, Volatile.Read(ref attempts));
    }

    [ContainerRuntimeFact]
    [Trait("Category", "Integration")]
    public async Task Amqp10_RequeueResult_WithMaxRequeueAttempts_DeadLettersAfterCap()
    {
        var topology = CreateDeadLetterTopology(out var queueName, out var deadLetterQueueName);
        var attempts = 0;

        await using var client = new RabbitMqClient(fixture.CreateConnectionOptions("RabbitMQ.ClientKit.RetryCap.Amqp10Requeue"));
        await using var subscription = await client.SubscribeAsync<TestMessage>(
            (_, _) =>
            {
                Interlocked.Increment(ref attempts);
                return Task.FromResult(RabbitMqConsumeResult.Requeue);
            },
            new RabbitMqConsumerOptions
            {
                QueueName = queueName,
                ConsumerName = queueName,
                Protocol = RabbitMqConsumerProtocol.Amqp10,
                MaxRequeueAttempts = 2,
                Topology = topology
            });

        var deadLettered = await SubscribeToDeadLetterQueueAsync(client, deadLetterQueueName);
        await client.PublishAsync(new TestMessage { Value = "amqp10" }, new RabbitMqPublishOptions { QueueName = queueName, PublisherConfirms = true });

        Assert.Equal("amqp10", (await deadLettered.WaitAsync(WaitTimeout)).Value);
        Assert.Equal(3, Volatile.Read(ref attempts));
    }

    [ContainerRuntimeFact]
    [Trait("Category", "Integration")]
    public async Task PublishAsync_UnroutableWithConfirms_DoesNotThrowByDefault()
    {
        var topology = CreateUnroutableTopology(out var exchangeName);
        await using var client = new RabbitMqClient(fixture.CreateConnectionOptions("RabbitMQ.ClientKit.Unroutable.Default"));

        await client.PublishAsync(
            new TestMessage { Value = "lost" },
            new RabbitMqPublishOptions
            {
                ExchangeName = exchangeName,
                RoutingKey = "nobody-listens",
                Topology = topology,
                PublisherConfirms = true
            });
    }

    [ContainerRuntimeFact]
    [Trait("Category", "Integration")]
    public async Task PublishAsync_UnroutableWithConfirms_AndThrowOnUnroutable_Throws()
    {
        var topology = CreateUnroutableTopology(out var exchangeName);
        await using var client = new RabbitMqClient(fixture.CreateConnectionOptions("RabbitMQ.ClientKit.Unroutable.Throw"));

        var exception = await Assert.ThrowsAsync<PublishReturnException>(() => client.PublishAsync(
            new TestMessage { Value = "lost" },
            new RabbitMqPublishOptions
            {
                ExchangeName = exchangeName,
                RoutingKey = "nobody-listens",
                Topology = topology,
                PublisherConfirms = true,
                ThrowOnUnroutable = true
            }));

        Assert.Equal(312, exception.ReplyCode);
    }

    [ContainerRuntimeFact]
    [Trait("Category", "Integration")]
    public async Task PublishAsync_RoutableWithThrowOnUnroutable_Succeeds()
    {
        var topology = CreateUnroutableTopology(out var exchangeName);
        await using var client = new RabbitMqClient(fixture.CreateConnectionOptions("RabbitMQ.ClientKit.Unroutable.Routable"));

        await client.PublishAsync(
            new TestMessage { Value = "routed" },
            new RabbitMqPublishOptions
            {
                ExchangeName = exchangeName,
                RoutingKey = "bound",
                Topology = topology,
                PublisherConfirms = true,
                ThrowOnUnroutable = true
            });
    }

    private static async Task<Task<TestMessage>> SubscribeToDeadLetterQueueAsync(RabbitMqClient client, string deadLetterQueueName)
    {
        var received = new TaskCompletionSource<TestMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        _ = await client.SubscribeAsync<TestMessage>(
            (message, _) =>
            {
                received.TrySetResult(message.Payload);
                return Task.FromResult(RabbitMqConsumeResult.Ack);
            },
            new RabbitMqConsumerOptions
            {
                QueueName = deadLetterQueueName,
                ConsumerName = deadLetterQueueName,
                Protocol = RabbitMqConsumerProtocol.Amqp091
            });

        return received.Task;
    }

    private static RabbitMqTopologyOptions CreateDeadLetterTopology(out string queueName, out string deadLetterQueueName)
    {
        queueName = RabbitMqTestResources.CreateUniqueName("retry-cap");
        deadLetterQueueName = $"{queueName}.dlq";
        var deadLetterExchange = $"{queueName}.dlx";

        return new RabbitMqTopologyOptions
        {
            Exchange = new RabbitMqExchangeOptions { Name = deadLetterExchange, Type = ExchangeType.Direct },
            Queue = new RabbitMqQueueOptions
            {
                Name = queueName,
                Arguments = new Dictionary<string, object?>
                {
                    ["x-queue-type"] = "quorum",
                    ["x-delivery-limit"] = 3,
                    ["x-dead-letter-exchange"] = deadLetterExchange,
                    ["x-dead-letter-routing-key"] = deadLetterQueueName
                }
            },
            Queues = [new RabbitMqQueueOptions { Name = deadLetterQueueName }],
            Bindings =
            [
                new RabbitMqQueueBindingOptions
                {
                    ExchangeName = deadLetterExchange,
                    QueueName = deadLetterQueueName,
                    RoutingKey = deadLetterQueueName
                }
            ]
        };
    }

    private static RabbitMqTopologyOptions CreateUnroutableTopology(out string exchangeName)
    {
        exchangeName = RabbitMqTestResources.CreateUniqueName("unroutable");
        var queueName = $"{exchangeName}.queue";
        return new RabbitMqTopologyOptions
        {
            Exchange = new RabbitMqExchangeOptions { Name = exchangeName, Type = ExchangeType.Direct },
            Queue = new RabbitMqQueueOptions
            {
                Name = queueName,
                Arguments = new Dictionary<string, object?> { ["x-queue-type"] = "quorum" }
            },
            Bindings = [new RabbitMqQueueBindingOptions { ExchangeName = exchangeName, QueueName = queueName, RoutingKey = "bound" }]
        };
    }
}
