using Microsoft.Extensions.Logging;
using NSubstitute;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.ClientKit.Channel;
using RabbitMQ.ClientKit.Configuration;
using RabbitMQ.ClientKit.Consuming;
using RabbitMQ.ClientKit.Models;
using RabbitMQ.ClientKit.Serialization;
using RabbitMQ.ClientKit.Tests.Support;
using RabbitMQ.ClientKit.Topology;

namespace RabbitMQ.ClientKit.Tests;

public sealed class RabbitMqConsumerTests
{
    [Fact]
    public async Task SubscribeAsync_HandlerFirstOverload_CreatesSubscription()
    {
        var lease = Substitute.For<IRabbitMqChannelLease>();
        var channel = Substitute.For<IChannel>();
        var provider = Substitute.For<IRabbitMqConsumerChannelProvider>();
        var serializer = Substitute.For<IRabbitMqSerializer>();

        lease.Channel.Returns(channel);
        provider.RentAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(new ValueTask<IRabbitMqChannelLease>(lease));

        channel.BasicConsumeAsync(
                Arg.Any<string>(),
                Arg.Any<bool>(),
                Arg.Any<string>(),
                Arg.Any<bool>(),
                Arg.Any<bool>(),
                Arg.Any<IDictionary<string, object?>>(),
                Arg.Any<IAsyncBasicConsumer>(),
                Arg.Any<CancellationToken>())
            .Returns(Task.FromResult("consumer-tag"));

        var consumer = new RabbitMqConsumer(provider, serializer);

        await using var subscription = await consumer.SubscribeAsync<TestMessage>(
            (_, _) => Task.FromResult(RabbitMqConsumeResult.Ack),
            new RabbitMqConsumerOptions
            {
                QueueName = "orders.handler-first"
            });

        Assert.NotNull(subscription);
        await channel.Received(1).BasicConsumeAsync(
            Arg.Is("orders.handler-first"),
            Arg.Any<bool>(),
            Arg.Any<string>(),
            Arg.Any<bool>(),
            Arg.Any<bool>(),
            Arg.Any<IDictionary<string, object?>>(),
            Arg.Any<IAsyncBasicConsumer>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task SubscribeAsync_AutoAckDelivery_DoesNotExposeDeliveryHandle()
    {
        var lease = Substitute.For<IRabbitMqChannelLease>();
        var channel = Substitute.For<IChannel>();
        var provider = Substitute.For<IRabbitMqConsumerChannelProvider>();
        var serializer = Substitute.For<IRabbitMqSerializer>();
        var receivedSource = new TaskCompletionSource<RabbitMqReceivedMessage<TestMessage>>(TaskCreationOptions.RunContinuationsAsynchronously);
        IAsyncBasicConsumer? basicConsumer = null;

        lease.Channel.Returns(channel);
        provider.RentAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(new ValueTask<IRabbitMqChannelLease>(lease));
        serializer.Deserialize<TestMessage>(Arg.Any<ReadOnlyMemory<byte>>())
            .Returns(new TestMessage { Value = "auto-ack" });

        channel.BasicConsumeAsync(
                Arg.Any<string>(),
                Arg.Any<bool>(),
                Arg.Any<string>(),
                Arg.Any<bool>(),
                Arg.Any<bool>(),
                Arg.Any<IDictionary<string, object?>>(),
                Arg.Any<IAsyncBasicConsumer>(),
                Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                basicConsumer = callInfo.ArgAt<IAsyncBasicConsumer>(6);
                return Task.FromResult("consumer-tag");
            });

        var consumer = new RabbitMqConsumer(provider, serializer);

        await using var subscription = await consumer.SubscribeAsync<TestMessage>(
            (message, _) =>
            {
                receivedSource.TrySetResult(message);
                return Task.FromResult(RabbitMqConsumeResult.Ack);
            },
            new RabbitMqConsumerOptions
            {
                QueueName = "orders.auto-ack",
                AutoAck = true
            });

        var eventingConsumer = Assert.IsType<AsyncEventingBasicConsumer>(basicConsumer);
        await eventingConsumer.HandleBasicDeliverAsync(
            "consumer-tag",
            42,
            false,
            string.Empty,
            "orders.auto-ack",
            new BasicProperties(),
            new ReadOnlyMemory<byte>([1, 2, 3]),
            CancellationToken.None);

        var received = await receivedSource.Task.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Null(received.Delivery);
    }

    [Fact]
    public async Task Amqp091_RequeueAtCapWhoseRejectFails_FallbackRejectsWithoutRequeueAndClearsHistory()
    {
        var channel = Substitute.For<IChannel>();
        channel.IsOpen.Returns(true);
        channel.BasicNackAsync(42, false, false, Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromException(new OperationCanceledException()), ValueTask.CompletedTask);
        var (consumer, basicConsumer, _) = await SubscribeAsync
        (
            channel,
            new RabbitMqConsumerOptions { QueueName = "q", MaxRequeueAttempts = 0 },
            (_, _) => Task.FromResult(RabbitMqConsumeResult.Requeue)
        );

        await DeliverAsync(basicConsumer, "m1");

        await channel.DidNotReceive().BasicNackAsync(Arg.Any<ulong>(), Arg.Any<bool>(), true, Arg.Any<CancellationToken>());
        await channel.Received(2).BasicNackAsync(42, false, false, Arg.Any<CancellationToken>());
        Assert.True(consumer.RetryTracker.IsEmpty);
    }

    [Fact]
    public async Task Amqp091_FailedRequeueSettlementThenFallback_ChargesOnlyOnce()
    {
        var channel = Substitute.For<IChannel>();
        channel.IsOpen.Returns(true);
        channel.BasicNackAsync(42, false, true, Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromException(new OperationCanceledException()), ValueTask.CompletedTask);
        var (consumer, basicConsumer, _) = await SubscribeAsync
        (
            channel,
            new RabbitMqConsumerOptions { QueueName = "q", MaxRequeueAttempts = 1 },
            (_, _) => Task.FromResult(RabbitMqConsumeResult.Requeue)
        );

        await DeliverAsync(basicConsumer, "m1");

        // Both the failed settlement and the fallback asked for a requeue, but only one retry was charged.
        await channel.Received(2).BasicNackAsync(42, false, true, Arg.Any<CancellationToken>());
        await DeliverAsync(basicConsumer, "m1");
        await channel.Received(1).BasicNackAsync(42, false, false, Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Amqp091_HandlerFailureWithoutRequeue_ClearsRetryHistory()
    {
        var channel = Substitute.For<IChannel>();
        channel.IsOpen.Returns(true);
        var throwNow = false;
        var (consumer, basicConsumer, _) = await SubscribeAsync
        (
            channel,
            new RabbitMqConsumerOptions { QueueName = "q", MaxRequeueAttempts = 5, RequeueOnFailure = false },
            (_, _) => throwNow
                ? throw new InvalidOperationException("boom")
                : Task.FromResult(RabbitMqConsumeResult.Requeue)
        );

        await DeliverAsync(basicConsumer, "m1");
        Assert.Equal(1, consumer.RetryTracker.Count);

        throwNow = true;
        await DeliverAsync(basicConsumer, "m1");

        await channel.Received(1).BasicNackAsync(42, false, false, Arg.Any<CancellationToken>());
        Assert.True(consumer.RetryTracker.IsEmpty);
    }

    private static async Task<(RabbitMqConsumer Consumer, AsyncEventingBasicConsumer BasicConsumer, RabbitMqConsumerSubscription Subscription)> SubscribeAsync
    (
        IChannel channel,
        RabbitMqConsumerOptions options,
        Func<RabbitMqReceivedMessage<TestMessage>, CancellationToken, Task<RabbitMqConsumeResult>> handler
    )
    {
        var lease = Substitute.For<IRabbitMqChannelLease>();
        var provider = Substitute.For<IRabbitMqConsumerChannelProvider>();
        var serializer = Substitute.For<IRabbitMqSerializer>();
        IAsyncBasicConsumer? basicConsumer = null;

        lease.Channel.Returns(channel);
        provider.RentAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(new ValueTask<IRabbitMqChannelLease>(lease));
        serializer.Deserialize<TestMessage>(Arg.Any<ReadOnlyMemory<byte>>()).Returns(new TestMessage { Value = "v" });
        channel.BasicConsumeAsync(
                Arg.Any<string>(),
                Arg.Any<bool>(),
                Arg.Any<string>(),
                Arg.Any<bool>(),
                Arg.Any<bool>(),
                Arg.Any<IDictionary<string, object?>>(),
                Arg.Any<IAsyncBasicConsumer>(),
                Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                basicConsumer = callInfo.ArgAt<IAsyncBasicConsumer>(6);
                return Task.FromResult("consumer-tag");
            });

        var consumer = new RabbitMqConsumer(provider, serializer, null, new TestLogger());
        var subscription = await consumer.SubscribeAsync(handler, options);
        return (consumer, Assert.IsType<AsyncEventingBasicConsumer>(basicConsumer), subscription);
    }

    private static async Task DeliverAsync(AsyncEventingBasicConsumer basicConsumer, string messageId)
    {
        try
        {
            await basicConsumer.HandleBasicDeliverAsync(
                "consumer-tag",
                42,
                false,
                string.Empty,
                "q",
                new BasicProperties { MessageId = messageId },
                new ReadOnlyMemory<byte>([1, 2, 3]),
                CancellationToken.None);
        }
        catch (Exception)
        {
            // The consumer rethrows handler failures after settling; the settlement is what the tests assert.
        }
    }

    private sealed class TestLogger : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
        }
    }
}
