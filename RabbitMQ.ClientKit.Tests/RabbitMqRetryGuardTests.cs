using Microsoft.Extensions.Logging;
using NSubstitute;
using RabbitMQ.AMQP.Client;
using RabbitMQ.Client;
using RabbitMQ.ClientKit.Configuration;
using RabbitMQ.ClientKit.Consuming;
using RabbitMQ.ClientKit.Serialization;

namespace RabbitMQ.ClientKit.Tests;

public sealed class RabbitMqRetryGuardTests
{
    [Fact]
    public void Tracker_RecordRetry_CountsPerKeyAndForgetResets()
    {
        var tracker = new RabbitMqRetryTracker();

        Assert.Equal(1, tracker.RecordRetry("a"));
        Assert.Equal(2, tracker.RecordRetry("a"));
        Assert.Equal(1, tracker.RecordRetry("b"));

        tracker.Forget("a");

        Assert.Equal(1, tracker.RecordRetry("a"));
        Assert.Equal(2, tracker.Count);
    }

    [Fact]
    public void Tracker_WhenOverCapacity_EvictsOldestEntries()
    {
        var time = new ManualTimeProvider();
        var tracker = new RabbitMqRetryTracker(time);

        for (var i = 0; i <= RabbitMqRetryTracker.MaxTrackedMessages; i++)
        {
            tracker.RecordRetry($"key-{i}");
            time.Advance(TimeSpan.FromMilliseconds(1));
        }

        Assert.True(tracker.Count <= RabbitMqRetryTracker.MaxTrackedMessages);
        Assert.Equal(1, tracker.RecordRetry("key-0"));
    }

    [Fact]
    public void Tracker_WhenOverCapacity_DropsExpiredEntries()
    {
        var time = new ManualTimeProvider();
        var tracker = new RabbitMqRetryTracker(time);
        tracker.RecordRetry("old");
        time.Advance(RabbitMqRetryTracker.EntryLifetime + TimeSpan.FromMinutes(1));

        for (var i = 0; i < RabbitMqRetryTracker.MaxTrackedMessages; i++)
        {
            tracker.RecordRetry($"key-{i}");
        }

        Assert.Equal(1, tracker.RecordRetry("old"));
    }

    [Fact]
    public void Guard_AllowsRetriesUpToCapThenRefusesAndResets()
    {
        var guard = CreateGuard(maxRetries: 2, messageId: "m1");

        Assert.True(guard.TryBeginRetry());
        Assert.True(guard.TryBeginRetry());
        Assert.False(guard.TryBeginRetry());
        Assert.True(guard.TryBeginRetry());
    }

    [Fact]
    public void Guard_WithZeroCap_NeverAllowsRetry()
    {
        var guard = CreateGuard(maxRetries: 0, messageId: "m1");

        Assert.False(guard.TryBeginRetry());
    }

    [Fact]
    public void Guard_WithoutCap_AlwaysAllowsRetry()
    {
        var guard = CreateGuard(maxRetries: null, messageId: "m1");

        for (var i = 0; i < 50; i++)
        {
            Assert.True(guard.TryBeginRetry());
        }
    }

    [Fact]
    public void Guard_Complete_ClearsCount()
    {
        var tracker = new RabbitMqRetryTracker();
        var guard = CreateGuard(maxRetries: 1, messageId: "m1", tracker: tracker);

        Assert.True(guard.TryBeginRetry());
        guard.Complete();

        Assert.True(tracker.IsEmpty);
        Assert.True(guard.TryBeginRetry());
    }

    [Fact]
    public void Guard_WithoutMessageId_KeysByBodyAndQueue()
    {
        var tracker = new RabbitMqRetryTracker();
        var first = CreateGuard(maxRetries: 1, messageId: null, body: [1, 2, 3], tracker: tracker);
        var sameBody = CreateGuard(maxRetries: 1, messageId: null, body: [1, 2, 3], tracker: tracker);
        var otherBody = CreateGuard(maxRetries: 1, messageId: null, body: [9], tracker: tracker);

        Assert.True(first.TryBeginRetry());
        Assert.False(sameBody.TryBeginRetry());
        Assert.True(otherBody.TryBeginRetry());
    }

    [Fact]
    public void Guard_LogsWarningAtThresholdAndWhenCountDoubles_AndWhenCapExhausted()
    {
        var logger = new ListLogger();
        var guard = CreateGuard(maxRetries: 5, messageId: "m1", warningThreshold: 2, logger: logger);

        for (var i = 0; i < 5; i++)
        {
            guard.TryBeginRetry();
        }

        Assert.Equal(2, logger.Entries.Count(e => e.Level == LogLevel.Warning && e.Message.Contains("retried")));

        Assert.False(guard.TryBeginRetry());
        Assert.Contains(logger.Entries, e => e.Message.Contains("exhausted"));
    }

    [Theory]
    [InlineData(10, 10, true)]
    [InlineData(20, 10, true)]
    [InlineData(30, 10, false)]
    [InlineData(40, 10, true)]
    [InlineData(5, 10, false)]
    [InlineData(10, 0, false)]
    public void IsWarningCount_FollowsThresholdAndDoubling(int retries, int threshold, bool expected)
        => Assert.Equal(expected, RabbitMqRetryGuard.IsWarningCount(retries, threshold));

    [Fact]
    public async Task Amqp091Handle_NackRequeue_DowngradesToDeadLetterWhenCapReached()
    {
        var channel = Substitute.For<IChannel>();
        var guard = CreateGuard(maxRetries: 0, messageId: "m1");
        var handle = new RabbitMqDeliveryHandle(channel, 7, Substitute.For<IRabbitMqSerializer>(), guard);

        await handle.NackAsync(requeue: true);

        Assert.True(handle.IsSettled);
        await channel.Received(1).BasicNackAsync(7, false, false, Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Amqp091Handle_NackRequeue_StillRequeuesWithinCap()
    {
        var channel = Substitute.For<IChannel>();
        var guard = CreateGuard(maxRetries: 1, messageId: "m1");
        var handle = new RabbitMqDeliveryHandle(channel, 7, Substitute.For<IRabbitMqSerializer>(), guard);

        await handle.NackAsync(requeue: true);

        await channel.Received(1).BasicNackAsync(7, false, true, Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Amqp10Handle_DelayRetryWithoutDeliveryFailure_IsBoundedByCap()
    {
        var context = Substitute.For<IContext>();
        var guard = CreateGuard(maxRetries: 1, messageId: "m1");
        var first = new RabbitMqAmqp10DeliveryHandle(context, null, guard);
        var second = new RabbitMqAmqp10DeliveryHandle(context, null, guard);

        await first.DelayRetryAsync(TimeSpan.FromSeconds(1), deliveryFailed: false);
        await second.DelayRetryAsync(TimeSpan.FromSeconds(1), deliveryFailed: false);

        context.Received(1).DelayedRetry(TimeSpan.FromSeconds(1), false);
        context.Received(1).Discard();
    }

    [Fact]
    public async Task Amqp10Handle_NackRequeueAndRequeueAsync_AreBoundedByCap()
    {
        var context = Substitute.For<IContext>();
        var guard = CreateGuard(maxRetries: 1, messageId: "m1");
        var handle = new RabbitMqAmqp10DeliveryHandle(context, null, guard);

        await handle.NackAsync(requeue: true);
        await new RabbitMqAmqp10DeliveryHandle(context, null, guard)
            .RequeueAsync(new Dictionary<string, object>(), deliveryFailed: true);

        context.Received(1).Requeue();
        context.Received(1).Discard();
    }

    [Fact]
    public async Task Amqp10Handle_Ack_ClearsRetryCount()
    {
        var tracker = new RabbitMqRetryTracker();
        var guard = CreateGuard(maxRetries: 3, messageId: "m1", tracker: tracker);
        var handle = new RabbitMqAmqp10DeliveryHandle(Substitute.For<IContext>(), null, guard);
        guard.TryBeginRetry();

        await handle.AckAsync();

        Assert.True(tracker.IsEmpty);
    }

    [Fact]
    public void ConsumerOptions_Validate_RejectsNegativeRetrySettings()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new RabbitMqConsumerOptions { QueueName = "q", MaxRequeueAttempts = -1 }.Validate());
        Assert.Throws<ArgumentOutOfRangeException>(() => new RabbitMqConsumerOptions { QueueName = "q", RequeueWarningThreshold = -1 }.Validate());
        new RabbitMqConsumerOptions { QueueName = "q", MaxRequeueAttempts = 0 }.Validate();
    }

    [Fact]
    public void ConsumerOptions_TracksRetries_OnlyWhenCappedOrLoggingAndNotAutoAck()
    {
        Assert.False(new RabbitMqConsumerOptions { QueueName = "q" }.TracksRetries(hasLogger: false));
        Assert.True(new RabbitMqConsumerOptions { QueueName = "q" }.TracksRetries(hasLogger: true));
        Assert.False(new RabbitMqConsumerOptions { QueueName = "q", RequeueWarningThreshold = 0 }.TracksRetries(hasLogger: true));
        Assert.True(new RabbitMqConsumerOptions { QueueName = "q", MaxRequeueAttempts = 3 }.TracksRetries(hasLogger: false));
        Assert.False(new RabbitMqConsumerOptions { QueueName = "q", MaxRequeueAttempts = 3, AutoAck = true }.TracksRetries(hasLogger: true));
    }

    [Fact]
    public void PublishOptions_ThrowOnUnroutable_RequiresConfirmsAndImpliesMandatory()
    {
        var withoutConfirms = new RabbitMqPublishOptions { QueueName = "q", ThrowOnUnroutable = true };
        Assert.Throws<InvalidOperationException>(() => withoutConfirms.Validate());

        var withConfirms = new RabbitMqPublishOptions { QueueName = "q", ThrowOnUnroutable = true, PublisherConfirms = true };
        withConfirms.Validate();
        Assert.True(withConfirms.EffectiveMandatory);
        Assert.False(new RabbitMqPublishOptions { QueueName = "q" }.EffectiveMandatory);
        Assert.True(new RabbitMqPublishOptions { QueueName = "q", Mandatory = true }.EffectiveMandatory);
    }

    private static RabbitMqRetryGuard CreateGuard
    (
        int? maxRetries,
        string? messageId,
        byte[]? body = null,
        int warningThreshold = 0,
        ILogger? logger = null,
        RabbitMqRetryTracker? tracker = null
    )
        => new(tracker ?? new RabbitMqRetryTracker(), "queue", messageId, body ?? [], maxRetries, warningThreshold, logger);

    private sealed class ManualTimeProvider : TimeProvider
    {
        private DateTimeOffset _now = new(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);

        public override DateTimeOffset GetUtcNow() => _now;

        public void Advance(TimeSpan by) => _now += by;
    }

    private sealed class ListLogger : ILogger
    {
        public List<(LogLevel Level, string Message)> Entries { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => Entries.Add((logLevel, formatter(state, exception)));
    }
}
