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
    public void Guard_AllowsRetriesUpToCapThenRefusesUntilCompleted()
    {
        var tracker = new RabbitMqRetryTracker();

        Assert.True(CreateGuard(maxRetries: 2, messageId: "m1", tracker: tracker).TryBeginRetry());
        Assert.True(CreateGuard(maxRetries: 2, messageId: "m1", tracker: tracker).TryBeginRetry());

        var exhausted = CreateGuard(maxRetries: 2, messageId: "m1", tracker: tracker);
        Assert.False(exhausted.TryBeginRetry());

        // The exhausted history is kept until a terminal settlement succeeds, so a redelivery is refused too.
        Assert.False(CreateGuard(maxRetries: 2, messageId: "m1", tracker: tracker).TryBeginRetry());

        exhausted.Complete();
        Assert.True(CreateGuard(maxRetries: 2, messageId: "m1", tracker: tracker).TryBeginRetry());
    }

    [Fact]
    public void Guard_ChargesADeliveryOnlyOnce()
    {
        var tracker = new RabbitMqRetryTracker();
        var guard = CreateGuard(maxRetries: 1, messageId: "m1", tracker: tracker);

        Assert.True(guard.TryBeginRetry());
        Assert.True(guard.TryBeginRetry());
        Assert.True(guard.TryBeginRetry());

        Assert.False(CreateGuard(maxRetries: 1, messageId: "m1", tracker: tracker).TryBeginRetry());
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
        var tracker = new RabbitMqRetryTracker();

        for (var i = 0; i < 50; i++)
        {
            Assert.True(CreateGuard(maxRetries: null, messageId: "m1", tracker: tracker).TryBeginRetry());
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
        Assert.True(CreateGuard(maxRetries: 1, messageId: "m1", tracker: tracker).TryBeginRetry());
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
    public void Guard_DistinctBinaryIds_DoNotShareCounts()
    {
        var tracker = new RabbitMqRetryTracker();

        Assert.True(CreateGuard(maxRetries: 1, messageId: new byte[] { 1, 2, 3 }, tracker: tracker).TryBeginRetry());
        Assert.True(CreateGuard(maxRetries: 1, messageId: new byte[] { 4, 5, 6 }, tracker: tracker).TryBeginRetry());
        Assert.False(CreateGuard(maxRetries: 1, messageId: new byte[] { 1, 2, 3 }, tracker: tracker).TryBeginRetry());
    }

    [Fact]
    public void Guard_StringOneAndUlongOne_DoNotCollide()
    {
        var tracker = new RabbitMqRetryTracker();

        Assert.True(CreateGuard(maxRetries: 1, messageId: "1", tracker: tracker).TryBeginRetry());
        Assert.True(CreateGuard(maxRetries: 1, messageId: 1UL, tracker: tracker).TryBeginRetry());
        Assert.True(CreateGuard(maxRetries: 1, messageId: new byte[] { 0, 0, 0, 0, 0, 0, 0, 1 }, tracker: tracker).TryBeginRetry());
        Assert.True(CreateGuard(maxRetries: 1, messageId: Guid.Empty, tracker: tracker).TryBeginRetry());
        Assert.Equal(4, tracker.Count);
    }

    [Fact]
    public void Guard_IdenticalIds_ShareOneCounter()
    {
        var tracker = new RabbitMqRetryTracker();

        Assert.True(CreateGuard(maxRetries: 1, messageId: Guid.Parse("7b0b0c7e-6d3a-4a37-8a4e-0b3f6a1f4c11"), tracker: tracker).TryBeginRetry());
        Assert.False(CreateGuard(maxRetries: 1, messageId: Guid.Parse("7b0b0c7e-6d3a-4a37-8a4e-0b3f6a1f4c11"), tracker: tracker).TryBeginRetry());
        Assert.True(CreateGuard(maxRetries: 1, messageId: new byte[] { 7 }, tracker: tracker).TryBeginRetry());
        Assert.False(CreateGuard(maxRetries: 1, messageId: new byte[] { 7 }, tracker: tracker).TryBeginRetry());
    }

    [Fact]
    public void Guard_QueueAndIdBoundaryIsUnambiguous()
    {
        Assert.NotEqual
        (
            RabbitMqRetryGuard.ComputeKey("ab", "c", []),
            RabbitMqRetryGuard.ComputeKey("a", "bc", [])
        );
    }

    [Fact]
    public void Guard_HugeIds_StoreOnlyFixedSizeKeys()
    {
        var tracker = new RabbitMqRetryTracker();
        var hugeText = new string('x', 5_000_000);
        var hugeBinary = new byte[5_000_000];

        var textKey = RabbitMqRetryGuard.ComputeKey("queue", hugeText, []);
        var binaryKey = RabbitMqRetryGuard.ComputeKey("queue", hugeBinary, []);

        Assert.Equal(44, textKey.Length);
        Assert.Equal(44, binaryKey.Length);
        Assert.NotEqual(textKey, binaryKey);

        Assert.True(CreateGuard(maxRetries: 1, messageId: hugeText, tracker: tracker).TryBeginRetry());
        Assert.True(CreateGuard(maxRetries: 1, messageId: hugeBinary, tracker: tracker).TryBeginRetry());
        Assert.Equal(2, tracker.Count);
    }

    [Fact]
    public void Guard_LogsWarningAtThresholdAndWhenCountDoubles_AndWhenCapExhausted()
    {
        var logger = new ListLogger();
        var tracker = new RabbitMqRetryTracker();

        for (var i = 0; i < 5; i++)
        {
            CreateGuard(maxRetries: 5, messageId: "m1", warningThreshold: 2, logger: logger, tracker: tracker).TryBeginRetry();
        }

        Assert.Equal(2, logger.Entries.Count(e => e.Level == LogLevel.Warning && e.Message.Contains("retried")));

        Assert.False(CreateGuard(maxRetries: 5, messageId: "m1", warningThreshold: 2, logger: logger, tracker: tracker).TryBeginRetry());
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
        var tracker = new RabbitMqRetryTracker();
        var first = new RabbitMqAmqp10DeliveryHandle(context, null, CreateGuard(maxRetries: 1, messageId: "m1", tracker: tracker));
        var second = new RabbitMqAmqp10DeliveryHandle(context, null, CreateGuard(maxRetries: 1, messageId: "m1", tracker: tracker));

        await first.DelayRetryAsync(TimeSpan.FromSeconds(1), deliveryFailed: false);
        await second.DelayRetryAsync(TimeSpan.FromSeconds(1), deliveryFailed: false);

        context.Received(1).DelayedRetry(TimeSpan.FromSeconds(1), false);
        context.Received(1).Discard();
    }

    [Fact]
    public async Task Amqp10Handle_NackRequeueAndRequeueAsync_AreBoundedByCap()
    {
        var context = Substitute.For<IContext>();
        var tracker = new RabbitMqRetryTracker();
        var handle = new RabbitMqAmqp10DeliveryHandle(context, null, CreateGuard(maxRetries: 1, messageId: "m1", tracker: tracker));

        await handle.NackAsync(requeue: true);
        await new RabbitMqAmqp10DeliveryHandle(context, null, CreateGuard(maxRetries: 1, messageId: "m1", tracker: tracker))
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
    public async Task Amqp10Handle_TerminalNackWithoutRequeue_ClearsHistory()
    {
        var context = Substitute.For<IContext>();
        var tracker = new RabbitMqRetryTracker();

        await new RabbitMqAmqp10DeliveryHandle(context, null, CreateGuard(maxRetries: 3, messageId: "m1", tracker: tracker))
            .NackAsync(requeue: true);
        Assert.Equal(1, tracker.Count);

        await new RabbitMqAmqp10DeliveryHandle(context, null, CreateGuard(maxRetries: 3, messageId: "m1", tracker: tracker))
            .NackAsync(requeue: false);

        Assert.True(tracker.IsEmpty);
        Assert.True(CreateGuard(maxRetries: 1, messageId: "m1", tracker: tracker).TryBeginRetry());
        Assert.Equal(1, tracker.Count);
    }

    [Fact]
    public async Task Amqp10Handle_Reject_ClearsHistory()
    {
        var tracker = new RabbitMqRetryTracker();
        CreateGuard(maxRetries: 3, messageId: "m1", tracker: tracker).TryBeginRetry();
        var handle = new RabbitMqAmqp10DeliveryHandle(Substitute.For<IContext>(), null, CreateGuard(maxRetries: 3, messageId: "m1", tracker: tracker));

        await handle.RejectAsync();

        Assert.True(tracker.IsEmpty);
    }

    [Fact]
    public async Task Amqp10Handle_ExhaustedDiscardClearsHistory_AndNextMessageStartsAtZero()
    {
        var context = Substitute.For<IContext>();
        var tracker = new RabbitMqRetryTracker();
        await new RabbitMqAmqp10DeliveryHandle(context, null, CreateGuard(maxRetries: 1, messageId: "m1", tracker: tracker)).NackAsync(true);
        await new RabbitMqAmqp10DeliveryHandle(context, null, CreateGuard(maxRetries: 1, messageId: "m1", tracker: tracker)).NackAsync(true);

        Assert.True(tracker.IsEmpty);

        await new RabbitMqAmqp10DeliveryHandle(context, null, CreateGuard(maxRetries: 1, messageId: "m1", tracker: tracker)).NackAsync(true);
        context.Received(2).Requeue();
        context.Received(1).Discard();
    }

    [Fact]
    public async Task Amqp10Handle_DiscardFailsAtCap_KeepsExhaustedStateAndFallbackDoesNotRequeue()
    {
        var context = Substitute.For<IContext>();
        var tracker = new RabbitMqRetryTracker();
        var guard = CreateGuard(maxRetries: 0, messageId: "m1", tracker: tracker);
        var handle = new RabbitMqAmqp10DeliveryHandle(context, null, guard);
        var discardFails = true;
        context.When(c => c.Discard()).Do(_ =>
        {
            if (discardFails)
            {
                throw new InvalidOperationException("link detached");
            }
        });

        await Assert.ThrowsAsync<InvalidOperationException>(() => handle.NackAsync(requeue: true));

        Assert.False(handle.IsSettled);
        Assert.Equal(1, tracker.Count);

        // The consumer's failure path settles through the same handle: still refused, now succeeds.
        context.ClearReceivedCalls();
        discardFails = false;
        await handle.NackAsync(requeue: true);

        context.DidNotReceive().Requeue();
        context.Received(1).Discard();
        Assert.True(handle.IsSettled);
        Assert.True(tracker.IsEmpty);
    }

    [Fact]
    public async Task Amqp091Handle_RejectedNackFailsAtCap_KeepsExhaustedStateAndFallbackDoesNotRequeue()
    {
        var channel = Substitute.For<IChannel>();
        var tracker = new RabbitMqRetryTracker();
        var guard = CreateGuard(maxRetries: 0, messageId: "m1", tracker: tracker);
        var handle = new RabbitMqDeliveryHandle(channel, 7, Substitute.For<IRabbitMqSerializer>(), guard);
        channel.BasicNackAsync(7, false, false, Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromException(new OperationCanceledException()));

        await Assert.ThrowsAsync<OperationCanceledException>(async () => await handle.NackAsync(requeue: true));

        Assert.False(handle.IsSettled);
        Assert.Equal(1, tracker.Count);

        // Failure fallback: same guard decision, so it is rejected without requeue and history is then cleared.
        Assert.False(guard.TryBeginRetry());
        channel.BasicNackAsync(7, false, false, Arg.Any<CancellationToken>()).Returns(ValueTask.CompletedTask);
        await handle.NackAsync(requeue: true);

        await channel.DidNotReceive().BasicNackAsync(7, false, true, Arg.Any<CancellationToken>());
        Assert.True(handle.IsSettled);
        Assert.True(tracker.IsEmpty);
    }

    [Fact]
    public async Task Amqp091Handle_FailedRequeueSettlementThenFallback_ChargesDeliveryOnce()
    {
        var channel = Substitute.For<IChannel>();
        var tracker = new RabbitMqRetryTracker();
        var guard = CreateGuard(maxRetries: 1, messageId: "m1", tracker: tracker);
        var handle = new RabbitMqDeliveryHandle(channel, 7, Substitute.For<IRabbitMqSerializer>(), guard);
        channel.BasicNackAsync(7, false, true, Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromException(new OperationCanceledException()));

        await Assert.ThrowsAsync<OperationCanceledException>(async () => await handle.NackAsync(requeue: true));
        Assert.True(guard.TryBeginRetry());

        Assert.False(CreateGuard(maxRetries: 1, messageId: "m1", tracker: tracker).TryBeginRetry());
    }

    [Fact]
    public async Task Amqp091Handle_RetryThenTerminalNackWithoutRequeue_NextMessageStartsAtZero()
    {
        var channel = Substitute.For<IChannel>();
        var tracker = new RabbitMqRetryTracker();
        var serializer = Substitute.For<IRabbitMqSerializer>();

        await new RabbitMqDeliveryHandle(channel, 1, serializer, CreateGuard(maxRetries: 1, messageId: "m1", tracker: tracker)).NackAsync(requeue: true);
        Assert.Equal(1, tracker.Count);

        await new RabbitMqDeliveryHandle(channel, 2, serializer, CreateGuard(maxRetries: 1, messageId: "m1", tracker: tracker)).NackAsync(requeue: false);
        Assert.True(tracker.IsEmpty);

        Assert.True(CreateGuard(maxRetries: 1, messageId: "m1", tracker: tracker).TryBeginRetry());
    }

    [Fact]
    public void Tracker_ExpiredEntry_RestartsAtZeroWithoutEviction()
    {
        var time = new ManualTimeProvider();
        var tracker = new RabbitMqRetryTracker(time);

        Assert.Equal(1, tracker.RecordRetry("a"));
        Assert.Equal(2, tracker.RecordRetry("a"));
        time.Advance(RabbitMqRetryTracker.EntryLifetime + TimeSpan.FromSeconds(1));

        Assert.Equal(1, tracker.RecordRetry("a"));
        Assert.Equal(2, tracker.RecordRetry("a"));
    }

    [Fact]
    public void Tracker_OverCapacity_StaysBoundedEvictsExpiredFirstThenOldestAndWarns()
    {
        var time = new ManualTimeProvider();
        var logger = new ListLogger();
        var tracker = new RabbitMqRetryTracker(time, maxTrackedMessages: 100);

        tracker.RecordRetry("expired-1");
        tracker.RecordRetry("expired-2");
        time.Advance(RabbitMqRetryTracker.EntryLifetime + TimeSpan.FromMinutes(1));

        for (var i = 0; i < 98; i++)
        {
            tracker.RecordRetry($"live-{i}", logger);
            time.Advance(TimeSpan.FromSeconds(1));
        }

        // 100 entries now (2 expired + 98 live); exceeding the cap evicts the expired ones without a warning.
        tracker.RecordRetry("live-98", logger);
        Assert.True(tracker.Count <= 100);
        Assert.DoesNotContain(logger.Entries, e => e.Level == LogLevel.Warning);
        Assert.Equal(1, tracker.RecordRetry("expired-1", logger));

        // Only live entries are left now, so further growth evicts live histories oldest first and warns.
        for (var i = 0; i < 300; i++)
        {
            tracker.RecordRetry($"more-{i}", logger);
            time.Advance(TimeSpan.FromSeconds(1));
            Assert.True(tracker.Count <= 101);
        }

        Assert.Contains(logger.Entries, e => e.Level == LogLevel.Warning && e.Message.Contains("over capacity"));
        Assert.Equal(1, tracker.RecordRetry("live-0", logger));
    }

    [Fact]
    public void Tracker_OverCapacity_StaysBounded()
    {
        var tracker = new RabbitMqRetryTracker(maxTrackedMessages: 10);

        for (var i = 0; i < 50; i++)
        {
            tracker.RecordRetry($"k-{i}");
            Assert.True(tracker.Count <= 11);
        }
    }

    [Fact]
    public async Task Tracker_ConcurrentRecordsWithoutEviction_CountExactly()
    {
        var tracker = new RabbitMqRetryTracker();

        await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => Task.Run(() =>
        {
            for (var i = 0; i < 1_000; i++)
            {
                tracker.RecordRetry("k");
            }
        })));

        Assert.Equal(8_001, tracker.RecordRetry("k"));
    }

    [Fact]
    public void Tracker_EntryRefreshedAfterEvictionSelection_SurvivesConditionalRemoval()
    {
        var time = new ManualTimeProvider();
        var tracker = new RabbitMqRetryTracker(time, maxTrackedMessages: 10);

        for (var i = 0; i < 10; i++)
        {
            tracker.RecordRetry($"k-{i}");
            time.Advance(TimeSpan.FromSeconds(1));
        }

        // k-0 is the oldest, so it is selected for eviction; refresh it inside the selection/removal window.
        tracker.AfterEvictionSelection = () =>
        {
            tracker.AfterEvictionSelection = null;
            Assert.Equal(2, tracker.RecordRetry("k-0"));
        };

        tracker.RecordRetry("k-10");

        // The refreshed entry kept its history (2 recorded, so the next is 3) rather than restarting at 1.
        Assert.Equal(3, tracker.RecordRetry("k-0"));
    }

    [Fact]
    public void Guard_CompleteTwice_SecondCompleteDoesNotDeleteNewerHistory()
    {
        var tracker = new RabbitMqRetryTracker();
        var first = CreateGuard(maxRetries: 5, messageId: "m", tracker: tracker);
        Assert.True(first.TryBeginRetry());
        first.Complete();

        var second = CreateGuard(maxRetries: 5, messageId: "m", tracker: tracker);
        Assert.True(second.TryBeginRetry());
        Assert.Equal(1, tracker.Count);

        first.Complete();

        Assert.Equal(1, tracker.Count);
        Assert.Equal(2, tracker.RecordRetry(RabbitMqRetryGuard.ComputeKey("queue", "m", [])));
    }

    [Fact]
    public async Task Guard_SimultaneousTryBeginRetry_ChargesOnceAndReturnsSameDecision()
    {
        var tracker = new RabbitMqRetryTracker();
        var guard = CreateGuard(maxRetries: 0, messageId: "m", tracker: tracker);
        using var start = new ManualResetEventSlim();

        var tasks = Enumerable.Range(0, 16).Select(_ => Task.Run(() =>
        {
            start.Wait();
            return guard.TryBeginRetry();
        })).ToArray();
        start.Set();
        var decisions = await Task.WhenAll(tasks);

        Assert.All(decisions, Assert.False);
        // Charged once: the next independent record is the second.
        Assert.Equal(2, tracker.RecordRetry(RabbitMqRetryGuard.ComputeKey("queue", "m", [])));
    }

    [Fact]
    public async Task Tracker_ConcurrentRecordsAndEvictions_StayBoundedAndCountExactly()
    {
        var tracker = new RabbitMqRetryTracker(maxTrackedMessages: 200);
        const int hotRetries = 2_000;

        var hot = Task.Run(() => Parallel.For(0, hotRetries, _ => tracker.RecordRetry("hot")));
        var churn = Enumerable.Range(0, 8).Select(worker => Task.Run(() =>
        {
            for (var i = 0; i < 2_000; i++)
            {
                tracker.RecordRetry($"w{worker}-{i}");
            }
        })).ToArray();

        await Task.WhenAll(churn.Append(hot));

        Assert.True(tracker.Count <= 200 + 16);
        var next = tracker.RecordRetry("hot");
        // The hot key is only protected from the just-recorded eviction, so it may legitimately be evicted and
        // restarted under churn; it must never exceed the number of recordings.
        Assert.InRange(next, 1, hotRetries + 1);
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
        object? messageId,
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
