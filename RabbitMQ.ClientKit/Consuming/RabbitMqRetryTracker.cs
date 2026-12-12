using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;

namespace RabbitMQ.ClientKit.Consuming;

/// <summary>
/// Counts how often this process has asked the broker to retry a message (requeue or delayed retry).
/// AMQP 0-9-1 on a quorum queue does not report a delivery count for a plain requeue, so the only way to bound
/// a poison message is to count in the consumer. Counts are in memory, per consumer instance, and best effort:
/// they reset on restart and are not shared between competing consumers.
/// </summary>
/// <remarks>
/// <para>
/// Keys are fixed-size digests (see <see cref="RabbitMqRetryGuard"/>), so the memory used is bounded by
/// <see cref="MaxTrackedMessages"/> regardless of the size of the message ids or bodies seen.
/// </para>
/// <para>
/// Overflow policy: the cap is a hard memory bound, not a guarantee. When more than the maximum number of distinct
/// messages are in flight, expired entries are evicted first and then the least recently seen ones, even if their
/// history is still active. An evicted message starts counting from zero again, so under capacity pressure a
/// poison message may be retried more than <c>MaxRequeueAttempts</c> times. A warning is logged whenever
/// non-expired entries are evicted while a retry cap is configured.
/// </para>
/// <para>
/// Entries not seen for <see cref="EntryLifetime"/> are treated as absent: they are restarted from zero on the next
/// access and are removed when eviction runs.
/// </para>
/// </remarks>
internal sealed class RabbitMqRetryTracker
{
    internal const int MaxTrackedMessages = 10_000;
    internal static readonly TimeSpan EntryLifetime = TimeSpan.FromHours(1);

    private readonly ConcurrentDictionary<string, Entry> _entries = new(StringComparer.Ordinal);
    private readonly TimeProvider _timeProvider;
    private readonly int _maxTrackedMessages;
    private readonly object _evictionLock = new();

    internal RabbitMqRetryTracker(TimeProvider? timeProvider = null, int maxTrackedMessages = MaxTrackedMessages)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxTrackedMessages, 1);
        _timeProvider = timeProvider ?? TimeProvider.System;
        _maxTrackedMessages = maxTrackedMessages;
    }

    /// <summary>
    /// Test seam: invoked after eviction candidates were selected and before they are removed, so a test can
    /// deterministically update an entry in that window. Not used in production.
    /// </summary>
    internal Action? AfterEvictionSelection { get; set; }

    internal bool IsEmpty => _entries.IsEmpty;

    internal int Count => _entries.Count;

    /// <summary>
    /// Records a retry for the key and returns how many retries have now been recorded.
    /// </summary>
    /// <param name="key">The digest key of the message.</param>
    /// <param name="capLogger">
    /// When supplied (a retry cap is active), a warning is logged if capacity pressure evicts live histories.
    /// </param>
    internal int RecordRetry(string key, ILogger? capLogger = null)
    {
        var now = _timeProvider.GetUtcNow();
        var entry = _entries.AddOrUpdate
        (
            key,
            static (_, seenAt) => new Entry(1, seenAt),
            static (_, existing, seenAt) => existing.IsExpired(seenAt)
                ? new Entry(1, seenAt)
                : new Entry(existing.Count + 1, seenAt),
            now
        );

        if (_entries.Count > _maxTrackedMessages)
        {
            Evict(now, key, capLogger);
        }

        return entry.Count;
    }

    internal void Forget(string key) => _entries.TryRemove(key, out _);

    private void Evict(DateTimeOffset now, string protectedKey, ILogger? capLogger)
    {
        var evictedLive = 0;

        lock (_evictionLock)
        {
            if (_entries.Count <= _maxTrackedMessages)
            {
                return;
            }

            foreach (var pair in _entries)
            {
                if (pair.Value.IsExpired(now))
                {
                    _entries.TryRemove(pair);
                }
            }

            if (_entries.Count <= _maxTrackedMessages)
            {
                // Dropping expired histories was enough; no live history is lost.
                return;
            }

            var target = _maxTrackedMessages - _maxTrackedMessages / 10;
            var excess = _entries.Count - target;
            if (excess <= 0)
            {
                return;
            }

            var oldest = _entries
                .Where(pair => !string.Equals(pair.Key, protectedKey, StringComparison.Ordinal))
                .OrderBy(static pair => pair.Value.LastSeen)
                .Take(excess)
                .ToArray();

            AfterEvictionSelection?.Invoke();

            foreach (var pair in oldest)
            {
                // Conditional removal: an entry that was updated since the snapshot is kept.
                if (_entries.TryRemove(pair))
                {
                    evictedLive++;
                }
            }
        }

        if (evictedLive > 0)
        {
            capLogger?.LogWarning
            (
                "Retry tracker is over capacity; evicted {EvictedCount} active retry histories. Their messages restart at zero retries, so MaxRequeueAttempts is best effort under this load",
                evictedLive
            );
        }
    }

    private readonly record struct Entry(int Count, DateTimeOffset LastSeen)
    {
        internal bool IsExpired(DateTimeOffset now) => now - LastSeen > EntryLifetime;
    }
}
