using System.Collections.Concurrent;

namespace RabbitMQ.ClientKit.Consuming;

/// <summary>
/// Counts how often this process has asked the broker to retry a message (requeue or delayed retry).
/// AMQP 0-9-1 on a quorum queue does not report a delivery count for a plain requeue, so the only way to bound
/// a poison message is to count in the consumer. Counts are in memory, per consumer instance, and best effort:
/// they reset on restart and are not shared between competing consumers.
/// </summary>
internal sealed class RabbitMqRetryTracker(TimeProvider? timeProvider = null)
{
    internal const int MaxTrackedMessages = 10_000;
    internal static readonly TimeSpan EntryLifetime = TimeSpan.FromHours(1);

    private readonly ConcurrentDictionary<string, Entry> _entries = new(StringComparer.Ordinal);
    private readonly TimeProvider _timeProvider = timeProvider ?? TimeProvider.System;

    internal bool IsEmpty => _entries.IsEmpty;

    internal int Count => _entries.Count;

    /// <summary>
    /// Records a retry for the key and returns how many retries have now been recorded.
    /// </summary>
    internal int RecordRetry(string key)
    {
        var now = _timeProvider.GetUtcNow();
        var entry = _entries.AddOrUpdate
        (
            key,
            static (_, seenAt) => new Entry(1, seenAt),
            static (_, existing, seenAt) => new Entry(existing.Count + 1, seenAt),
            now
        );

        if (_entries.Count > MaxTrackedMessages)
        {
            Evict(now);
        }

        return entry.Count;
    }

    internal void Forget(string key) => _entries.TryRemove(key, out _);

    private void Evict(DateTimeOffset now)
    {
        foreach (var pair in _entries)
        {
            if (now - pair.Value.LastSeen > EntryLifetime)
            {
                _entries.TryRemove(pair.Key, out _);
            }
        }

        var target = MaxTrackedMessages - MaxTrackedMessages / 10;
        var excess = _entries.Count - target;
        if (excess <= 0)
        {
            return;
        }

        foreach (var pair in _entries.OrderBy(static pair => pair.Value.LastSeen).Take(excess))
        {
            _entries.TryRemove(pair.Key, out _);
        }
    }

    private readonly record struct Entry(int Count, DateTimeOffset LastSeen);
}
