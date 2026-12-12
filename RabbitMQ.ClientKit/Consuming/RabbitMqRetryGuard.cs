using System.Buffers.Binary;
using System.Numerics;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Extensions.Logging;

namespace RabbitMQ.ClientKit.Consuming;

/// <summary>
/// Per-delivery policy that decides whether the consumer may ask the broker to retry a message again.
/// When the configured cap is exceeded the caller must settle the delivery without requeueing so the queue's
/// dead-letter policy applies.
/// </summary>
/// <remarks>
/// <para>
/// A guard belongs to exactly one delivery. The first call to <see cref="TryBeginRetry"/> charges the delivery
/// against the retry count and the decision is remembered, so a settlement that fails and is then re-attempted by
/// the consumer's failure path is not charged twice and cannot flip an exhausted decision.
/// </para>
/// <para>
/// The history is kept until a terminal settlement succeeds and the caller invokes <see cref="Complete"/>.
/// </para>
/// <para>
/// Messages are identified by queue plus message id, or by queue plus body when there is no id. Message ids are
/// typed (string, binary, <see cref="Guid"/>, <see cref="ulong"/>), so <c>"1"</c> and <c>1UL</c> are different
/// messages. Genuinely duplicate ids, or identical bodies without an id, share one counter.
/// </para>
/// </remarks>
internal sealed class RabbitMqRetryGuard
{
    private const byte NoIdTag = 0;
    private const byte StringIdTag = 1;
    private const byte BinaryIdTag = 2;
    private const byte GuidIdTag = 3;
    private const byte UlongIdTag = 4;
    private const byte OtherIdTag = 5;

    private readonly RabbitMqRetryTracker _tracker;
    private readonly string _queueName;
    private readonly object? _messageId;
    private readonly ReadOnlyMemory<byte> _body;
    private readonly int? _maxRetries;
    private readonly int _warningThreshold;
    private readonly ILogger? _logger;
    private readonly object _sync = new();
    private string? _key;
    private bool? _retryAllowed;
    private int _completed;

    internal RabbitMqRetryGuard
    (
        RabbitMqRetryTracker tracker,
        string queueName,
        object? messageId,
        ReadOnlyMemory<byte> body,
        int? maxRetries,
        int warningThreshold,
        ILogger? logger
    )
    {
        _tracker = tracker;
        _queueName = queueName;
        _messageId = messageId;
        _body = body;
        _maxRetries = maxRetries;
        _warningThreshold = warningThreshold;
        _logger = logger;
    }

    /// <summary>
    /// Records a retry for this delivery (once). Returns <see langword="false"/> when the retry cap is exhausted and
    /// the delivery must be rejected without requeue instead. The exhausted history is retained until
    /// <see cref="Complete"/> is called after the terminal settlement succeeded.
    /// </summary>
    internal bool TryBeginRetry()
    {
        lock (_sync)
        {
            return _retryAllowed ??= Evaluate();
        }
    }

    /// <summary>
    /// Clears the retry count once the delivery reached a terminal settlement (ack, reject, discard or a
    /// nack without requeue).
    /// </summary>
    /// <remarks>
    /// Idempotent: only the first call clears the history, so a late second call cannot delete the history that a
    /// newer delivery of the same message recorded in the meantime.
    /// </remarks>
    internal void Complete()
    {
        if (Interlocked.Exchange(ref _completed, 1) != 0)
        {
            return;
        }

        if (!_tracker.IsEmpty)
        {
            _tracker.Forget(GetKey());
        }
    }

    /// <summary>
    /// Warnings are logged at the threshold and then each time the count doubles so a hot loop cannot flood the log.
    /// </summary>
    internal static bool IsWarningCount(int retries, int threshold)
        => threshold > 0 && retries % threshold == 0 && BitOperations.IsPow2((uint)(retries / threshold));

    /// <summary>
    /// Builds the fixed-size tracker key: a SHA-256 digest over an unambiguous encoding of the queue name and the
    /// typed message id (or the body when there is no id). Untrusted ids and bodies never reach the tracker.
    /// </summary>
    internal static string ComputeKey(string queueName, object? messageId, ReadOnlySpan<byte> body)
    {
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        AppendText(hash, queueName);

        switch (messageId)
        {
            case string text when text.Length > 0:
                hash.AppendData([StringIdTag]);
                AppendText(hash, text);
                break;
            case byte[] { Length: > 0 } binary:
                hash.AppendData([BinaryIdTag]);
                AppendLength(hash, binary.Length);
                hash.AppendData(binary);
                break;
            case Guid guid:
                hash.AppendData([GuidIdTag]);
                hash.AppendData(guid.ToByteArray());
                break;
            case ulong number:
                hash.AppendData([UlongIdTag]);
                Span<byte> buffer = stackalloc byte[sizeof(ulong)];
                BinaryPrimitives.WriteUInt64BigEndian(buffer, number);
                hash.AppendData(buffer);
                break;
            case null:
            case string:
            case byte[]:
                hash.AppendData([NoIdTag]);
                hash.AppendData(body);
                break;
            default:
                hash.AppendData([OtherIdTag]);
                AppendText(hash, messageId.GetType().FullName ?? string.Empty);
                AppendText(hash, messageId.ToString() ?? string.Empty);
                break;
        }

        return Convert.ToBase64String(hash.GetHashAndReset());
    }

    private bool Evaluate()
    {
        var key = GetKey();
        var retries = _tracker.RecordRetry(key, _maxRetries is null ? null : _logger);

        if (_maxRetries is { } maxRetries && retries > maxRetries)
        {
            _logger?.LogWarning
            (
                "Message on queue {QueueName} exhausted its {MaxRetries} permitted retries; rejecting it without requeue so the queue's dead-letter policy applies",
                _queueName,
                maxRetries
            );
            return false;
        }

        if (_logger is not null && IsWarningCount(retries, _warningThreshold))
        {
            _logger.LogWarning
            (
                "Message on queue {QueueName} has been retried {RetryCount} times by this consumer without completing. A quorum queue does not count AMQP 0-9-1 requeues towards x-delivery-limit; set MaxRequeueAttempts to bound this loop",
                _queueName,
                retries
            );
        }

        return true;
    }

    private string GetKey() => _key ??= ComputeKey(_queueName, _messageId, _body.Span);

    private static void AppendText(IncrementalHash hash, string text)
    {
        var bytes = Encoding.UTF8.GetBytes(text);
        AppendLength(hash, bytes.Length);
        hash.AppendData(bytes);
    }

    private static void AppendLength(IncrementalHash hash, int length)
    {
        Span<byte> buffer = stackalloc byte[sizeof(int)];
        BinaryPrimitives.WriteInt32BigEndian(buffer, length);
        hash.AppendData(buffer);
    }
}
