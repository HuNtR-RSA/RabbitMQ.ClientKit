using System.Numerics;
using System.Security.Cryptography;
using Microsoft.Extensions.Logging;

namespace RabbitMQ.ClientKit.Consuming;

/// <summary>
/// Per-delivery policy that decides whether the consumer may ask the broker to retry a message again.
/// When the configured cap is exceeded the caller must settle the delivery without requeueing so the queue's
/// dead-letter policy applies.
/// </summary>
internal sealed class RabbitMqRetryGuard
{
    private readonly RabbitMqRetryTracker _tracker;
    private readonly string _queueName;
    private readonly string? _messageId;
    private readonly ReadOnlyMemory<byte> _body;
    private readonly int? _maxRetries;
    private readonly int _warningThreshold;
    private readonly ILogger? _logger;
    private string? _key;

    internal RabbitMqRetryGuard
    (
        RabbitMqRetryTracker tracker,
        string queueName,
        string? messageId,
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
    /// Records a retry. Returns <see langword="false"/> when the retry cap is exhausted and the delivery must be
    /// rejected without requeue instead.
    /// </summary>
    internal bool TryBeginRetry()
    {
        var key = GetKey();
        var retries = _tracker.RecordRetry(key);

        if (_maxRetries is { } maxRetries && retries > maxRetries)
        {
            _tracker.Forget(key);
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

    /// <summary>
    /// Clears the retry count once the message has been acknowledged or rejected.
    /// </summary>
    internal void Complete()
    {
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

    private string GetKey()
        => _key ??= string.IsNullOrEmpty(_messageId)
            ? $"{_queueName}|body:{Convert.ToHexString(SHA256.HashData(_body.Span))}"
            : $"{_queueName}|id:{_messageId}";
}
