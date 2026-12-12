using RabbitMQ.AMQP.Client;
using RabbitMQ.ClientKit.Configuration;

namespace RabbitMQ.ClientKit.Consuming;

/// <summary>
/// Settles an AMQP 1.0 delivery through <see cref="IContext"/>, including delayed retry via
/// <c>x-opt-delivery-time</c>.
/// </summary>
public sealed class RabbitMqAmqp10DeliveryHandle(IContext context, bool? supportsDelayedRetry = null) : IRabbitMqDeliveryHandle
{
    private readonly IContext _context = context ?? throw new ArgumentNullException(nameof(context));
    private readonly bool? _supportsDelayedRetry = supportsDelayedRetry;
    private readonly RabbitMqRetryGuard? _retryGuard;
    private int _settled;

    internal RabbitMqAmqp10DeliveryHandle(IContext context, bool? supportsDelayedRetry, RabbitMqRetryGuard? retryGuard)
        : this(context, supportsDelayedRetry)
    {
        _retryGuard = retryGuard;
    }

    /// <inheritdoc />
    public bool IsSettled => Volatile.Read(ref _settled) == 1;

    /// <inheritdoc />
    public Task PublishReplacementAsync<T>(T message, RabbitMqPublishOptions options, CancellationToken cancellationToken = default)
        => throw new InvalidOperationException(RabbitMqAmqpProtocolMismatch.ReplacementOnAmqp10);

    /// <inheritdoc />
    public Task PublishReplacementAsync(ReadOnlyMemory<byte> body, RabbitMqPublishOptions options, CancellationToken cancellationToken = default)
        => throw new InvalidOperationException(RabbitMqAmqpProtocolMismatch.ReplacementOnAmqp10);

    /// <inheritdoc />
    public Task AckAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        _context.Accept();
        _retryGuard?.Complete();
        MarkSettled();
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task RejectAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        _context.Discard();
        _retryGuard?.Complete();
        MarkSettled();
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task NackAsync(bool requeue = true, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (requeue && CanRetry())
        {
            _context.Requeue();
        }
        else
        {
            _context.Discard();
            _retryGuard?.Complete();
        }

        MarkSettled();
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task ReplaceAndAckAsync<T>(T message, RabbitMqPublishOptions options, CancellationToken cancellationToken = default)
        => throw new InvalidOperationException(RabbitMqAmqpProtocolMismatch.ReplacementOnAmqp10);

    /// <inheritdoc />
    public Task ReplaceAndAckAsync(ReadOnlyMemory<byte> body, RabbitMqPublishOptions options, CancellationToken cancellationToken = default)
        => throw new InvalidOperationException(RabbitMqAmqpProtocolMismatch.ReplacementOnAmqp10);

    /// <inheritdoc />
    public Task DelayRetryAsync(TimeSpan delay, bool deliveryFailed, CancellationToken cancellationToken = default)
    {
        if (_supportsDelayedRetry is false)
        {
            throw new InvalidOperationException(
                "Delayed retry requires a quorum queue; the consumed queue topology declares a non-quorum queue type.");
        }

        cancellationToken.ThrowIfCancellationRequested();
        if (CanRetry())
        {
            _context.DelayedRetry(delay, deliveryFailed);
        }
        else
        {
            _context.Discard();
            _retryGuard?.Complete();
        }

        MarkSettled();
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task RequeueAsync(IReadOnlyDictionary<string, object> annotations, bool deliveryFailed, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(annotations);
        cancellationToken.ThrowIfCancellationRequested();
        if (CanRetry())
        {
            _context.Requeue(ToAnnotationDictionary(annotations), deliveryFailed);
        }
        else
        {
            _context.Discard();
            _retryGuard?.Complete();
        }

        MarkSettled();
        return Task.CompletedTask;
    }

    private static Dictionary<string, object> ToAnnotationDictionary(IReadOnlyDictionary<string, object> annotations)
    {
        var copy = new Dictionary<string, object>(annotations.Count);
        foreach (var pair in annotations)
        {
            copy[pair.Key] = pair.Value;
        }

        return copy;
    }

    private bool CanRetry() => _retryGuard?.TryBeginRetry() ?? true;

    private void MarkSettled() => Interlocked.Exchange(ref _settled, 1);
}
