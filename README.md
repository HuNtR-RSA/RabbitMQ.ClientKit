# RabbitMQ.ClientKit

`RabbitMQ.ClientKit` is a small RabbitMQ client toolkit aimed at the common cases:

- publishing strongly typed messages with JSON serialization
- declaring queue or exchange topology when needed
- starting async consumers with explicit ack, reject, or requeue behavior
- swapping channel-management strategies without changing producer or consumer code

The current packaged release line (**3.0.2**) targets **.NET 10** (the current LTS) only and uses **independent SemVer**. .NET 8 is no longer targeted; 3.0.0 is a breaking release for that reason. It depends on `RabbitMQ.Client` 7.3.0 and `RabbitMQ.AMQP.Client` 1.5.0.

### Two broker connections

The toolkit speaks AMQP 0-9-1 for plain publishing and consuming and AMQP 1.0 for delayed publishing (`Delay` / `DeliverAt`) and for `RabbitMqConsumerProtocol.Amqp10` consumers. One TCP connection speaks one protocol, so the first AMQP 1.0 use opens a second connection named `<ClientProvidedName>.AMQP10` next to the regular `<ClientProvidedName>` connection. Expect both in the management UI and count them against connection limits.

## Packages

| Package | Purpose |
|---|---|
| `RabbitMQ.ClientKit` | Core connection, publishing, consuming, serialization, and transient channel creation |
| `RabbitMQ.ClientKit.ChannelPooling` | Reusable producer and consumer channel strategies built on the core abstractions |
| `RabbitMQ.ClientKit.DynamicConfiguration` | Optional reloadable configuration support for appsettings, databases, and other dynamic sources |

## Core usage

```csharp
using RabbitMQ.ClientKit;
using RabbitMQ.ClientKit.Configuration;
using RabbitMQ.ClientKit.Models;

var connection = new RabbitMqConnectionOptions
{
    HostName = "localhost",
    UserName = "guest",
    Password = "guest",
    ClientProvidedName = "orders-api"
};

await using var client = new RabbitMqClient(connection);

await client.PublishAsync
(
    new { OrderId = 42, Status = "Created" },
    new RabbitMqPublishOptions
    {
        QueueName = "orders.created",
        Topology = new RabbitMqTopologyOptions
        {
            Queue = new RabbitMqQueueOptions
            {
                Name = "orders.created",
                Durable = true
            }
        }
    }
);

await using var subscription = await client.SubscribeAsync<dynamic>
(
    async (message, cancellationToken) =>
    {
        Console.WriteLine(message.Payload);
        await Task.CompletedTask;
        return RabbitMqConsumeResult.Ack;
    },
    new RabbitMqConsumerOptions
    {
        QueueName = "orders.created",
        Topology = new RabbitMqTopologyOptions
        {
            Queue = new RabbitMqQueueOptions
            {
                Name = "orders.created",
                Durable = true
            }
        }
    }
);
```

## Delayed publishing

Set `Delay` for a relative delay or `DeliverAt` for an absolute delivery time. These publish the message with RabbitMQ's AMQP 1.0 `x-opt-delivery-time` annotation. When both are set, `Delay` takes precedence. No delayed-message exchange plugin is required. This requires RabbitMQ 4.4+ and a quorum destination queue. RabbitMQ 4.3 supports this annotation for delayed retries, but ignores it on initial publication.

```csharp
await client.PublishAsync
(
    new { OrderId = 42, Status = "Created" },
    new RabbitMqPublishOptions
    {
        QueueName = "orders.created",
        Delay = TimeSpan.FromMinutes(5),
        PublisherConfirms = true,
        Topology = new RabbitMqTopologyOptions
        {
            Queue = new RabbitMqQueueOptions
            {
                Name = "orders.created"
            }
        }
    }
);
```

When `Delay` or `DeliverAt` is used, the toolkit automatically adds `x-queue-type=quorum` to the primary `Topology.Queue` declaration, and to an exact `QueueName` match in `Topology.Queues`. It rejects explicitly configured non-quorum or non-durable destination queues. Auxiliary queues are unchanged. For an existing queue, no declaration occurs, so the queue must already be a durable quorum queue; RabbitMQ cannot change an existing queue type.

`Delay` or `DeliverAt` applies to single and batch publishes. The toolkit uses a dedicated AMQP 1.0 publisher and preserves supported AMQP properties and application headers (see the [property matrix](#message-properties-and-message-context)). This is separate from `DelayRetryAsync`: delayed publishing delays a **new publication**, while `DelayRetryAsync` holds and later redelivers the **same consumed message** using the same broker annotation.

### `DeliverAt` in configuration (fixed-time semantics)

`DeliverAt` can be bound from `appsettings` (static and dynamic configuration) like `Delay`, but it is a **single absolute timestamp**. Every publish made with those options reuses the same value, and a long-lived producer outlives it: once the time has passed, each later publish is due immediately. A producer defined in configuration therefore only suits a one-off or short-lived schedule.

```json
{
  "RabbitMq": {
    "Producers": [
      {
        "Name": "orders-scheduled",
        "Publish": {
          "QueueName": "orders.scheduled",
          "DeliverAt": "2035-06-07T08:09:10.123+02:00"
        }
      }
    ]
  }
}
```

- Use ISO-8601 with `Z` (`2035-06-07T08:09:10Z`) or an explicit offset (`+02:00`). Avoid offset-free values: they are interpreted in the host's local time zone, so the same configuration can mean different instants on different machines. Malformed values fail fast rather than being ignored: see [Malformed configuration fails fast](#malformed-configuration-fails-fast).
- If both `Delay` and `DeliverAt` are set, `Delay` takes precedence.
- Prefer `Delay` (relative, computed per publish) or per-message `RabbitMqPublishOptions` created at publish time when each message needs its own delivery time or the producer lives for a long time.
- `ReplaceAndAckAsync` rejects options that set either `Delay` or `DeliverAt` (AMQP 0-9-1 handles cannot schedule delivery) before declaring topology, publishing or settling the delivery.

If you omit `x-queue-type` from the topology of a delayed publish, the destination queue is declared as a quorum queue. An explicit non-quorum `x-queue-type` (for example `classic`) makes the publish throw `InvalidOperationException` before anything is sent.

A plain AMQP 0-9-1 publish that carries an `x-opt-delivery-time` entry in `RabbitMqMessageProperties.Headers` is also delayed by RabbitMQ 4.4+ when it lands on a quorum queue, because the broker converts the header to the annotation on the initial publication. Prefer `Delay` / `DeliverAt`, which validate the queue type and work on every supported path.

#### Malformed configuration fails fast

`Microsoft.Extensions.Configuration.Binder` (.NET 10) swallows exceptions raised while binding the elements of a `List`, array or `Dictionary`, and returns `null` without throwing when a complex type receives a plain scalar. Either way the element used to vanish silently: a producer, consumer or named connection with an unparsable value was simply missing from the registry, and a dynamic `RefreshAsync()` could retire a working cached client because its connection had silently disappeared from the new snapshot.

`AddRabbitMqClientKit(...)` and the dynamic configuration package (first load and `RefreshAsync()`) now throw `InvalidOperationException` whose message contains the configuration path for:

- a malformed value anywhere in a configured element: `"DeliverAt": "not-a-timestamp"`, `"PrefetchCount": "abc"`, `"Durable": "maybe"`, a malformed `Delay`/`TimeSpan`, in producers, consumers, named connections, topology queues and bindings, and argument/header dictionaries (for example `RabbitMq:Producers:0:Publish:DeliverAt`);
- a non-empty scalar where a section is required, such as `"Producers": ["invalid-producer"]` or `"Publish": "x"`. Empty or absent values stay legal, and scalar-friendly targets (`string`, types with a string `TypeConverter`, `object`, `byte[]`) are unaffected.

A failed `RefreshAsync()` leaves the last good snapshot and already materialised clients in place, so a bad reload never replaces working configuration; the caller decides how to log or retry. Note that unknown keys (for example a misspelled property name) are still ignored.

## Batch publishing and publisher confirms

RabbitMQ.Client v7+ establishes publisher confirmations at channel creation (`CreateChannelOptions`). `RabbitMQ.ClientKit` enables confirm tracking on publisher channels with a configurable timeout (default 30s).

### Batch publishing

Batch publishing reuses a single leased channel and publishes each message individually while tracking confirmations.

```csharp
var result = await client.PublishBatchAsync
(
    new[]
    {
        new { OrderId = 42, Status = "Created" },
        new { OrderId = 43, Status = "Created" }
    },
    new RabbitMqPublishOptions
    {
        QueueName = "orders.created",
        PublisherConfirms = true
    }
);
```

### Batch result status (NotSent vs Unconfirmed)

`PublishBatchAsync` returns a `RabbitMqPublishBatchResult` indicating the exact publish outcome:

| Status | Meaning | Transaction / Rollback Guidance |
|---|---|---|
| `Confirmed` | All messages were published successfully. When `PublisherConfirms = true`, this means the broker confirmed every message (or the batch was empty). Without that flag, it only means `BasicPublishAsync` completed without throwing. | Safe to commit when confirms were requested and received; otherwise treat as "publish call succeeded." |
| `NotSent` | Failure occurred before the batch wrote its first publish frame (e.g. channel lease, topology declaration, or first-message serialization threw). | **Safe to roll back** database transactions. |
| `Unconfirmed` | Failure occurred after at least one frame was written (e.g. publish or confirm timeout threw mid-batch). Contains `AttemptedCount` and `ConfirmedCount`. | **Do NOT roll back** transactions; broker may have received/queued messages. |

### Unroutable messages

With `PublisherConfirms = true`, a message that the exchange cannot route to any queue is still *confirmed* by the broker, so `PublishAsync` returns normally and the message is silently dropped. Set `ThrowOnUnroutable = true` to make this an error. The behaviour depends on the protocol used for the publish:

- **AMQP 0-9-1** (regular publishes): the publish is sent as `mandatory` and a returned message throws `PublishReturnException` (reply code `312 NO_ROUTE`). This needs publisher confirms, so `ThrowOnUnroutable` without `PublisherConfirms = true` fails validation with `InvalidOperationException`. `Mandatory = true` only has the same effect when `PublisherConfirms = true` as well; without confirms the broker's `basic.return` is not awaited and the message is still dropped silently.
- **AMQP 1.0** (scheduled/delayed publishes via `Delay` or `DeliverAt`): there is no `PublisherConfirms` switch because every publish has an outcome. `ThrowOnUnroutable` is therefore accepted without it, and a publish that the broker releases (not routed) throws `InvalidOperationException`.

The default is `false` to keep existing behaviour; enabling it is recommended for confirmed publishes where loss matters.

```csharp
new RabbitMqPublishOptions
{
    ExchangeName = "orders",
    RoutingKey = "orders.created",
    PublisherConfirms = true,
    ThrowOnUnroutable = true
}
```

## Raw publishing

You can publish raw byte payloads directly without invoking serializer logic:

```csharp
ReadOnlyMemory<byte> rawBytes = new byte[] { 0x01, 0x02, 0x03 };

await client.PublishAsync
(
    rawBytes,
    new RabbitMqPublishOptions
    {
        QueueName = "events.raw",
        Properties = new RabbitMqMessageProperties
        {
            ContentType = "application/octet-stream"
        }
    }
);
```

## Replace-then-ack and delivery handles

Consumers receive an `IRabbitMqDeliveryHandle` on `RabbitMqReceivedMessage<T>.Delivery` that enables in-place message replacement and manual acknowledgment. When `AutoAck = true`, `Delivery` is `null` because the broker settles the delivery before the handler runs.

```csharp
await using var subscription = await client.SubscribeAsync<OrderMessage>
(
    async (message, cancellationToken) =>
    {
        if (message.Delivery is not { } delivery)
        {
            return RabbitMqConsumeResult.Ack;
        }

        var replacement = new ProcessedOrder { Id = message.Payload.Id, Status = "Processed" };

        await delivery.ReplaceAndAckAsync(
            replacement,
            new RabbitMqPublishOptions { QueueName = "orders.output" },
            cancellationToken);

        return RabbitMqConsumeResult.Handled;
    },
    new RabbitMqConsumerOptions
    {
        QueueName = "orders.input",
        ConsumerName = "orders-processor"
    }
);
```

### Replace-then-ack semantics

`ReplaceAndAckAsync` implements a confirm-then-ack workflow on the same consumer channel:
1. Publishes the replacement message and waits for the broker confirmation.
2. If the replacement confirm fails or throws: negatively acknowledges (`nack`) the original message with requeue.
3. If the replacement confirm succeeds: acknowledges (`ack`) the original message. If the subsequent `ack` throws, the exception is swallowed and the original is **not** nacked (preventing duplicate replacements).

When using `ReplaceAndAckAsync` or manual delivery settlement, return `RabbitMqConsumeResult.Handled` so the consumer wrapper does not double-ack or double-nack.

Replacement publishes honor the supplied `RabbitMqPublishOptions`, including `Topology`, so a handler can declare the destination exchange and queues before republishing.

### Delayed retry (`DelayRetryAsync`)

`DelayRetryAsync` holds the **same consumed message** until a future time using RabbitMQ's AMQP 1.0 `x-opt-delivery-time` annotation. The consumer settles the original delivery with the modified outcome. The body is not republished.

This requires:

- RabbitMQ **4.3+**
- an **AMQP 1.0** consumer (`RabbitMqConsumerProtocol.Amqp10`)
- a **quorum** queue (`x-queue-type=quorum`)

Classic queues cannot apply a modified annotation. On RabbitMQ 4.x, the modified outcome is accepted but the classic queue redelivers immediately, effectively creating a tight retry loop. If the consumer topology explicitly declares a non-quorum `x-queue-type`, the toolkit throws `InvalidOperationException` from `DelayRetryAsync` before settlement. If no topology is supplied, the queue type is unknown to the toolkit and an explicitly pre-existing quorum queue remains the caller's responsibility.

`RabbitMQ.Client` 7.3.0 AMQP 0-9-1 `BasicNackAsync` cannot carry `x-opt-delivery-time`; calling `DelayRetryAsync` on an AMQP 0-9-1 delivery handle throws `InvalidOperationException`. The `x-opt-delivery-time` header caveat applies to *this* method only: republishing a consumed message with that header creates a **different** message and does not hold the original. (An initial 0-9-1 publish carrying the header to a quorum queue on RabbitMQ 4.4+ is delayed; see [Delayed publishing](#delayed-publishing).)

One TCP connection speaks one protocol, so AMQP 1.0 subscriptions use a dedicated connection (`<ClientProvidedName>.AMQP10`). Quorum declaration stays on `RabbitMqQueueOptions.Arguments`. Explicit `DelayRetryAsync` does not require `x-delayed-retry-type`. Set `deliveryFailed: true` to increment the quorum delivery count.

**`deliveryFailed: false` is unbounded.** It leaves the delivery count untouched, so the queue's `x-delivery-limit` never dead-letters the message and a handler that always delays will loop forever. Either use `deliveryFailed: true`, or set `RabbitMqConsumerOptions.MaxRequeueAttempts` (see [Bounding retries](#bounding-retries-and-poison-messages)); once the cap is reached the delivery is discarded, so the queue's dead-letter exchange applies.

```csharp
await using var subscription = await client.SubscribeAsync<OrderMessage>
(
    async (message, cancellationToken) =>
    {
        if (message.Delivery is not { } delivery)
        {
            return RabbitMqConsumeResult.Ack;
        }

        await delivery.DelayRetryAsync(
            TimeSpan.FromSeconds(30),
            deliveryFailed: true,
            cancellationToken);

        return RabbitMqConsumeResult.Handled;
    },
    new RabbitMqConsumerOptions
    {
        QueueName = "orders.work",
        Protocol = RabbitMqConsumerProtocol.Amqp10,
        Topology = new RabbitMqTopologyOptions
        {
            Queue = new RabbitMqQueueOptions
            {
                Name = "orders.work",
                Durable = true,
                Arguments = new Dictionary<string, object?>
                {
                    ["x-queue-type"] = "quorum",
                    ["x-delivery-limit"] = 10
                }
            }
        }
    }
);
```

Callers who need to set `x-opt-delivery-time` themselves can use `RequeueAsync` with an absolute UTC Unix-millisecond timestamp.

### Confirm-then-ack duplicate window

If a consumer crashes or network connectivity is lost in the brief window between a successful replacement confirm and the broker processing the original message's ack, RabbitMQ will redeliver the original message upon reconnect. **Message handlers must be designed to be idempotent.**

## Topology and multi-queue declarations

Topology declarations can be initialized automatically on publish/consume or executed standalone via `DeclareAsync`:

```csharp
var topology = new RabbitMqTopologyOptions
{
    Queue = new RabbitMqQueueOptions { Name = "orders.work", Durable = true },
    Queues =
    [
        new RabbitMqQueueOptions { Name = "orders.failed", Durable = true },
        new RabbitMqQueueOptions { Name = "orders.invalid", Durable = true }
    ]
};

// Declare topology without publishing
await client.DeclareAsync(topology);
```

## Advanced topology

Topology declarations are optional, but when you supply them the toolkit will declare the configured exchange, queue, and bindings before publishing or consuming.

That makes the topology model the place to express broker-native queue and binding features such as:

- durable vs transient exchanges and queues
- auto-delete and exclusive queues
- queue bindings with explicit routing keys
- queue arguments such as TTL, max length, quorum queue settings, and dead-letter routing

Dead-letter queues are configured through normal RabbitMQ queue arguments rather than a special wrapper-specific API. For example:

```csharp
var topology = new RabbitMqTopologyOptions
{
    Exchange = new RabbitMqExchangeOptions
    {
        Name = "orders",
        Type = "direct",
        Durable = true
    },
    Queue = new RabbitMqQueueOptions
    {
        Name = "orders.primary",
        Durable = true,
        Arguments = new Dictionary<string, object?>
        {
            ["x-dead-letter-exchange"] = "orders.dlx",
            ["x-dead-letter-routing-key"] = "orders.dead",
            ["x-message-ttl"] = 30_000
        }
    },
    Bindings =
    [
        new RabbitMqQueueBindingOptions
        {
            ExchangeName = "orders",
            QueueName = "orders.primary",
            RoutingKey = "orders.created"
        }
    ]
};
```

Once a queue is configured with dead-lettering, returning `RabbitMqConsumeResult.Reject` or disabling requeue-on-failure will let RabbitMQ route the message to the broker-configured DLX/DLQ.

### Bounding retries and poison messages

A quorum queue's `x-delivery-limit` only counts redeliveries that the broker sees as *failed deliveries*. That is **not** the case for:

- AMQP 0-9-1 `basic.nack`/`basic.reject` with `requeue=true`. This is what `RabbitMqConsumeResult.Requeue` and a thrown exception with `RequeueOnFailure = true` do. The broker does not add an `x-delivery-count` header, `RabbitMqMessageContext.DeliveryCount` stays `0`, and the message is never dead-lettered. A poison message can spin at hundreds of redeliveries per second.
- `DelayRetryAsync(delay, deliveryFailed: false)` on AMQP 1.0.

To make these loops bounded, set `MaxRequeueAttempts`. After that many retries of the same message by this consumer, the delivery is rejected **without** requeue (AMQP 1.0: discarded), so the queue's dead-letter exchange applies. The default is `null` (unlimited) so existing applications never start dropping messages after an upgrade; instead a warning is logged every time a message's retry count reaches `RequeueWarningThreshold` (default 10) and again as it doubles.

```csharp
new RabbitMqConsumerOptions
{
    QueueName = "orders.primary",
    RequeueOnFailure = true,
    MaxRequeueAttempts = 5   // 1 delivery + 5 retries, then dead-lettered
}
```

Limits to be aware of: counts are held in memory per consumer instance. They reset on restart and are not shared between competing consumers, so the true cap across a fleet can be higher. The toolkit does not add a time-based backoff, because holding a delivery unacknowledged would block the prefetch slot; use `DelayRetryAsync` (AMQP 1.0, quorum) when you need a delay. The cap needs a dead-letter exchange on the queue, otherwise the rejected message is simply discarded.

How messages are identified and how the counters behave:

- The key is a SHA-256 digest of the queue name plus the **typed** `MessageId` (string, binary, GUID or unsigned 64-bit integer on AMQP 1.0; string on AMQP 0-9-1), or of the queue name plus the body when there is no `MessageId`. A string `"1"` and the number `1` are different messages, and binary ids are compared by content. Only the fixed-size digest is stored, so large ids or bodies do not grow memory.
- Messages that genuinely share an id, and messages without an id that have identical bodies, share one counter.
- A retry is charged once per delivery, even when a failed settlement is followed by the failure fallback. The history is cleared when a terminal settlement succeeds (ack, reject, discard, or a nack without requeue); when the cap is reached the exhausted state is kept until the rejection actually succeeds.
- At most 10,000 distinct messages are tracked and an entry expires after one hour without a retry. Under capacity pressure expired entries are evicted first, then the least recently seen ones, and a warning is logged when live histories are evicted while `MaxRequeueAttempts` is set. An evicted message starts again from zero, so the cap is best effort under that load.

## Consumer behavior

`RabbitMqConsumerOptions` gives you the common RabbitMQ consumption controls without forcing you down a single acknowledgment model.

| Option | Purpose |
|---|---|
| `QueueName` | The queue to consume from |
| `ConsumerName` | Stable logical consumer identity used by reusable consumer channel providers |
| `ConsumerTag` | Explicit RabbitMQ consumer tag |
| `AutoAck` | Let RabbitMQ acknowledge deliveries automatically |
| `PrefetchCount` / `GlobalPrefetch` | Control QoS and delivery batching on the channel |
| `Exclusive` | Request an exclusive consumer |
| `NoLocal` | Ask the broker not to deliver publications from the same connection |
| `RequeueOnFailure` | On unhandled exceptions, choose whether the toolkit nacks with requeue or without requeue |
| `MaxRequeueAttempts` | Optional cap on how often this consumer retries one message (requeue, requeue-on-failure, `DelayRetryAsync`). `null` (default) = unlimited. See [Bounding retries](#bounding-retries-and-poison-messages) |
| `RequeueWarningThreshold` | Log a warning after this many retries of one message (then each time the count doubles). Default `10`, `0` disables. Needs an `ILogger` (automatic with DI) |
| `Arguments` | Pass broker-specific consumer arguments |
| `Topology` | Declare the required exchange/queue/bindings before consuming |
| `Protocol` | `Amqp091` (default) or `Amqp10`. `DelayRetryAsync` requires `Amqp10` on a quorum queue |

The handler result controls normal acknowledgment flow:

- `RabbitMqConsumeResult.Ack` acknowledges the delivery
- `RabbitMqConsumeResult.Reject` rejects it without requeue
- `RabbitMqConsumeResult.Requeue` nacks it and requeues it
- `message.Delivery.DelayRetryAsync(...)` holds the same AMQP 1.0 quorum-queue message until `x-opt-delivery-time`

Unhandled exceptions are also surfaced to the caller. When `AutoAck` is `false`, the toolkit will `BasicNack` using `RequeueOnFailure`.

Example with explicit prefetch and dead-letter-friendly failure behavior:

```csharp
await using var subscription = await client.SubscribeAsync<OrderCreated>
(
    async (message, cancellationToken) =>
    {
        if (!await TryProcessAsync(message.Payload, cancellationToken))
        {
            return RabbitMqConsumeResult.Reject;
        }

        return RabbitMqConsumeResult.Ack;
    },
    new RabbitMqConsumerOptions
    {
        QueueName = "orders.primary",
        ConsumerName = "orders-worker",
        PrefetchCount = 32,
        RequeueOnFailure = false,
        Topology = topology
    }
);
```

## Message properties and message context

Publishing supports the most commonly used AMQP properties through `RabbitMqMessageProperties`, including:

- `Headers`
- `CorrelationId`
- `MessageId`
- `ReplyTo`
- `Expiration`
- `Priority`
- `Type`
- `UserId`
- `AppId`
- `TimestampUtc`
- `ContentType` / `ContentEncoding`
- `Persistent`

Example:

```csharp
await client.PublishAsync
(
    new { OrderId = 42, Status = "Created" },
    new RabbitMqPublishOptions
    {
        ExchangeName = "orders",
        RoutingKey = "orders.created",
        Properties = new RabbitMqMessageProperties
        {
            CorrelationId = "order-42",
            MessageId = Guid.NewGuid().ToString("N"),
            ReplyTo = "orders.reply",
            Type = "orders.created",
            Headers = new Dictionary<string, object?>
            {
                ["tenant"] = "acme",
                ["source"] = "orders-api"
            },
            TimestampUtc = DateTimeOffset.UtcNow
        }
    }
);
```

### Property support by protocol

`Type` and `AppId` are carried across protocols using RabbitMQ's documented AMQP 0-9-1 ⇄ AMQP 1.0 conversions, so a value set on publish is what the consumer sees regardless of which protocol each side uses (including delayed publishes, which go over AMQP 1.0).

| `RabbitMqMessageProperties` | AMQP 0-9-1 publish | AMQP 1.0 (delayed) publish | AMQP 0-9-1 consume | AMQP 1.0 consume |
|---|---|---|---|---|
| `MessageId`, `CorrelationId`, `ReplyTo`, `ContentType`, `ContentEncoding` | native property | native property | `Context.*` | `Context.*` |
| `Headers` | headers | application properties (`null` values skipped) | `Context.Headers` | `Context.Headers` (application properties) |
| `TimestampUtc` | `timestamp` (seconds) | `creation-time` | `Context.TimestampUtc` | `Context.TimestampUtc` |
| `Expiration` | `expiration` | absolute expiry time (must be whole milliseconds) | `Context.Expiration` | not exposed on `Context` |
| `Persistent`, `Priority` | `delivery_mode`, `priority` | `durable`, header priority | not exposed on `Context` | not exposed on `Context` |
| `UserId` | `user_id` | `user-id` | not exposed on `Context` | not exposed on `Context` |
| `Type` | `type` | `subject` **and** message annotation `x-basic-type` | `Context.Type` (also reads the `x-basic-type` header) | `Context.Type` (annotation, falling back to `subject`) |
| `AppId` | `app_id` | `group-id` | `Context.AppId` | `Context.AppId` (`group-id`) |

Notes: AMQP 1.0 `subject` is not converted to 0-9-1 `type` by the broker, which is why the annotation is written as well; `subject` is kept for existing AMQP 1.0 readers. Before 3.0.0 `Type` was lost on AMQP 1.0 paths and `AppId` made a delayed publish throw `NotSupportedException`; both now round-trip.

On the consume side, each `RabbitMqReceivedMessage<T>` includes:

- `Payload` for the deserialized body
- `Body` for the raw bytes
- `Context` for broker metadata such as `DeliveryTag`, `Redelivered`, `Exchange`, `RoutingKey`, `CorrelationId`, `MessageId`, `ReplyTo`, `TimestampUtc`, and `Headers`

That lets you keep strongly typed handlers while still inspecting the transport-level metadata when you need it.

## Connection tuning

`RabbitMqConnectionOptions` intentionally exposes the connection settings that most applications end up tuning in production:

| Option | Purpose |
|---|---|
| `ConnectionUri` | Use a single URI instead of individual host settings |
| `HostName` / `Port` / `UserName` / `Password` / `VirtualHost` | Standard connection parameters |
| `ClientProvidedName` | Connection name shown in RabbitMQ management tooling |
| `AutomaticRecoveryEnabled` | Reconnect automatically after network interruption |
| `TopologyRecoveryEnabled` | Re-declare broker topology after reconnect |
| `ConsumerDispatchConcurrency` | Number of concurrent async consumer dispatches per connection |
| `RequestedHeartbeat` | Heartbeat interval |
| `RequestedConnectionTimeout` | Initial connection timeout |
| `NetworkRecoveryInterval` | Retry interval used by automatic recovery |

Example:

```csharp
var connection = new RabbitMqConnectionOptions
{
    ConnectionUri = "amqp://guest:guest@localhost:5672/",
    ClientProvidedName = "orders-api",
    AutomaticRecoveryEnabled = true,
    TopologyRecoveryEnabled = true,
    ConsumerDispatchConcurrency = 8,
    RequestedHeartbeat = TimeSpan.FromSeconds(30),
    RequestedConnectionTimeout = TimeSpan.FromSeconds(15),
    NetworkRecoveryInterval = TimeSpan.FromSeconds(5)
};
```

## Client caching

`RabbitMqClientCache` provides thread-safe caching and reuse of `RabbitMqClient` instances keyed by the effective connection configuration (broker identity, credentials, and connection settings), avoiding duplicate connection management overhead when connecting dynamically across multiple services.

Clients returned from the cache are owned by the cache. Do not dispose individual clients; dispose the cache when finished.

```csharp
await using var cache = new RabbitMqClientCache();

// Resolve or create a client from connection options
var client1 = cache.GetOrCreate
(
    new RabbitMqConnectionOptions
    {
        HostName = "rabbit-cluster",
        Port = 5672,
        VirtualHost = "orders"
    }
);

// Or resolve directly by URI
var client2 = cache.GetOrCreate(new Uri("amqp://guest:guest@rabbit-cluster:5672/orders"));
```

## Pooled client cache

When broker URIs are only known at send time (for example a per-brand connection string), register a pooled client cache as a singleton and resolve clients by URI. Pool size and serializer are fixed on the cache instance and are not part of the cache key.

```csharp
using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.ClientKit.ChannelPooling;
using RabbitMQ.ClientKit.Configuration;

services.AddSingleton(_ => PooledRabbitMqClientFactory.CreateCache
(
    new RabbitMqChannelPoolingOptions { ProducerPoolSize = 16 })
);

// At send time:
var client = cache.GetOrCreate(brandUri);
var result = await client.PublishBatchAsync
(
    messages,
    new RabbitMqPublishOptions
    {
        QueueName = "orders.created",
        PublisherConfirms = true
    }
);
```

Do not dispose the client returned by `GetOrCreate`; dispose the cache (typically via DI container shutdown).

## Core DI usage

`RabbitMQ.ClientKit` now includes `IServiceCollection` extensions for the built-in transient channel strategy.

```csharp
using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.ClientKit;
using RabbitMQ.ClientKit.Configuration;

var services = new ServiceCollection();

services.AddRabbitMqClient
(
    new RabbitMqConnectionOptions
    {
        HostName = "localhost",
        UserName = "guest",
        Password = "guest",
        ClientProvidedName = "orders-api"
    }
);
```

You can then inject:

- `RabbitMqClient` for the convenience facade
- `RabbitMqPublisher` if you only publish
- `RabbitMqConsumer` if you only subscribe
- `IRabbitMqSerializer`, `IRabbitMqConnectionManager`, and the channel-provider abstractions if you need lower-level control

Example consumer-facing service:

```csharp
using RabbitMQ.ClientKit;
using RabbitMQ.ClientKit.Configuration;

public sealed class OrderPublisher(RabbitMqClient rabbitMqClient)
{
    public Task PublishCreatedAsync(int orderId, CancellationToken cancellationToken = default)
        => rabbitMqClient.PublishAsync
        (
            new { OrderId = orderId, Status = "Created" },
            new RabbitMqPublishOptions
            {
                QueueName = "orders.created",
                Topology = new RabbitMqTopologyOptions
                {
                    Queue = new RabbitMqQueueOptions
                    {
                        Name = "orders.created",
                        Durable = true
                    }
                }
            },
            cancellationToken
        );
}
```

## Pooling extension usage

```csharp
using RabbitMQ.ClientKit.ChannelPooling;
using RabbitMQ.ClientKit.Configuration;

var pooledClient = PooledRabbitMqClientFactory.Create
(
    new RabbitMqConnectionOptions
    {
        HostName = "localhost",
        ClientProvidedName = "payments-api"
    },
    new RabbitMqChannelPoolingOptions
    {
        ProducerPoolSize = 16
    }
);
```

## Pooling DI usage

`RabbitMQ.ClientKit.ChannelPooling` also includes `IServiceCollection` extensions that swap in the pooled producer and reusable consumer channel providers.

```csharp
using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.ClientKit.Configuration;
using RabbitMQ.ClientKit.ChannelPooling;

var services = new ServiceCollection();

services.AddPooledRabbitMqClient
(
    new RabbitMqConnectionOptions
    {
        HostName = "localhost",
        ClientProvidedName = "payments-api"
    },
    new RabbitMqChannelPoolingOptions
    {
        ProducerPoolSize = 16
    }
);
```

That registration still resolves `RabbitMqClient`, `RabbitMqPublisher`, and `RabbitMqConsumer`, but the underlying channel strategy changes to:

- a bounded producer-channel pool for publish-heavy workloads
- a reusable consumer-channel store keyed by consumer name, so long-lived consumer channels can be retained and reused between subscriptions

## Named DI registrations

You can also register multiple RabbitMQ clients side-by-side by name with .NET keyed services.

```csharp
using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.ClientKit;
using RabbitMQ.ClientKit.Configuration;
using RabbitMQ.ClientKit.ChannelPooling;

var services = new ServiceCollection();

services.AddNamedRabbitMqClient
(
    "orders",
    new RabbitMqConnectionOptions
    {
        HostName = "orders-rabbit",
        ClientProvidedName = "orders-api"
    }
);

services.AddNamedPooledRabbitMqClient
(
    "payments",
    new RabbitMqConnectionOptions
    {
        HostName = "payments-rabbit",
        ClientProvidedName = "payments-api"
    },
    new RabbitMqChannelPoolingOptions
    {
        ProducerPoolSize = 16
    }
);
```

Resolve them either directly from the service provider:

```csharp
var provider = services.BuildServiceProvider();

var ordersClient = provider.GetRequiredKeyedService<RabbitMqClient>("orders");
var paymentsPublisher = provider.GetRequiredKeyedService<RabbitMqPublisher>("payments");
var paymentsConsumer = provider.GetRequiredKeyedService<RabbitMqConsumer>("payments");
```

Or inject them into application services with keyed DI:

```csharp
using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.ClientKit;

public sealed class BillingPublisher([FromKeyedServices("payments")] RabbitMqPublisher publisher)
{
    public RabbitMqPublisher Publisher { get; } = publisher;
}
```

## appsettings.json registration

You can also register a default connection, named connections, and arrays of named producer/consumer definitions from configuration.

```json
{
  "RabbitMq": {
    "DefaultConnection": {
      "HostName": "default-rabbit",
      "UserName": "guest",
      "Password": "guest",
      "ClientProvidedName": "default-api"
    },
    "NamedConnections": [
      {
        "Name": "billing",
        "HostName": "billing-rabbit",
        "UserName": "guest",
        "Password": "guest",
        "ClientProvidedName": "billing-api"
      }
    ],
    "Producers": [
      {
        "Name": "orders-created",
        "Publish": {
          "QueueName": "orders.created"
        }
      },
      {
        "Name": "billing-charged",
        "ConnectionName": "billing",
        "Publish": {
          "ExchangeName": "billing",
          "RoutingKey": "charged"
        }
      }
    ],
    "Consumers": [
      {
        "Name": "orders-worker",
        "Subscribe": {
          "QueueName": "orders.created"
        }
      },
      {
        "Name": "billing-worker",
        "ConnectionName": "billing",
        "Subscribe": {
          "QueueName": "billing.charged",
          "ConsumerName": "billing-worker-channel"
        }
      }
    ]
  }
}
```

Register that section like this:

```csharp
using RabbitMQ.ClientKit;

builder.Services.AddRabbitMqClientKit(builder.Configuration.GetSection("RabbitMq"));
```

Then resolve configured endpoints through `IRabbitMqEndpointResolver`:

```csharp
using RabbitMQ.ClientKit;

public sealed class OrderPublisherService(IRabbitMqEndpointResolver rabbitMq)
{
    public Task PublishCreatedAsync(object message, CancellationToken cancellationToken = default)
    {
        var producer = rabbitMq.GetRequiredProducer("orders-created");
        return producer.Publisher.PublishAsync(message, producer.Options, cancellationToken);
    }
}
```

`ConnectionName` is optional on producers and consumers. When omitted, the definition uses `DefaultConnection`; when supplied, it resolves against one of the `NamedConnections`.

Configured endpoints resolve to richer handles than just raw options:

- `IRabbitMqEndpointResolver.GetRequiredProducer(name)` returns a `RabbitMqConfiguredProducer` with the producer registration, resolved publisher, resolved client, and bound `RabbitMqPublishOptions`
- `IRabbitMqEndpointResolver.GetRequiredConsumer(name)` returns a `RabbitMqConfiguredConsumer` with the consumer registration, resolved consumer, resolved client, and bound `RabbitMqConsumerOptions`

## Dynamic configuration package

If you want settings to come from a database or another reloadable source instead of being fixed at startup, use the optional `RabbitMQ.ClientKit.DynamicConfiguration` package.

It adds:

- `IRabbitMqDynamicConfigurationSource` for loading the latest snapshot
- `IRabbitMqDynamicEndpointResolver` for resolving the current client/producer/consumer
- `RabbitMqDynamicProducer` and `RabbitMqDynamicConsumer` handles that read the latest configuration on each use

Example registration with a custom source:

```csharp
using RabbitMQ.ClientKit.DynamicConfiguration;

builder.Services.AddSingleton<IRabbitMqDynamicConfigurationSource, DatabaseRabbitMqConfigurationSource>();
builder.Services.AddDynamicRabbitMqClientKit<DatabaseRabbitMqConfigurationSource>();
```

Or from a reloadable configuration section:

```csharp
using RabbitMQ.ClientKit.DynamicConfiguration;

builder.Services.AddDynamicRabbitMqClientKit(builder.Configuration.GetSection("RabbitMq"));
```

Example source shape:

```csharp
using RabbitMQ.ClientKit.Configuration;
using RabbitMQ.ClientKit.DynamicConfiguration;

public sealed class DatabaseRabbitMqConfigurationSource : IRabbitMqDynamicConfigurationSource
{
    public ValueTask<RabbitMqDynamicConfigurationSnapshot> GetConfigurationAsync(CancellationToken cancellationToken = default)
    {
        var defaultConnection = new RabbitMqConnectionOptions
        {
            HostName = "rabbit-a",
            ClientProvidedName = "orders-api"
        };

        var producers = new Dictionary<string, RabbitMqProducerRegistration>
        {
            ["orders-created"] = new(
                "orders-created",
                null,
                new RabbitMqPublishOptions
                {
                    QueueName = "orders.created"
                })
        };

        return ValueTask.FromResult(new RabbitMqDynamicConfigurationSnapshot(defaultConnection, producers: producers));
    }
}
```

Using the dynamic resolver:

```csharp
using RabbitMQ.ClientKit.DynamicConfiguration;

public sealed class OrderPublisherService(IRabbitMqDynamicEndpointResolver rabbitMq)
{
    public async Task PublishCreatedAsync(object message, CancellationToken cancellationToken = default)
    {
        var producer = rabbitMq.GetProducer("orders-created");
        await producer.PublishAsync(message, cancellationToken);
    }
}
```

Refreshing configuration:

```csharp
await rabbitMq.RefreshAsync(cancellationToken);
```

Future producer calls will use the latest loaded options and connection mapping. Existing active consumer subscriptions are not hot-swapped automatically; refresh affects future `SubscribeAsync(...)` calls.

For configuration binding, `Subscribe` is the preferred consumer section name. The older `Consume` section name is still accepted for compatibility.

The pooling package uses:

- a bounded producer-channel pool for publish-heavy workloads
- a reusable consumer-channel store keyed by consumer name, so long-lived consumer channels can be retained and reused between subscriptions

## Customization and extensibility

The README examples use the default JSON serializer and the built-in connection/channel implementations, but the public abstractions are intentionally open for customization.

Useful extension points include:

- `IRabbitMqSerializer` when you want a serializer other than the built-in `JsonRabbitMqSerializer`
- `IRabbitMqConnectionManager` when connection creation/lifetime needs to be controlled externally
- `IRabbitMqProducerChannelProvider` and `IRabbitMqConsumerChannelProvider` when you want a different channel-leasing strategy
- `IRabbitMqEndpointResolver` for resolving configured named endpoints from DI
- `IRabbitMqDynamicConfigurationSource` for loading dynamic configuration snapshots from a database, API, or custom provider
- `IRabbitMqDynamicClientActivator` when dynamically resolved clients need a custom construction strategy

For example, a custom serializer can be registered in DI before the higher-level services are consumed:

```csharp
public sealed class CustomSerializer : IRabbitMqSerializer
{
    public string ContentType => "application/json";

    public ReadOnlyMemory<byte> Serialize<T>(T message)
    {
        throw new NotImplementedException();
    }

    public T Deserialize<T>(ReadOnlyMemory<byte> body)
    {
        throw new NotImplementedException();
    }
}

var services = new ServiceCollection();
services.AddRabbitMqClient(new RabbitMqConnectionOptions
{
    HostName = "localhost"
});
services.AddSingleton<IRabbitMqSerializer, CustomSerializer>();
```

If you replace default services after calling `AddRabbitMqClient(...)`, use the usual .NET DI override patterns so the final registration order matches the behavior you want.

## Testing

Unit tests can run entirely in-process because the client toolkit surface is mostly channel-management and serialization logic.

For integration tests, you will want:

- Docker Desktop, Podman, or another way to run a disposable RabbitMQ broker
- a RabbitMQ image such as `rabbitmq:management`
- ports `5672` for AMQP and optionally `15672` for the management UI
- deterministic test credentials and vhost setup
- a test fixture that creates unique queue and exchange names per test run

A simple starting point is:

```bash
docker run --rm -d --name rabbitmq-test -p 5672:5672 -p 15672:15672 rabbitmq:management
```

Once that is available, integration tests should verify publish/consume round trips, topology declaration, ack/reject/requeue flows, and pooled channel behavior against the real broker.

The test project now includes container-backed coverage for those scenarios:

- integration tests are marked with `Trait("Category", "Integration")` and auto-skip when neither Docker nor Podman is available
- load tests are marked with `Trait("Category", "Load")` and auto-skip when neither Docker nor Podman is available
- the load suite defaults to `1000` messages and a `60` second completion window, configurable via `RABBITMQ_CLIENTKIT_LOAD_MESSAGE_COUNT` and `RABBITMQ_CLIENTKIT_LOAD_TIMEOUT_SECONDS`
- the load suite now covers both the default transient channel strategy and the pooled channel strategy with matched publish/consume scenarios
- `RabbitMqLoadTests.TransientAndPooledClients_ReportComparativeMetrics` runs both strategies back-to-back and writes comparable publish and end-to-end throughput ratios to the xUnit test output

Examples:

```bash
dotnet test --filter "Category=Integration"
dotnet test --filter "Category=Load"
```

The load scenarios are:

| Test | Strategy | Output |
|---|---|---|
| `RabbitMqLoadTests.TransientClient_PublishesAndConsumesConfiguredBurst` | Core `AddRabbitMqClient(...)` transient producer/consumer channels | Publish duration and end-to-end throughput |
| `RabbitMqLoadTests.PooledClient_PublishesAndConsumesConfiguredBurst` | `AddPooledRabbitMqClient(...)` pooled producer/reusable consumer channels | Publish duration and end-to-end throughput |
| `RabbitMqLoadTests.TransientAndPooledClients_ReportComparativeMetrics` | Runs both strategies under the same settings | Per-scenario metrics plus pooled/transient throughput ratios |

## Performance snapshot

Current local baseline from `RabbitMqLoadTests.TransientAndPooledClients_ReportComparativeMetrics` with `RABBITMQ_CLIENTKIT_LOAD_MESSAGE_COUNT=100000`:

| Strategy | Publish duration | Publish throughput | End-to-end duration | End-to-end throughput | Notes |
|---|---|---:|---|---:|---|
| Transient/default | `1.928s` | `51,876 msg/s` | `5.349s` | `18,695 msg/s` | Windows 11, Ryzen 7 5800X, 32 GB RAM, Docker 29.8.2, `rabbitmq:3.13-management`, `dotnet test --no-build --filter "Category=Load" --logger "console;verbosity=detailed"` |
| Pooled | `1.556s` | `64,264 msg/s` | `5.567s` | `17,963 msg/s` | Same host and broker settings as transient/default |

In this comparative run, pooled throughput was about **`1.24x` faster for publish throughput** and **`0.96x` of the transient/default end-to-end throughput**.

The isolated single-scenario stress runs from the same 100k-message suite were still favorable to pooling end-to-end:

| Scenario run | Publish throughput | End-to-end throughput |
|---|---:|---:|
| `TransientClient_PublishesAndConsumesConfiguredBurst` | `43,379 msg/s` | `17,632 msg/s` |
| `PooledClient_PublishesAndConsumesConfiguredBurst` | `64,419 msg/s` | `18,600 msg/s` |

Treat these as reproducible local baselines rather than formal benchmarks: the numbers still include test-host, test-runner, and broker-container overhead, so absolute throughput and even the relative end-to-end winner can vary by machine and run order.

## License

Licensed under the Apache License, Version 2.0. See `LICENSE` for details.

Maintained by Colin Campbell.
