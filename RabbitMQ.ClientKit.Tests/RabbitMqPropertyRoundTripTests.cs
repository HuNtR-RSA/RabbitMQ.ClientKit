using RabbitMQ.ClientKit.Configuration;
using RabbitMQ.ClientKit.Models;
using RabbitMQ.ClientKit.Tests.Support;

namespace RabbitMQ.ClientKit.Tests;

[Collection(RabbitMq44AlpineContainerCollection.Name)]
public sealed class RabbitMqPropertyRoundTripTests(RabbitMq44AlpineContainerFixture fixture)
{
    private const string MessageType = "order.created";
    private const string AppId = "orders-service";

    [ContainerRuntimeFact]
    [Trait("Category", "Integration")]
    public Task PlainPublish_Amqp091Consumer_PreservesTypeAndAppId()
        => AssertRoundTripAsync(delayedPublish: false, RabbitMqConsumerProtocol.Amqp091);

    [ContainerRuntimeFact]
    [Trait("Category", "Integration")]
    public Task PlainPublish_Amqp10Consumer_PreservesTypeAndAppId()
        => AssertRoundTripAsync(delayedPublish: false, RabbitMqConsumerProtocol.Amqp10);

    [ContainerRuntimeFact]
    [Trait("Category", "Integration")]
    public Task DelayedPublish_Amqp10Consumer_PreservesTypeAndAppId()
        => AssertRoundTripAsync(delayedPublish: true, RabbitMqConsumerProtocol.Amqp10);

    [ContainerRuntimeFact]
    [Trait("Category", "Integration")]
    public Task DelayedPublish_Amqp091Consumer_PreservesTypeAndAppId()
        => AssertRoundTripAsync(delayedPublish: true, RabbitMqConsumerProtocol.Amqp091);

    private async Task AssertRoundTripAsync(bool delayedPublish, RabbitMqConsumerProtocol protocol)
    {
        var queueName = RabbitMqTestResources.CreateUniqueName("property-round-trip");
        var topology = RabbitMqTestResources.CreateQuorumQueueTopology(queueName);
        var received = new TaskCompletionSource<RabbitMqMessageContext>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var client = new RabbitMqClient(fixture.CreateConnectionOptions("RabbitMQ.ClientKit.PropertyRoundTrip"));
        await using var subscription = await client.SubscribeAsync<TestMessage>(
            (message, _) =>
            {
                received.TrySetResult(message.Context);
                return Task.FromResult(RabbitMqConsumeResult.Ack);
            },
            new RabbitMqConsumerOptions
            {
                QueueName = queueName,
                ConsumerName = queueName,
                Protocol = protocol,
                Topology = topology
            });

        await client.PublishAsync(
            new TestMessage { Value = "round-trip" },
            new RabbitMqPublishOptions
            {
                QueueName = queueName,
                PublisherConfirms = true,
                Delay = delayedPublish ? TimeSpan.FromMilliseconds(300) : null,
                Properties = new RabbitMqMessageProperties
                {
                    Type = MessageType,
                    AppId = AppId,
                    MessageId = "message-1",
                    CorrelationId = "correlation-1"
                }
            });

        var context = await received.Task.WaitAsync(TimeSpan.FromSeconds(20));

        Assert.Equal(MessageType, context.Type);
        Assert.Equal(AppId, context.AppId);
        Assert.Equal("message-1", context.MessageId);
        Assert.Equal("correlation-1", context.CorrelationId);
    }
}
