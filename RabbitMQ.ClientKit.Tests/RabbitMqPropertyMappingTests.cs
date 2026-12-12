using System.Text;
using RabbitMQ.AMQP.Client;
using RabbitMQ.AMQP.Client.Impl;
using RabbitMQ.ClientKit.Models;

namespace RabbitMQ.ClientKit.Tests;

public sealed class RabbitMqPropertyMappingTests
{
    [Fact]
    public void ResolveAmqp091Type_PrefersTypeProperty()
    {
        var headers = new Dictionary<string, object?> { ["x-basic-type"] = "from-header" };

        Assert.Equal("from-property", RabbitMqPropertyMapping.ResolveAmqp091Type("from-property", headers));
    }

    [Fact]
    public void ResolveAmqp091Type_FallsBackToBasicTypeHeaderAsBytes()
    {
        var headers = new Dictionary<string, object?> { ["x-basic-type"] = Encoding.UTF8.GetBytes("order.created") };

        Assert.Equal("order.created", RabbitMqPropertyMapping.ResolveAmqp091Type(null, headers));
    }

    [Fact]
    public void ResolveAmqp091Type_FallsBackToBasicTypeHeaderAsString()
    {
        var headers = new Dictionary<string, object?> { ["x-basic-type"] = "order.created" };

        Assert.Equal("order.created", RabbitMqPropertyMapping.ResolveAmqp091Type(string.Empty, headers));
    }

    [Fact]
    public void ResolveAmqp091Type_WithoutTypeOrHeader_ReturnsNull()
    {
        Assert.Null(RabbitMqPropertyMapping.ResolveAmqp091Type(null, null));
        Assert.Null(RabbitMqPropertyMapping.ResolveAmqp091Type(null, new Dictionary<string, object?>()));
    }

    [Fact]
    public void ApplyType_WritesSubjectAndBasicTypeAnnotation()
    {
        var message = new AmqpMessage(new byte[] { 1 });

        RabbitMqPropertyMapping.ApplyType(message, "order.created");

        Assert.Equal("order.created", message.Subject());
        Assert.Equal("order.created", message.Annotation("x-basic-type"));
        Assert.Equal("order.created", RabbitMqPropertyMapping.ResolveAmqp10Type(message));
    }

    [Fact]
    public void ResolveAmqp10Type_FallsBackToSubject()
    {
        var message = new AmqpMessage(new byte[] { 1 });
        message.Subject("legacy-type");

        Assert.Equal("legacy-type", RabbitMqPropertyMapping.ResolveAmqp10Type(message));
    }

    [Fact]
    public void ResolveAmqp10Type_WithoutTypeInformation_ReturnsNull()
    {
        var message = new AmqpMessage(new byte[] { 1 });

        Assert.Null(RabbitMqPropertyMapping.ResolveAmqp10Type(message));
    }

    [Fact]
    public void ResolveAmqp10AppId_ReadsGroupId()
    {
        var message = new AmqpMessage(new byte[] { 1 });
        message.GroupId("orders-service");

        Assert.Equal("orders-service", RabbitMqPropertyMapping.ResolveAmqp10AppId(message));
    }

    [Fact]
    public void ResolveAmqp10AppId_WithoutGroupId_ReturnsNull()
    {
        var message = new AmqpMessage(new byte[] { 1 });

        Assert.Null(RabbitMqPropertyMapping.ResolveAmqp10AppId(message));
    }
}
