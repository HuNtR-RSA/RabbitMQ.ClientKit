using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using RabbitMQ.ClientKit.Channel;
using RabbitMQ.ClientKit.Configuration;
using RabbitMQ.ClientKit.Connection;
using RabbitMQ.ClientKit.DynamicConfiguration;
using RabbitMQ.ClientKit.Serialization;

namespace RabbitMQ.ClientKit.Tests;

/// <summary>
/// Malformed configuration must throw (naming the configuration path) instead of the element being silently dropped by
/// <c>Microsoft.Extensions.Configuration.Binder</c>, for static registration and dynamic first load / refresh.
/// </summary>
public sealed class ConfigurationFailFastTests
{
    public static TheoryData<string, string> MalformedScalars => new()
    {
        { "RabbitMq:Producers:0:Publish:DeliverAt", "not-a-timestamp" },
        { "RabbitMq:Producers:0:Publish:Delay", "bogus" },
        { "RabbitMq:Consumers:0:Subscribe:PrefetchCount", "not-a-number" },
        { "RabbitMq:Producers:0:Publish:Topology:Queues:0:Durable", "maybe" },
        { "RabbitMq:NamedConnections:0:Port", "abc" }
    };

    public static TheoryData<string, string> ScalarsForComplexElements => new()
    {
        { "RabbitMq:Producers:0", "invalid-producer" },
        { "RabbitMq:Producers:0:Publish", "x" },
        { "RabbitMq:Consumers:0:Subscribe", "x" },
        { "RabbitMq:NamedConnections:0", "invalid-connection" },
        { "RabbitMq:DefaultConnection", "invalid-connection" },
        { "RabbitMq:Producers:0:Publish:Topology:Queues:0", "invalid-queue" }
    };

    [Theory]
    [MemberData(nameof(MalformedScalars))]
    public void Static_MalformedScalar_ThrowsNamingPath(string key, string value)
    {
        var section = CreateSection(key, value, removeChildrenOfKey: false);

        var exception = Assert.Throws<InvalidOperationException>(() => new ServiceCollection().AddRabbitMqClientKit(section));

        Assert.Contains(key, exception.Message);
    }

    [Theory]
    [MemberData(nameof(ScalarsForComplexElements))]
    public void Static_ScalarForComplexElement_ThrowsNamingPath(string key, string value)
    {
        var section = CreateSection(key, value, removeChildrenOfKey: true);

        var exception = Assert.Throws<InvalidOperationException>(() => new ServiceCollection().AddRabbitMqClientKit(section));

        Assert.Contains(key, exception.Message);
    }

    [Theory]
    [MemberData(nameof(MalformedScalars))]
    public async Task Dynamic_FirstLoadWithMalformedScalar_ThrowsNamingPath(string key, string value)
    {
        var section = CreateSection(key, value, removeChildrenOfKey: false);

        await using var provider = BuildDynamicProvider(section, new RecordingActivator());
        var resolver = provider.GetRequiredService<IRabbitMqDynamicEndpointResolver>();

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(async () => await resolver.GetSnapshotAsync());

        Assert.Contains(key, exception.Message);
    }

    [Theory]
    [MemberData(nameof(ScalarsForComplexElements))]
    public async Task Dynamic_FirstLoadWithScalarForComplexElement_ThrowsNamingPath(string key, string value)
    {
        var section = CreateSection(key, value, removeChildrenOfKey: true);

        await using var provider = BuildDynamicProvider(section, new RecordingActivator());
        var resolver = provider.GetRequiredService<IRabbitMqDynamicEndpointResolver>();

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(async () => await resolver.GetSnapshotAsync());

        Assert.Contains(key, exception.Message);
    }

    [Theory]
    [MemberData(nameof(MalformedScalars))]
    [MemberData(nameof(ScalarsForComplexElements))]
    public async Task Dynamic_RefreshWithMalformedConfiguration_ThrowsAndRetainsMaterialisedClients(string key, string value)
    {
        var root = new ConfigurationBuilder().AddInMemoryCollection(ValidConfiguration()).Build();
        var activator = new RecordingActivator();

        await using var provider = BuildDynamicProvider(root.GetSection("RabbitMq"), activator);
        var resolver = provider.GetRequiredService<IRabbitMqDynamicEndpointResolver>();
        var defaultClient = await resolver.GetClientAsync();
        var billingClient = await resolver.GetClientAsync("billing");
        var lastGood = await resolver.GetSnapshotAsync();
        Assert.Equal(2, activator.CreateCount);

        root[key] = value;

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(async () => await resolver.RefreshAsync());

        Assert.Contains(key, exception.Message);
        Assert.Same(lastGood, await resolver.GetSnapshotAsync());
        Assert.Same(defaultClient, await resolver.GetClientAsync());
        Assert.Same(billingClient, await resolver.GetClientAsync("billing"));
        Assert.Equal(2, activator.CreateCount);
    }

    [Fact]
    public async Task Dynamic_RefreshAfterConfigurationIsFixed_Recovers()
    {
        var root = new ConfigurationBuilder().AddInMemoryCollection(ValidConfiguration()).Build();
        var activator = new RecordingActivator();

        await using var provider = BuildDynamicProvider(root.GetSection("RabbitMq"), activator);
        var resolver = provider.GetRequiredService<IRabbitMqDynamicEndpointResolver>();
        var billingClient = await resolver.GetClientAsync("billing");

        root["RabbitMq:NamedConnections:0:Port"] = "abc";
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await resolver.RefreshAsync());

        root["RabbitMq:NamedConnections:0:Port"] = "5673";
        await resolver.RefreshAsync();

        Assert.NotSame(billingClient, await resolver.GetClientAsync("billing"));
        Assert.Equal(5673, (await resolver.GetSnapshotAsync()).NamedConnections["billing"].Port);
    }

    [Fact]
    public void Static_EmptyScalarForComplexElement_IsLegal()
    {
        var values = ValidConfiguration();
        values["RabbitMq:Consumers:0:Consume"] = string.Empty;
        var section = new ConfigurationBuilder().AddInMemoryCollection(values).Build().GetSection("RabbitMq");

        new ServiceCollection().AddRabbitMqClientKit(section);
    }

    private static IConfigurationSection CreateSection(string key, string value, bool removeChildrenOfKey)
    {
        var values = ValidConfiguration();

        if (removeChildrenOfKey)
        {
            foreach (var existing in values.Keys.Where(k => k.StartsWith(key + ":", StringComparison.Ordinal)).ToArray())
            {
                values.Remove(existing);
            }
        }

        values[key] = value;

        return new ConfigurationBuilder().AddInMemoryCollection(values).Build().GetSection("RabbitMq");
    }

    private static Dictionary<string, string?> ValidConfiguration() => new()
    {
        ["RabbitMq:DefaultConnection:HostName"] = "default-rabbit",
        ["RabbitMq:NamedConnections:0:Name"] = "billing",
        ["RabbitMq:NamedConnections:0:HostName"] = "billing-rabbit",
        ["RabbitMq:Producers:0:Name"] = "orders",
        ["RabbitMq:Producers:0:Publish:QueueName"] = "orders.created",
        ["RabbitMq:Producers:0:Publish:Topology:Queues:0:Name"] = "orders.failed",
        ["RabbitMq:Consumers:0:Name"] = "orders-worker",
        ["RabbitMq:Consumers:0:Subscribe:QueueName"] = "orders.created"
    };

    private static ServiceProvider BuildDynamicProvider(IConfigurationSection section, RecordingActivator activator)
    {
        var services = new ServiceCollection();
        services.AddSingleton<IRabbitMqDynamicClientActivator>(activator);
        services.AddDynamicRabbitMqClientKit(section);

        return services.BuildServiceProvider();
    }

    private sealed class RecordingActivator : IRabbitMqDynamicClientActivator
    {
        public int CreateCount { get; private set; }

        public RabbitMqClient CreateClient(string? connectionName, RabbitMqConnectionOptions connectionOptions)
        {
            CreateCount++;

            var serializer = Substitute.For<IRabbitMqSerializer>();
            serializer.ContentType.Returns("application/json");

            return new RabbitMqClient(
                Substitute.For<IRabbitMqConnectionManager>(),
                serializer,
                Substitute.For<IRabbitMqProducerChannelProvider>(),
                Substitute.For<IRabbitMqConsumerChannelProvider>());
        }
    }
}
