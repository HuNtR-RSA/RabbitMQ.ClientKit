using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using RabbitMQ.ClientKit.Channel;
using RabbitMQ.ClientKit.ChannelPooling;
using RabbitMQ.ClientKit.Configuration;
using RabbitMQ.ClientKit.Connection;
using RabbitMQ.ClientKit.Consuming;
using RabbitMQ.ClientKit.DynamicConfiguration;
using RabbitMQ.ClientKit.Publishing;
using RabbitMQ.ClientKit.Serialization;

namespace RabbitMQ.ClientKit.Tests;

public sealed class ServiceCollectionExtensionsTests
{
    [Fact]
    public async Task AddRabbitMqClient_RegistersCoreServices()
    {
        var services = new ServiceCollection();

        services.AddRabbitMqClient(new RabbitMqConnectionOptions
        {
            HostName = "localhost",
            ClientProvidedName = "orders-api"
        });

        await using var provider = services.BuildServiceProvider();

        var connectionOptions = provider.GetRequiredService<RabbitMqConnectionOptions>();
        var serializer = provider.GetRequiredService<IRabbitMqSerializer>();
        var connectionManager = provider.GetRequiredService<IRabbitMqConnectionManager>();
        var producerChannelProvider = provider.GetRequiredService<IRabbitMqProducerChannelProvider>();
        var consumerChannelProvider = provider.GetRequiredService<IRabbitMqConsumerChannelProvider>();
        var publisher = provider.GetRequiredService<RabbitMqPublisher>();
        var consumer = provider.GetRequiredService<RabbitMqConsumer>();
        var client = provider.GetRequiredService<RabbitMqClient>();

        Assert.Equal("localhost", connectionOptions.HostName);
        Assert.Equal("orders-api", connectionOptions.ClientProvidedName);
        Assert.IsType<JsonRabbitMqSerializer>(serializer);
        Assert.IsType<RabbitMqConnectionManager>(connectionManager);
        Assert.IsType<TransientProducerChannelProvider>(producerChannelProvider);
        Assert.IsType<TransientConsumerChannelProvider>(consumerChannelProvider);
        Assert.NotNull(publisher);
        Assert.NotNull(consumer);
        Assert.NotNull(client);
    }

    [Fact]
    public async Task AddPooledRabbitMqClient_RegistersPoolingServices()
    {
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
            });

        await using var provider = services.BuildServiceProvider();

        var connectionOptions = provider.GetRequiredService<RabbitMqConnectionOptions>();
        var poolingOptions = provider.GetRequiredService<RabbitMqChannelPoolingOptions>();
        var producerChannelProvider = provider.GetRequiredService<IRabbitMqProducerChannelProvider>();
        var consumerChannelProvider = provider.GetRequiredService<IRabbitMqConsumerChannelProvider>();
        var client = provider.GetRequiredService<RabbitMqClient>();

        Assert.Equal("localhost", connectionOptions.HostName);
        Assert.Equal("payments-api", connectionOptions.ClientProvidedName);
        Assert.Equal(16, poolingOptions.ProducerPoolSize);
        Assert.IsType<PooledProducerChannelProvider>(producerChannelProvider);
        Assert.IsType<ReusableConsumerChannelProvider>(consumerChannelProvider);
        Assert.NotNull(client);
    }

    [Fact]
    public async Task AddNamedRabbitMqClient_RegistersKeyedCoreServices()
    {
        var services = new ServiceCollection();

        services.AddNamedRabbitMqClient(
            "orders",
            new RabbitMqConnectionOptions
            {
                HostName = "orders-rabbit",
                ClientProvidedName = "orders-api"
            });

        await using var provider = services.BuildServiceProvider();

        var connectionOptions = provider.GetRequiredKeyedService<RabbitMqConnectionOptions>("orders");
        var serializer = provider.GetRequiredKeyedService<IRabbitMqSerializer>("orders");
        var connectionManager = provider.GetRequiredKeyedService<IRabbitMqConnectionManager>("orders");
        var producerChannelProvider = provider.GetRequiredKeyedService<IRabbitMqProducerChannelProvider>("orders");
        var consumerChannelProvider = provider.GetRequiredKeyedService<IRabbitMqConsumerChannelProvider>("orders");
        var publisher = provider.GetRequiredKeyedService<RabbitMqPublisher>("orders");
        var consumer = provider.GetRequiredKeyedService<RabbitMqConsumer>("orders");
        var client = provider.GetRequiredKeyedService<RabbitMqClient>("orders");

        Assert.Equal("orders-rabbit", connectionOptions.HostName);
        Assert.Equal("orders-api", connectionOptions.ClientProvidedName);
        Assert.IsType<JsonRabbitMqSerializer>(serializer);
        Assert.IsType<RabbitMqConnectionManager>(connectionManager);
        Assert.IsType<TransientProducerChannelProvider>(producerChannelProvider);
        Assert.IsType<TransientConsumerChannelProvider>(consumerChannelProvider);
        Assert.NotNull(publisher);
        Assert.NotNull(consumer);
        Assert.NotNull(client);
    }

    [Fact]
    public async Task AddNamedPooledRabbitMqClient_RegistersKeyedPoolingServices()
    {
        var services = new ServiceCollection();

        services.AddNamedPooledRabbitMqClient(
            "payments",
            new RabbitMqConnectionOptions
            {
                HostName = "payments-rabbit",
                ClientProvidedName = "payments-api"
            },
            new RabbitMqChannelPoolingOptions
            {
                ProducerPoolSize = 16
            });

        await using var provider = services.BuildServiceProvider();

        var connectionOptions = provider.GetRequiredKeyedService<RabbitMqConnectionOptions>("payments");
        var poolingOptions = provider.GetRequiredKeyedService<RabbitMqChannelPoolingOptions>("payments");
        var producerChannelProvider = provider.GetRequiredKeyedService<IRabbitMqProducerChannelProvider>("payments");
        var consumerChannelProvider = provider.GetRequiredKeyedService<IRabbitMqConsumerChannelProvider>("payments");
        var client = provider.GetRequiredKeyedService<RabbitMqClient>("payments");

        Assert.Equal("payments-rabbit", connectionOptions.HostName);
        Assert.Equal("payments-api", connectionOptions.ClientProvidedName);
        Assert.Equal(16, poolingOptions.ProducerPoolSize);
        Assert.IsType<PooledProducerChannelProvider>(producerChannelProvider);
        Assert.IsType<ReusableConsumerChannelProvider>(consumerChannelProvider);
        Assert.NotNull(client);
    }

    [Fact]
    public async Task AddRabbitMqClient_WithLoggerFactory_PropagatesLoggerToConsumers()
    {
        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddRabbitMqClient(new RabbitMqConnectionOptions { HostName = "localhost" });

        await using var provider = services.BuildServiceProvider();

        Assert.NotNull(provider.GetRequiredService<RabbitMqConsumer>().Logger);
        Assert.NotNull(provider.GetRequiredService<RabbitMqClient>().Consumer.Logger);
    }

    [Fact]
    public async Task AddRabbitMqClient_WithoutLoggerFactory_LeavesLoggerNull()
    {
        var services = new ServiceCollection();
        services.AddRabbitMqClient(new RabbitMqConnectionOptions { HostName = "localhost" });

        await using var provider = services.BuildServiceProvider();

        Assert.Null(provider.GetRequiredService<RabbitMqConsumer>().Logger);
        Assert.Null(provider.GetRequiredService<RabbitMqClient>().Consumer.Logger);
    }

    [Fact]
    public async Task AddNamedRabbitMqClient_WithLoggerFactory_PropagatesLoggerToConsumers()
    {
        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddNamedRabbitMqClient("orders", new RabbitMqConnectionOptions { HostName = "localhost" });

        await using var provider = services.BuildServiceProvider();

        Assert.NotNull(provider.GetRequiredKeyedService<RabbitMqConsumer>("orders").Logger);
        Assert.NotNull(provider.GetRequiredKeyedService<RabbitMqClient>("orders").Consumer.Logger);
    }

    [Fact]
    public async Task AddPooledRabbitMqClient_WithLoggerFactory_PropagatesLoggerToConsumers()
    {
        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddPooledRabbitMqClient(new RabbitMqConnectionOptions { HostName = "localhost" });

        await using var provider = services.BuildServiceProvider();

        Assert.NotNull(provider.GetRequiredService<RabbitMqConsumer>().Logger);
        Assert.NotNull(provider.GetRequiredService<RabbitMqClient>().Consumer.Logger);
    }

    [Fact]
    public async Task AddNamedPooledRabbitMqClient_WithLoggerFactory_PropagatesLoggerToConsumers()
    {
        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddNamedPooledRabbitMqClient("payments", new RabbitMqConnectionOptions { HostName = "localhost" });

        await using var provider = services.BuildServiceProvider();

        Assert.NotNull(provider.GetRequiredKeyedService<RabbitMqConsumer>("payments").Logger);
        Assert.NotNull(provider.GetRequiredKeyedService<RabbitMqClient>("payments").Consumer.Logger);
    }

    [Fact]
    public async Task AddNamedPooledRabbitMqClient_WithoutLoggerFactory_LeavesLoggerNull()
    {
        var services = new ServiceCollection();
        services.AddNamedPooledRabbitMqClient("payments", new RabbitMqConnectionOptions { HostName = "localhost" });

        await using var provider = services.BuildServiceProvider();

        Assert.Null(provider.GetRequiredKeyedService<RabbitMqConsumer>("payments").Logger);
        Assert.Null(provider.GetRequiredKeyedService<RabbitMqClient>("payments").Consumer.Logger);
    }

    [Fact]
    public async Task AddDynamicRabbitMqClientKit_WithLoggerFactory_PropagatesLoggerToCreatedClients()
    {
        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddDynamicRabbitMqClientKit(_ => Substitute.For<IRabbitMqDynamicConfigurationSource>());

        await using var provider = services.BuildServiceProvider();
        await using var client = provider.GetRequiredService<IRabbitMqDynamicClientActivator>()
            .CreateClient("main", new RabbitMqConnectionOptions { HostName = "localhost" });

        Assert.NotNull(client.Consumer.Logger);
    }

    [Fact]
    public async Task AddDynamicRabbitMqClientKit_WithoutLoggerFactory_CreatesClientsWithoutLogger()
    {
        var services = new ServiceCollection();
        services.AddDynamicRabbitMqClientKit(_ => Substitute.For<IRabbitMqDynamicConfigurationSource>());

        await using var provider = services.BuildServiceProvider();
        await using var client = provider.GetRequiredService<IRabbitMqDynamicClientActivator>()
            .CreateClient("main", new RabbitMqConnectionOptions { HostName = "localhost" });

        Assert.Null(client.Consumer.Logger);
    }

    [Fact]
    public void PublicConstructors_FromEarlierVersions_StillExist()
    {
        Assert.NotNull(typeof(RabbitMqConsumer).GetConstructor(
            [typeof(IRabbitMqConsumerChannelProvider), typeof(IRabbitMqSerializer), typeof(IRabbitMqAmqp10ConnectionManager)]));
        Assert.NotNull(typeof(RabbitMqClient).GetConstructor([typeof(RabbitMqConnectionOptions), typeof(IRabbitMqSerializer)]));
        Assert.NotNull(typeof(RabbitMqClient).GetConstructor(
        [
            typeof(IRabbitMqConnectionManager), typeof(IRabbitMqSerializer), typeof(IRabbitMqProducerChannelProvider),
            typeof(IRabbitMqConsumerChannelProvider), typeof(bool), typeof(IRabbitMqAmqp10ConnectionManager)
        ]));
    }

    [Fact]
    public async Task AddNamedRabbitMqClient_AllowsMultipleIndependentRegistrations()
    {
        var services = new ServiceCollection();

        services.AddNamedRabbitMqClient(
            "orders",
            new RabbitMqConnectionOptions
            {
                HostName = "orders-rabbit",
                ClientProvidedName = "orders-api"
            });
        services.AddNamedRabbitMqClient(
            "billing",
            new RabbitMqConnectionOptions
            {
                HostName = "billing-rabbit",
                ClientProvidedName = "billing-api"
            });

        await using var provider = services.BuildServiceProvider();

        var ordersOptions = provider.GetRequiredKeyedService<RabbitMqConnectionOptions>("orders");
        var billingOptions = provider.GetRequiredKeyedService<RabbitMqConnectionOptions>("billing");
        var ordersClient = provider.GetRequiredKeyedService<RabbitMqClient>("orders");
        var billingClient = provider.GetRequiredKeyedService<RabbitMqClient>("billing");

        Assert.Equal("orders-rabbit", ordersOptions.HostName);
        Assert.Equal("billing-rabbit", billingOptions.HostName);
        Assert.NotSame(ordersOptions, billingOptions);
        Assert.NotSame(ordersClient, billingClient);
    }

    [Fact]
    public async Task AddRabbitMqClientKit_BindsConnectionsAndConfiguredEndpoints()
    {
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["RabbitMq:DefaultConnection:HostName"] = "default-rabbit",
                ["RabbitMq:DefaultConnection:ClientProvidedName"] = "default-api",
                ["RabbitMq:NamedConnections:0:Name"] = "billing",
                ["RabbitMq:NamedConnections:0:HostName"] = "billing-rabbit",
                ["RabbitMq:NamedConnections:0:ClientProvidedName"] = "billing-api",
                ["RabbitMq:Producers:0:Name"] = "orders-created",
                ["RabbitMq:Producers:0:Publish:QueueName"] = "orders.created",
                ["RabbitMq:Producers:0:Publish:PublisherConfirms"] = "true",
                ["RabbitMq:Producers:0:Publish:ConfirmTimeout"] = "00:00:15",
                ["RabbitMq:Producers:0:Publish:Delay"] = "00:00:05",
                ["RabbitMq:Producers:0:Publish:ThrowOnUnroutable"] = "true",
                ["RabbitMq:Producers:0:Publish:Topology:Queues:0:Name"] = "orders.failed",
                ["RabbitMq:Producers:0:Publish:Topology:Queues:1:Name"] = "orders.invalid",
                ["RabbitMq:Producers:1:Name"] = "billing-charged",
                ["RabbitMq:Producers:1:ConnectionName"] = "billing",
                ["RabbitMq:Producers:1:Publish:ExchangeName"] = "billing",
                ["RabbitMq:Producers:1:Publish:RoutingKey"] = "charged",
                ["RabbitMq:Consumers:0:Name"] = "orders-worker",
                ["RabbitMq:Consumers:0:Subscribe:QueueName"] = "orders.created",
                ["RabbitMq:Consumers:0:Subscribe:MaxRequeueAttempts"] = "5",
                ["RabbitMq:Consumers:0:Subscribe:RequeueWarningThreshold"] = "20",
                ["RabbitMq:Consumers:1:Name"] = "billing-worker",
                ["RabbitMq:Consumers:1:ConnectionName"] = "billing",
                ["RabbitMq:Consumers:1:Subscribe:QueueName"] = "billing.charged",
                ["RabbitMq:Consumers:1:Subscribe:ConsumerName"] = "billing-worker-channel"
            })
            .Build();

        var services = new ServiceCollection();
        services.AddRabbitMqClientKit(configuration.GetSection("RabbitMq"));

        await using var provider = services.BuildServiceProvider();

        var registry = provider.GetRequiredService<IRabbitMqConfigurationRegistry>();
        var resolver = provider.GetRequiredService<IRabbitMqEndpointResolver>();
        var defaultClient = provider.GetRequiredService<RabbitMqClient>();
        var billingClient = provider.GetRequiredKeyedService<RabbitMqClient>("billing");

        var defaultProducer = resolver.GetRequiredProducer("orders-created");
        var billingProducer = resolver.GetRequiredProducer("billing-charged");
        var defaultConsumer = resolver.GetRequiredConsumer("orders-worker");
        var billingConsumer = resolver.GetRequiredConsumer("billing-worker");

        Assert.Equal("orders.created", registry.GetRequiredProducer("orders-created").Options.QueueName);
        Assert.True(registry.GetRequiredProducer("orders-created").Options.PublisherConfirms);
        Assert.Equal(TimeSpan.FromSeconds(15), registry.GetRequiredProducer("orders-created").Options.ConfirmTimeout);
        Assert.Equal(TimeSpan.FromSeconds(5), registry.GetRequiredProducer("orders-created").Options.Delay);
        Assert.Equal(2, registry.GetRequiredProducer("orders-created").Options.Topology?.Queues.Count);
        Assert.True(registry.GetRequiredProducer("orders-created").Options.ThrowOnUnroutable);
        Assert.Equal(5, registry.GetRequiredConsumer("orders-worker").Options.MaxRequeueAttempts);
        Assert.Equal(20, registry.GetRequiredConsumer("orders-worker").Options.RequeueWarningThreshold);
        Assert.Equal("billing", registry.GetRequiredProducer("billing-charged").ConnectionName);
        Assert.Equal("billing-worker-channel", registry.GetRequiredConsumer("billing-worker").Options.ConsumerName);
        Assert.Same(defaultClient, defaultProducer.Client);
        Assert.Same(billingClient, billingProducer.Client);
        Assert.Same(provider.GetRequiredService<RabbitMqPublisher>(), defaultProducer.Publisher);
        Assert.Same(provider.GetRequiredKeyedService<RabbitMqPublisher>("billing"), billingProducer.Publisher);
        Assert.Same(provider.GetRequiredService<RabbitMqConsumer>(), defaultConsumer.Consumer);
        Assert.Same(provider.GetRequiredKeyedService<RabbitMqConsumer>("billing"), billingConsumer.Consumer);
    }

    [Theory]
    [InlineData("2035-06-07T08:09:10.123Z", 0)]
    [InlineData("2035-06-07T08:09:10.123+02:00", 2)]
    [InlineData("2035-06-07T08:09:10.123-05:30", -5)]
    public void AddRabbitMqClientKit_BindsDeliverAtWithZOrOffset_WithoutDelay(string value, int offsetHours)
    {
        var services = new ServiceCollection();
        services.AddRabbitMqClientKit(CreateDeliverAtConfiguration(value).GetSection("RabbitMq"));
        using var provider = services.BuildServiceProvider();

        var options = provider.GetRequiredService<IRabbitMqConfigurationRegistry>()
            .GetRequiredProducer("scheduled").Options;

        var expected = DateTimeOffset.Parse(value, System.Globalization.CultureInfo.InvariantCulture);
        Assert.Equal(expected, options.DeliverAt);
        Assert.Equal(expected.Offset, options.DeliverAt!.Value.Offset);
        Assert.Equal(offsetHours, (int)options.DeliverAt.Value.Offset.TotalHours);
        Assert.Null(options.Delay);
    }

    [Fact]
    public void AddRabbitMqClientKit_MalformedDeliverAt_FailsBindingInsteadOfBeingIgnored()
    {
        var configuration = CreateDeliverAtConfiguration("not-a-timestamp");
        var services = new ServiceCollection();

        var ex = Assert.ThrowsAny<Exception>(() =>
        {
            services.AddRabbitMqClientKit(configuration.GetSection("RabbitMq"));
            using var provider = services.BuildServiceProvider();
            provider.GetRequiredService<IRabbitMqConfigurationRegistry>()
                .GetRequiredProducer("scheduled");
        });

        Assert.Contains("not-a-timestamp", ex.ToString());
    }

    private static IConfigurationRoot CreateDeliverAtConfiguration(string deliverAt)
        => new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["RabbitMq:DefaultConnection:HostName"] = "default-rabbit",
                ["RabbitMq:Producers:0:Name"] = "scheduled",
                ["RabbitMq:Producers:0:Publish:QueueName"] = "orders.scheduled",
                ["RabbitMq:Producers:0:Publish:DeliverAt"] = deliverAt
            })
            .Build();

    [Fact]
    public void AddRabbitMqClientKit_RejectsUnknownConnectionReferences()
    {
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["RabbitMq:DefaultConnection:HostName"] = "default-rabbit",
                ["RabbitMq:Producers:0:Name"] = "orders-created",
                ["RabbitMq:Producers:0:ConnectionName"] = "missing",
                ["RabbitMq:Producers:0:Publish:QueueName"] = "orders.created"
            })
            .Build();

        var services = new ServiceCollection();

        var exception = Assert.Throws<InvalidOperationException>(() =>
            services.AddRabbitMqClientKit(configuration.GetSection("RabbitMq")));

        Assert.Contains("missing", exception.Message);
    }

}
