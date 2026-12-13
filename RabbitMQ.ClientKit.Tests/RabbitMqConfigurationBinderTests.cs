using Microsoft.Extensions.Configuration;
using RabbitMQ.ClientKit.Configuration;

namespace RabbitMQ.ClientKit.Tests;

public sealed class RabbitMqConfigurationBinderTests
{
    [Fact]
    public void Get_ValidConfiguration_BindsAllShapes()
    {
        var model = Bind(new()
        {
            ["Root:Array:0"] = "1",
            ["Root:Nested:0:0"] = "2",
            ["Root:Items:0:Count"] = "3",
            ["Root:Lookup:a:0"] = "4",
            ["Root:Objects:a:Count"] = "5",
            ["Root:Typed:0"] = "6"
        });

        Assert.NotNull(model);
        Assert.Equal([1], model.Array);
        Assert.Equal(2, model.Nested[0][0]);
        Assert.Equal(3, model.Items.Last().Count);
        Assert.Equal(4, model.Lookup["a"][0]);
        Assert.Equal(5, model.Objects["a"].Count);
        Assert.Equal(6, model.Typed[0]);
    }

    [Theory]
    [InlineData("Root:Array:0", "Root:Array:0")]
    [InlineData("Root:Nested:0:0", "Root:Nested:0:0")]
    [InlineData("Root:Items:0:Count", "Root:Items:0:Count")]
    [InlineData("Root:Lookup:a:0", "Root:Lookup:a:0")]
    [InlineData("Root:Objects:a:Count", "Root:Objects:a:Count")]
    [InlineData("Root:Typed:0", "Root:Typed:0")]
    [InlineData("Root:Keyed:abc", "Root:Keyed:abc")]
    public void Get_MalformedValueInUnsupportedShape_ThrowsNamingPath(string key, string expectedPath)
    {
        var exception = Assert.Throws<InvalidOperationException>(() => Bind(new()
        {
            [key] = key.EndsWith(":abc", StringComparison.Ordinal) ? "text" : "not-a-number"
        }));

        Assert.Contains(expectedPath, exception.Message);
    }

    [Fact]
    public void Get_PrepopulatedListWithMalformedElement_Throws()
    {
        // The prepopulated default makes the element count match, so a count comparison would not notice.
        var exception = Assert.Throws<InvalidOperationException>(() => Bind(new()
        {
            ["Root:Prepopulated:0:Count"] = "not-a-number"
        }));

        Assert.Contains("Root:Prepopulated:0:Count", exception.Message);
    }

    [Fact]
    public void Get_ValidPrepopulatedList_DoesNotThrow()
    {
        var model = Bind(new() { ["Root:Prepopulated:0:Count"] = "7" });

        Assert.NotNull(model);
    }

    [Fact]
    public void Get_NormalizedDictionaryKeys_DoNotThrow()
    {
        // "1" and "01" both convert to the int key 1, so the bound dictionary has fewer entries than the section has children.
        var model = Bind(new()
        {
            ["Root:Keyed:1"] = "a",
            ["Root:Keyed:01"] = "b"
        });

        Assert.NotNull(model);
        Assert.Single(model.Keyed);
    }

    [Fact]
    public void Get_DictionaryKeyTypeWithoutStringConversion_ThrowsNamingPath()
    {
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { ["Root:Map:a"] = "x" })
            .Build();

        var exception = Assert.Throws<InvalidOperationException>(
            () => RabbitMqConfigurationBinder.Get<UnbindableKeyModel>(configuration.GetSection("Root")));

        Assert.Contains("Root:Map:a", exception.Message);
    }

    [Theory]
    [InlineData("Root:Single")]
    [InlineData("Root:Items:0")]
    [InlineData("Root:Nested:0")]
    [InlineData("Root:Lookup:a")]
    [InlineData("Root:Objects:a")]
    [InlineData("Root:Array")]
    [InlineData("Root:Items")]
    [InlineData("Root:Typed")]
    public void Get_NonEmptyScalarForComplexType_ThrowsNamingPath(string key)
    {
        var exception = Assert.Throws<InvalidOperationException>(() => Bind(new() { [key] = "scalar" }));

        Assert.Contains(key, exception.Message);
    }

    [Fact]
    public void Get_NonEmptyScalarAtTheRoot_Throws()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { ["Root"] = "scalar" }).Build();

        var exception = Assert.Throws<InvalidOperationException>(() => RabbitMqConfigurationBinder.Get<Model>(configuration.GetSection("Root")));

        Assert.Contains("Root", exception.Message);
    }

    [Fact]
    public void Get_ScalarFriendlyTypes_AreExempt()
    {
        var model = Bind(new()
        {
            ["Root:Anything"] = "text",
            ["Root:Blob"] = Convert.ToBase64String([1, 2, 3]),
            ["Root:Endpoint"] = "https://example.com/",
            ["Root:Args:key"] = "value",
            ["Root:Args:nested:inner"] = "value"
        });

        Assert.NotNull(model);
        Assert.Equal("text", model.Anything);
        Assert.Equal([1, 2, 3], model.Blob);
        Assert.Equal("https://example.com/", model.Endpoint?.ToString());
    }

    [Fact]
    public void Get_EmptyScalarForComplexType_IsLegal()
    {
        var model = Bind(new() { ["Root:Single"] = string.Empty, ["Root:Items"] = string.Empty });

        Assert.NotNull(model);
    }

    [Fact]
    public void Get_MalformedTimestamp_ThrowsNamingFullPath()
    {
        var exception = Assert.Throws<InvalidOperationException>(() => Bind(new() { ["Root:Single:At"] = "not-a-timestamp" }));

        Assert.Contains("Root:Single:At", exception.Message);
        Assert.Contains("not-a-timestamp", exception.Message);
    }

    [Fact]
    public void Get_ValidTimestamp_DoesNotThrow()
    {
        var model = Bind(new() { ["Root:Single:At"] = "2035-06-07T08:09:10+02:00" });

        Assert.Equal("2035-06-07T08:09:10+02:00", model?.Single?.At);
    }

    [Fact]
    public void Get_MissingSection_ReturnsNull()
    {
        var configuration = new ConfigurationBuilder().Build();

        Assert.Null(RabbitMqConfigurationBinder.Get<Model>(configuration.GetSection("Root")));
    }

    private static Model? Bind(Dictionary<string, string?> values)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(values).Build();

        return RabbitMqConfigurationBinder.Get<Model>(configuration.GetSection("Root"));
    }

    private sealed class Model
    {
        public int[] Array { get; set; } = [];

        public List<List<int>> Nested { get; set; } = [];

        public List<Item> Items { get; set; } = [];

        public Dictionary<string, List<int>> Lookup { get; set; } = [];

        public Dictionary<string, Item> Objects { get; set; } = [];

        public IntList Typed { get; set; } = [];

        public Dictionary<int, string> Keyed { get; set; } = [];

        public List<Item> Prepopulated { get; } = [new Item()];

        public Item? Single { get; set; }

        public object? Anything { get; set; }

        public byte[]? Blob { get; set; }

        public Uri? Endpoint { get; set; }

        public Dictionary<string, object?>? Args { get; set; }
    }

    private sealed class Item
    {
        public int Count { get; set; }

        [ConfigurationTimestamp]
        public string? At { get; set; }
    }

    private sealed class IntList : List<int>;

    private sealed class UnbindableKey;

    private sealed class UnbindableKeyModel
    {
        public Dictionary<UnbindableKey, string> Map { get; set; } = [];
    }
}
