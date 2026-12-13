using System.Collections;
using System.ComponentModel;
using System.Globalization;
using System.Reflection;
using Microsoft.Extensions.Configuration;

namespace RabbitMQ.ClientKit.Configuration;

/// <summary>
/// Marks a <c>string</c> configuration property holding a timestamp that <see cref="RabbitMqConfigurationBinder" />
/// validates (with the full configuration path) while binding.
/// </summary>
[AttributeUsage(AttributeTargets.Property)]
internal sealed class ConfigurationTimestampAttribute : Attribute;

/// <summary>
/// Binds configuration sections and fails fast on malformed collection elements.
/// </summary>
/// <remarks>
/// <para>
/// <see cref="ConfigurationBinder" /> catches and discards exceptions raised while binding the elements of
/// collections (<c>List&lt;T&gt;</c>, arrays and dictionaries) unless <c>ErrorOnUnknownConfiguration</c> is set, which
/// would also reject unknown keys. A malformed element (for example an unparsable <c>DeliverAt</c>) was therefore
/// silently dropped.
/// </para>
/// <para>
/// This binder binds normally, then walks the target type alongside the configuration tree. Every configuration child of
/// a collection section is bound on its own to the element type (and every dictionary key converted), so errors surface
/// as <see cref="InvalidOperationException" /> carrying the configuration path. The check is independent of element
/// counts, so prepopulated defaults and normalised dictionary keys cannot hide a failure. It is intended for startup
/// and refresh only.
/// </para>
/// <para>
/// This file is compiled (as <c>internal</c>) into both RabbitMQ.ClientKit and RabbitMQ.ClientKit.DynamicConfiguration so
/// the packages do not depend on each other's internals. Keep it free of other dependencies from this assembly.
/// </para>
/// </remarks>
internal static class RabbitMqConfigurationBinder
{
    private const BindingFlags InstanceProperties = BindingFlags.Public | BindingFlags.Instance;

    public static T? Get<T>(IConfigurationSection section) where T : class
    {
        ArgumentNullException.ThrowIfNull(section);

        var value = section.Get<T>();

        VerifyValue(section, typeof(T));

        return value;
    }

    /// <summary>
    /// Parses a configured timestamp (for example <c>DeliverAt</c>). Returns <see langword="null" /> for an absent or empty value.
    /// </summary>
    internal static DateTimeOffset? ParseTimestamp(string? value, string? path, string name = "timestamp")
    {
        if (string.IsNullOrEmpty(value))
        {
            return null;
        }

        if (DateTimeOffset.TryParse(value, CultureInfo.InvariantCulture, DateTimeStyles.None, out var timestamp))
        {
            return timestamp;
        }

        throw new InvalidOperationException(path is null
            ? $"The RabbitMQ {name} value '{value}' is not a valid timestamp."
            : $"The RabbitMQ {name} value '{value}' at '{path}' is not a valid timestamp.");
    }

    private static void VerifyObject(IConfigurationSection section, Type type)
    {
        foreach (var property in type.GetProperties(InstanceProperties))
        {
            if (!property.CanRead || property.GetIndexParameters().Length > 0)
            {
                continue;
            }

            var child = section.GetSection(property.Name);

            if (!child.Exists())
            {
                continue;
            }

            if (property.IsDefined(typeof(ConfigurationTimestampAttribute), inherit: true))
            {
                ParseTimestamp(child.Value, child.Path, property.Name);
            }

            VerifyValue(child, property.PropertyType);
        }
    }

    private static void VerifyValue(IConfigurationSection section, Type type)
    {
        type = Nullable.GetUnderlyingType(type) ?? type;

        if (type == typeof(string) || type.IsPrimitive || type.IsEnum || !(type.IsClass || type.IsInterface))
        {
            return;
        }

        RejectScalarForComplexType(section, type);

        if (TryGetDictionaryTypes(type, out var keyType, out var valueType))
        {
            VerifyDictionary(section, keyType, valueType);
        }
        else if (typeof(IEnumerable).IsAssignableFrom(type))
        {
            VerifyCollection(section, GetElementType(type));
        }
        else
        {
            VerifyObject(section, type);
        }
    }

    /// <summary>
    /// <c>child.Get(type)</c> returns <see langword="null" /> without throwing when a complex type receives a scalar, which
    /// would silently drop the element. Empty values stay legal, as do types that convert from a string
    /// (<see cref="TypeConverter" />), <see cref="object" /> and <c>byte[]</c> (base64).
    /// </summary>
    private static void RejectScalarForComplexType(IConfigurationSection section, Type type)
    {
        if (string.IsNullOrEmpty(section.Value)
            || type == typeof(object)
            || type == typeof(byte[])
            || TypeDescriptor.GetConverter(type).CanConvertFrom(typeof(string)))
        {
            return;
        }

        throw new InvalidOperationException(
            $"Configuration value at '{section.Path}' is a scalar but the target type '{type}' requires a section with child values.");
    }

    private static void VerifyCollection(IConfigurationSection section, Type? elementType)
    {
        if (elementType is null)
        {
            return;
        }

        foreach (var child in section.GetChildren())
        {
            BindChild(child, elementType);
            VerifyValue(child, elementType);
        }
    }

    private static void VerifyDictionary(IConfigurationSection section, Type keyType, Type valueType)
    {
        foreach (var child in section.GetChildren())
        {
            ConvertKey(child, keyType);
            BindChild(child, valueType);
            VerifyValue(child, valueType);
        }
    }

    private static void BindChild(IConfigurationSection child, Type type)
    {
        try
        {
            child.Get(type);
        }
        catch (Exception ex) when (ex is not InvalidOperationException)
        {
            throw new InvalidOperationException(
                $"Failed to bind configuration value at '{child.Path}' to type '{type}'.", ex);
        }
    }

    private static void ConvertKey(IConfigurationSection child, Type keyType)
    {
        keyType = Nullable.GetUnderlyingType(keyType) ?? keyType;

        if (keyType == typeof(string) || keyType == typeof(object))
        {
            return;
        }

        try
        {
            var converter = TypeDescriptor.GetConverter(keyType);

            if (!converter.CanConvertFrom(typeof(string)))
            {
                throw new NotSupportedException(
                    $"Dictionary key type '{keyType}' cannot be converted from string.");
            }

            converter.ConvertFromInvariantString(child.Key);
        }
        catch (Exception ex)
        {
            throw new InvalidOperationException(
                $"Failed to convert configuration key '{child.Key}' at '{child.Path}' to type '{keyType}'.", ex);
        }
    }

    private static bool TryGetDictionaryTypes(Type type, out Type keyType, out Type valueType)
    {
        foreach (var candidate in EnumerateInterfaces(type))
        {
            if (candidate.IsGenericType
                && (candidate.GetGenericTypeDefinition() == typeof(IDictionary<,>)
                    || candidate.GetGenericTypeDefinition() == typeof(IReadOnlyDictionary<,>)))
            {
                var arguments = candidate.GetGenericArguments();
                keyType = arguments[0];
                valueType = arguments[1];
                return true;
            }
        }

        if (typeof(IDictionary).IsAssignableFrom(type))
        {
            keyType = typeof(string);
            valueType = typeof(object);
            return true;
        }

        keyType = valueType = typeof(object);
        return false;
    }

    private static Type? GetElementType(Type type)
    {
        if (type.IsArray)
        {
            return type.GetElementType();
        }

        foreach (var candidate in EnumerateInterfaces(type))
        {
            if (candidate.IsGenericType && candidate.GetGenericTypeDefinition() == typeof(IEnumerable<>))
            {
                return candidate.GetGenericArguments()[0];
            }
        }

        return null;
    }

    private static IEnumerable<Type> EnumerateInterfaces(Type type)
    {
        if (type.IsInterface)
        {
            yield return type;
        }

        foreach (var candidate in type.GetInterfaces())
        {
            yield return candidate;
        }
    }
}
