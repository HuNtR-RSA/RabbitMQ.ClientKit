using System.Text;
using RabbitMQ.AMQP.Client;
using RabbitMQ.AMQP.Client.Impl;

namespace RabbitMQ.ClientKit.Models;

/// <summary>
/// Maps message properties that have no direct counterpart between AMQP 0-9-1 and AMQP 1.0 using the same
/// conventions RabbitMQ applies when it converts messages between the two protocols:
/// AMQP 0-9-1 <c>type</c> is the AMQP 1.0 message annotation <c>x-basic-type</c>, and AMQP 0-9-1 <c>app_id</c> is the
/// AMQP 1.0 <c>group-id</c>.
/// </summary>
internal static class RabbitMqPropertyMapping
{
    /// <summary>
    /// The AMQP 1.0 message annotation RabbitMQ uses for the AMQP 0-9-1 <c>type</c> property.
    /// </summary>
    internal const string BasicTypeAnnotation = "x-basic-type";

    /// <summary>
    /// Resolves the message type for an AMQP 0-9-1 delivery. A message published over AMQP 1.0 reaches an
    /// AMQP 0-9-1 consumer with its type in the <c>x-basic-type</c> header, not in the <c>type</c> property.
    /// </summary>
    internal static string? ResolveAmqp091Type(string? basicType, IReadOnlyDictionary<string, object?>? headers)
    {
        if (!string.IsNullOrEmpty(basicType))
        {
            return basicType;
        }

        return headers is not null && headers.TryGetValue(BasicTypeAnnotation, out var value)
            ? ToText(value)
            : null;
    }

    /// <summary>
    /// Resolves the message type for an AMQP 1.0 delivery from <c>x-basic-type</c>, falling back to <c>subject</c>.
    /// </summary>
    internal static string? ResolveAmqp10Type(IMessage message)
    {
        var annotationType = ToText(TryGetAnnotation(message, BasicTypeAnnotation));
        return string.IsNullOrEmpty(annotationType)
            ? NullIfEmpty(TryGet(message.Subject))
            : annotationType;
    }

    /// <summary>
    /// Resolves the application identifier for an AMQP 1.0 delivery from <c>group-id</c>.
    /// </summary>
    internal static string? ResolveAmqp10AppId(IMessage message) => NullIfEmpty(TryGet(message.GroupId));

    /// <summary>
    /// Writes the message type to an AMQP 1.0 message as both <c>subject</c> and <c>x-basic-type</c>.
    /// </summary>
    internal static void ApplyType(IMessage message, string type)
    {
        message.Subject(type);
        message.Annotation(BasicTypeAnnotation, type);
    }

    internal static string? ToText(object? value) => value switch
    {
        null => null,
        string text => NullIfEmpty(text),
        byte[] bytes => NullIfEmpty(Encoding.UTF8.GetString(bytes)),
        _ => NullIfEmpty(value.ToString())
    };

    private static object? TryGetAnnotation(IMessage message, string key)
    {
        try
        {
            return message.Annotation(key);
        }
        catch (FieldNotSetException)
        {
            return null;
        }
        catch (KeyNotFoundException)
        {
            return null;
        }
        catch (NullReferenceException)
        {
            return null;
        }
    }

    private static T? TryGet<T>(Func<T> getter)
    {
        try
        {
            return getter();
        }
        catch (FieldNotSetException)
        {
            return default;
        }
        catch (NullReferenceException)
        {
            return default;
        }
    }

    private static string? NullIfEmpty(string? value) => string.IsNullOrEmpty(value) ? null : value;
}
