// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using Kuestenlogik.Bowire.Models;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// A message type as the fields of a form (#105), built from the JSON type
/// info it is read with: the names are the ones the JSON carries, after the
/// host's naming policy, and a field the type requires is marked so.
/// </summary>
/// <remarks>
/// The same type info reads the message, so what the form sends is what the
/// type accepts; nothing here uses reflection beyond what the type info has
/// already done. Nested types become nested messages down to
/// <see cref="MaxDepth"/>, and a type that contains itself stops there.
/// </remarks>
internal static class MessageForm
{
    /// <summary>How deep nested messages are described; below that a field is plain JSON.</summary>
    internal const int MaxDepth = 4;

    /// <summary>The form of <paramref name="info"/>, named after its type.</summary>
    internal static BowireMessageInfo Of(JsonTypeInfo info)
    {
        ArgumentNullException.ThrowIfNull(info);
        return Message(info, depth: 0, path: []);
    }

    private static BowireMessageInfo Message(JsonTypeInfo info, int depth, HashSet<Type> path)
    {
        var type = info.Type;
        var fields = new List<BowireFieldInfo>();
        if (info.Kind == JsonTypeInfoKind.Object && depth < MaxDepth && path.Add(type))
        {
            var number = 1;
            foreach (var property in info.Properties)
            {
                if (property.Get is null && property.Set is null && property.AssociatedParameter is null) continue;
                fields.Add(Field(info.Options, property, number++, depth, path));
            }
            path.Remove(type);
        }
        return new BowireMessageInfo(TypeName(type), type.FullName ?? type.Name, fields);
    }

    private static BowireFieldInfo Field(JsonSerializerOptions options, JsonPropertyInfo property, int number, int depth, HashSet<Type> path)
    {
        var type = Nullable.GetUnderlyingType(property.PropertyType) ?? property.PropertyType;
        var required = property.IsRequired || property.AssociatedParameter is { IsNullable: false, HasDefaultValue: false };
        var label = required ? "required" : "optional";

        if (Scalar(type) is { } scalar)
            return new BowireFieldInfo(property.Name, number, scalar, label, IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
            { Required = required, SchemaType = SchemaType(type, scalar) };

        if (type.IsEnum)
            return Enum(options, property, type, number, label, required);

        var info = TypeInfo(options, type);
        switch (info?.Kind)
        {
            case JsonTypeInfoKind.Enumerable when info.ElementType is { } element:
            {
                var item = Nullable.GetUnderlyingType(element) ?? element;
                if (Scalar(item) is { } itemScalar)
                    return new BowireFieldInfo(property.Name, number, itemScalar, "repeated", IsMap: false, IsRepeated: true, MessageType: null, EnumValues: null)
                    { Required = required, SchemaType = SchemaType(item, itemScalar) };
                var itemInfo = TypeInfo(options, item);
                return itemInfo is { Kind: JsonTypeInfoKind.Object }
                    ? new BowireFieldInfo(property.Name, number, "message", "repeated", IsMap: false, IsRepeated: true,
                        MessageType: Message(itemInfo, depth + 1, path), EnumValues: null) { Required = required }
                    : Json(property.Name, number, label, required);
            }
            case JsonTypeInfoKind.Dictionary:
                return new BowireFieldInfo(property.Name, number, "object", label, IsMap: true, IsRepeated: false, MessageType: null, EnumValues: null)
                { Required = required, Description = "A JSON object of keys and values." };
            case JsonTypeInfoKind.Object:
                return new BowireFieldInfo(property.Name, number, "message", label, IsMap: false, IsRepeated: false,
                    MessageType: Message(info, depth + 1, path), EnumValues: null) { Required = required };
            default:
                return Json(property.Name, number, label, required);
        }
    }

    /// <summary>
    /// An enum is a choice of names when the type info writes names, and its
    /// numbers otherwise: the form sends what the type info reads.
    /// </summary>
    private static BowireFieldInfo Enum(JsonSerializerOptions options, JsonPropertyInfo property, Type type, int number, string label, bool required)
    {
        var names = System.Enum.GetNames(type);
        var values = System.Enum.GetValuesAsUnderlyingType(type);
        var numbers = new long[names.Length];
        for (var i = 0; i < names.Length; i++) numbers[i] = Convert.ToInt64(values.GetValue(i), CultureInfo.InvariantCulture);

        if (WritesNames(options, property, type, numbers))
            return new BowireFieldInfo(property.Name, number, "enum", label, IsMap: false, IsRepeated: false, MessageType: null,
                EnumValues: [.. names.Select((name, i) => new BowireEnumValue(name, (int)numbers[i]))])
            { Required = required, SchemaType = type.Name };

        return new BowireFieldInfo(property.Name, number, "int32", label, IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
        {
            Required = required,
            SchemaType = type.Name,
            Description = string.Join(", ", names.Select((name, i) => $"{numbers[i].ToString(CultureInfo.InvariantCulture)} = {name}")),
        };
    }

    /// <summary>
    /// Whether the type info writes this enum as names: asked of the type info
    /// itself, by writing one value, since a source-generated context's
    /// <c>UseStringEnumConverter</c> shows on no converter list.
    /// </summary>
    private static bool WritesNames(JsonSerializerOptions options, JsonPropertyInfo property, Type type, long[] numbers)
    {
        if (IsStringEnumConverter(property.CustomConverter)) return true;
        if (numbers.Length == 0 || TypeInfo(options, type) is not { } info) return false;
        try
        {
            return JsonSerializer.Serialize(System.Enum.ToObject(type, numbers[0]), info).StartsWith('"');
        }
        catch (Exception ex) when (ex is NotSupportedException or InvalidOperationException or JsonException)
        {
            return false;
        }
    }

    private static bool IsStringEnumConverter(JsonConverter? converter) =>
        converter is not null && converter.GetType() is { IsGenericType: true } t
            ? t.GetGenericTypeDefinition() == typeof(JsonStringEnumConverter<>)
            : converter is JsonStringEnumConverter;

    private static BowireFieldInfo Json(string name, int number, string label, bool required) =>
        new(name, number, "object", label, IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
        { Required = required, Description = "Any JSON value." };

    private static JsonTypeInfo? TypeInfo(JsonSerializerOptions options, Type type)
    {
        try
        {
            return options.TryGetTypeInfo(type, out var info) ? info : null;
        }
        catch (Exception ex) when (ex is NotSupportedException or InvalidOperationException)
        {
            return null;
        }
    }

    /// <summary>Bowire's field type for a type JSON writes as one value, or null.</summary>
    private static string? Scalar(Type type)
    {
        if (type == typeof(string) || type == typeof(char) || type == typeof(Guid) || type == typeof(Uri)
            || type == typeof(DateTime) || type == typeof(DateTimeOffset) || type == typeof(DateOnly)
            || type == typeof(TimeOnly) || type == typeof(TimeSpan))
            return "string";
        if (type == typeof(bool)) return "bool";
        if (type == typeof(int) || type == typeof(short) || type == typeof(sbyte) || type == typeof(byte) || type == typeof(ushort)) return "int32";
        if (type == typeof(uint)) return "uint32";
        if (type == typeof(long)) return "int64";
        if (type == typeof(ulong)) return "uint64";
        if (type == typeof(float)) return "float";
        if (type == typeof(double) || type == typeof(decimal)) return "double";
        if (type == typeof(byte[])) return "bytes";
        return null;
    }

    /// <summary>What the type was called, when Bowire's type says less: a date, a Guid, a decimal.</summary>
    private static string? SchemaType(Type type, string scalar) => scalar switch
    {
        "string" when type != typeof(string) => type.Name,
        "int32" when type != typeof(int) => type.Name,
        "double" when type == typeof(decimal) => type.Name,
        _ => null,
    };

    /// <summary>A type's name as a reader knows it: <c>Envelope&lt;PortCall&gt;</c>, not <c>Envelope`1</c>.</summary>
    internal static string TypeName(Type type)
    {
        if (!type.IsGenericType) return type.Name;
        var name = type.Name[..type.Name.IndexOf('`', StringComparison.Ordinal)];
        return $"{name}<{string.Join(", ", type.GetGenericArguments().Select(TypeName))}>";
    }
}
