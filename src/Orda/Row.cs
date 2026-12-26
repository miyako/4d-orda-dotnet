using System.Text.Json;
using System.Text.Json.Nodes;

namespace Orda;

/// <summary>An N->1 relation that was not fetched: only the related key is known. Also sets a relation in a write.</summary>
public sealed record Ref(string? Dataclass, string Key);

/// <summary>An image, BLOB or 1->N relation left on the server. Read files with <see cref="Connection.DownloadAsync"/>.</summary>
public sealed record Deferred(string Uri);

/// <summary>One exposed field, relation or computed attribute.</summary>
public sealed record AttributeInfo(string Name, string Kind, string Type)
{
    /// <summary>The dataclass that a relation leads to.</summary>
    internal string Target => Type.EndsWith("Selection", StringComparison.Ordinal) ? Type[..^"Selection".Length] : Type;
}

/// <summary>One exposed table.</summary>
public sealed record DataclassInfo(string Name, IReadOnlyList<string> Key, IReadOnlyDictionary<string, AttributeInfo> Attributes);

/// <summary>
/// One entity: column values, and what 4D needs to write it back. Values are null, <see cref="bool"/>, <see cref="long"/>,
/// <see cref="double"/>, <see cref="string"/>, <see cref="DateOnly"/>, <see cref="Ref"/>, <see cref="Deferred"/>, <see cref="Row"/>,
/// a list of <see cref="Row"/>, a list of values, or a <see cref="JsonElement"/>.
/// </summary>
public sealed class Row
{
    private readonly Dictionary<string, object?> values = [];
    public required string Dataclass { get; init; }
    public required string Key { get; init; }
    public required long Stamp { get; init; }
    /// <summary>Column names, in the order asked for.</summary>
    public IReadOnlyList<string> Columns { get; private init; } = [];
    public object? this[string column] => values.TryGetValue(column, out var v) ? v : throw new KeyNotFoundException($"no column '{column}'");

    /// <summary>The value as T. A null value gives null for reference and nullable types, and throws otherwise.</summary>
    public T? Get<T>(string column) => this[column] switch
    {
        null when default(T) is null => default,
        null => throw new InvalidCastException($"{column} is null; use Get<{typeof(T).Name}?>"),
        T v => v,
        var v when (Nullable.GetUnderlyingType(typeof(T)) ?? typeof(T)) is var t && (t.IsPrimitive || t == typeof(decimal)) && t != typeof(bool) && t != typeof(char) && v is long or double =>
            (T)Convert.ChangeType(v, t, System.Globalization.CultureInfo.InvariantCulture),
        var v => throw new InvalidCastException($"{column} is a {v.GetType().Name}"),
    };

    internal static Row Decode(Catalog catalog, string dataclass, JsonElement raw, IReadOnlyList<string>? columns)
    {
        var names = (columns ?? []).Where(c => !c.EndsWith('*')).ToList();
        if (columns is null or { Count: 0 } || names.Count != columns.Count)
            foreach (var p in raw.EnumerateObject())
                if (!p.Name.StartsWith("__", StringComparison.Ordinal) && p.Name != "uri" && !names.Contains(p.Name)) names.Add(p.Name);
        var row = new Row { Dataclass = dataclass, Key = raw.At("__KEY").Text(), Stamp = raw.At("__STAMP").Long(), Columns = names };
        foreach (var name in names)
        {
            var a = catalog.Attribute(dataclass, name);
            var found = name.Split('.').Aggregate(new Found(false, [raw]), Step);
            row.values[name] = found.Many ? found.Values.Select(v => Value(catalog, a, v)).ToList() : Value(catalog, a, found.Values[0]);
        }
        return row;
    }

    private readonly record struct Found(bool Many, List<JsonElement> Values);

    /// <summary>Go into an object, or into every entity of a 1->N relation.</summary>
    private static Found Step(Found from, string part)
    {
        var many = from.Many;
        var entities = new List<JsonElement>();
        foreach (var v in from.Values)
            if (v.At("__ENTITIES") is { ValueKind: JsonValueKind.Array } list)
            {
                many = true;
                entities.AddRange(list.Items().Where(e => e.ValueKind == JsonValueKind.Object));
            }
            else entities.Add(v);
        return new Found(many, entities.Select(e => e.At(part)).ToList());
    }

    private static object? Value(Catalog catalog, AttributeInfo? a, JsonElement v)
    {
        switch (v.ValueKind)
        {
            case JsonValueKind.Undefined or JsonValueKind.Null: return null;
            case JsonValueKind.True: return true;
            case JsonValueKind.False: return false;
            case JsonValueKind.String: return a?.Type == "date" ? Wire.ParseDate(v.GetString()) : v.GetString();
            case JsonValueKind.Number when a?.Type != "number" && v.TryGetInt64(out var n): return n;
            case JsonValueKind.Number when a?.Type is "long64" or "long": return v;     // does not fit: keep every digit
            case JsonValueKind.Number: return v.GetDouble();
            case JsonValueKind.Object when v.At("__deferred") is { ValueKind: JsonValueKind.Object } d:
                return d.TryGetProperty("__KEY", out var key) ? new Ref(a?.Type, key.Text()) : new Deferred(d.At("uri").Text());
            case JsonValueKind.Object when v.At("__ENTITIES") is { ValueKind: JsonValueKind.Array } list:
                return list.Items().Where(e => e.ValueKind == JsonValueKind.Object).Select(e => Decode(catalog, a?.Target ?? "", e, null)).ToList();
            case JsonValueKind.Object when a?.Kind == "relatedEntity": return Decode(catalog, a.Type, v, null);
            default: return v;
        }
    }
}

internal sealed class Catalog
{
    public required IReadOnlyDictionary<string, DataclassInfo> Dataclasses { get; init; }
    public required bool Bracket { get; init; }

    public static Catalog Parse(JsonElement raw) => new()
    {
        Bracket = raw.At("properties").At("supportJSONEntityKey").ValueKind == JsonValueKind.True,
        Dataclasses = raw.At("dataClasses").Items().Select(d => new DataclassInfo(d.At("name").Text(),
            d.At("key").Items().Select(k => k.At("name").Text()).ToList(),
            d.At("attributes").Items().Select(a => new AttributeInfo(a.At("name").Text(), a.At("kind").Text(), a.At("type").Text()))
                .ToDictionary(a => a.Name))).ToDictionary(d => d.Name),
    };

    /// <summary>Follow relations along a dotted path.</summary>
    public AttributeInfo? Attribute(string dataclass, string path)
    {
        AttributeInfo? a = null;
        foreach (var part in path.Split('.'))
        {
            if (Dataclasses.GetValueOrDefault(dataclass)?.Attributes.TryGetValue(part, out a) != true) return null;
            dataclass = a!.Target;
        }
        return a;
    }

    /// <summary>values: a dictionary, or an object whose properties are attribute names.</summary>
    public JsonObject Encode(string dataclass, object values)
    {
        var pairs = values switch
        {
            IEnumerable<KeyValuePair<string, object?>> d => d,
            JsonObject o => o.Select(p => KeyValuePair.Create(p.Key, (object?)p.Value)),
            _ => values.GetType().GetProperties().Where(p => p.GetIndexParameters().Length == 0)
                .Select(p => KeyValuePair.Create(p.Name, p.GetValue(values))),
        };
        var body = new JsonObject();
        foreach (var (name, value) in pairs)
        {
            var a = name.Contains('.') ? null : Attribute(dataclass, name);
            if (a is null) throw new UsageException($"{dataclass} has no attribute '{name}'");
            body[name] = value switch
            {
                DateOnly d when a.Type == "date" => Wire.WireDate(d),
                Row r => new JsonObject { ["__KEY"] = r.Key },
                Deferred => throw new UsageException($"{name} was not fetched; leave it out of the write"),
                JsonNode n => n.DeepClone(),
                _ => Wire.ToNode(value),
            };
        }
        return body;
    }
}
