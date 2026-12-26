using System.Globalization;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using System.Text.RegularExpressions;

namespace Orda;

/// <summary>Encoding rules shared by every ORDA client; checked against spec/vectors.json.</summary>
internal static partial class Wire
{
    internal static readonly JsonSerializerOptions Json = new()
    {
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,      // the result is never put into HTML
        Converters = { new DateConverter(), new MomentConverter(), new RefConverter() },
    };

    private sealed class DateConverter : JsonConverter<DateOnly>
    {
        public override DateOnly Read(ref Utf8JsonReader r, Type t, JsonSerializerOptions o) => ParseDate(r.GetString()) ?? default;
        public override void Write(Utf8JsonWriter w, DateOnly v, JsonSerializerOptions o) => w.WriteStringValue(v.ToString("yyyy-MM-dd'T00:00:00Z'", CultureInfo.InvariantCulture));
    }
    private sealed class MomentConverter : JsonConverter<DateTime>
    {
        public override DateTime Read(ref Utf8JsonReader r, Type t, JsonSerializerOptions o) => r.GetDateTime();
        public override void Write(Utf8JsonWriter w, DateTime v, JsonSerializerOptions o) => w.WriteStringValue(v.ToUniversalTime().ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture));
    }
    private sealed class RefConverter : JsonConverter<Ref>
    {
        public override Ref Read(ref Utf8JsonReader r, Type t, JsonSerializerOptions o) => throw new NotSupportedException();
        public override void Write(Utf8JsonWriter w, Ref v, JsonSerializerOptions o) { w.WriteStartObject(); w.WriteString("__KEY", v.Key); w.WriteEndObject(); }
    }

    internal static JsonNode? ToNode(object? value)
    {
        try { return JsonSerializer.SerializeToNode(value, Json); }
        catch (Exception e) when (e is NotSupportedException or JsonException or ArgumentException) { throw new UsageException("cannot encode value: " + e.Message); }
    }

    /// <summary>Percent-encode everything but RFC 3986 unreserved characters.</summary>
    internal static string Pct(string s) => Uri.EscapeDataString(s);

    /// <summary>JSON in plain ASCII. 4D wraps $params in '...', so quotes inside strings must be \u escapes.</summary>
    internal static string ParamJson(JsonNode node)
    {
        var o = new StringBuilder();
        var raw = node.ToJsonString(Json);
        for (var i = 0; i < raw.Length; i++)
        {
            var c = raw[i];
            if (c == '\\')
            {
                var next = raw[++i];
                if (next == '"') o.Append("\\u0022");
                else if (next == 'u') { o.Append("\\u").Append(raw.AsSpan(i + 1, 4).ToString().ToLowerInvariant()); i += 4; }
                else o.Append('\\').Append(next);
            }
            else if (c == '\'' || c > '~') o.Append("\\u").Append(((int)c).ToString("x4"));
            else o.Append(c);
        }
        return o.ToString();
    }

    [GeneratedRegex("""'[^']*'|"[^"]*"|:([A-Za-z_]\w*|[0-9]+)""")] private static partial Regex Token();

    /// <summary>The $filter/$params query string. <paramref name="args"/> is null, a list, or named values.</summary>
    internal static string Bind(string where, object? args)
    {
        var node = args is null ? null : ToNode(args);
        var named = node as JsonObject;
        var values = new JsonArray();
        if (node is JsonArray list) foreach (var v in list) values.Add(v?.DeepClone());
        else if (node is not null && named is null) throw new UsageException("parameters must be a list, a dictionary or an object with named values");
        var given = named?.Count ?? values.Count;
        var slots = new Dictionary<string, int>();
        var used = new HashSet<int>();
        var text = Token().Replace(where, m =>
        {
            if (!m.Groups[1].Success) return m.Value;
            var name = m.Groups[1].Value;
            if (char.IsAsciiDigit(name[0]))
            {
                if (named is null && int.TryParse(name, out var n) && n >= 1 && n <= given) { used.Add(n); return m.Value; }
            }
            else if (named is not null && named.TryGetPropertyValue(name, out var v))
            {
                if (!slots.TryGetValue(name, out var slot)) { values.Add(v?.DeepClone()); slots[name] = slot = values.Count; }
                return ":" + slot;
            }
            throw new UsageException($"no value for placeholder {m.Value}");
        });
        if (slots.Count + used.Count != given) throw new UsageException("some bound values are not used by the filter");
        var o = $"$filter='{Pct(text.Replace("'", "\\u0027").Replace("\"", "\\u0022"))}'";
        return values.Count > 0 ? $"{o}&$params='{Pct(ParamJson(values))}'" : o;
    }

    internal static string? OptionalBind(string? where, object? args) =>
        !string.IsNullOrEmpty(where) ? Bind(where, args) : args is null ? null : throw new UsageException("values were bound but there is no filter");

    internal static string EntityPath(string dataclass, string key, bool bracket)
    {
        if (!bracket) return $"{Name(dataclass)}({Pct(key)})";
        var esc = new StringBuilder();
        foreach (var c in key)
            if (c < ' ' || c == '\x7f' || "'&\"()[]/\\".Contains(c)) esc.Append("\\u").Append(((int)c).ToString("X4"));
            else esc.Append(c);
        return $"{Name(dataclass)}[{Pct(esc.ToString())}]";
    }

    private const string Ident = @"[\p{L}_][\p{L}\p{N}_]*", Path = Ident + @"(\." + Ident + ")*";
    [GeneratedRegex("^" + Ident + @"\z")] private static partial Regex NameRe();
    [GeneratedRegex("^" + Path + @"\z")] private static partial Regex PathRe();
    [GeneratedRegex(@"^(\*|" + Path + @"(\.\*)?)\z")] private static partial Regex ColumnRe();
    [GeneratedRegex("^" + Path + @"( +(?i:asc|desc))?\z")] private static partial Regex OrderRe();

    private static string Valid(Regex re, string s, string what) => re.IsMatch(s) ? Pct(s) : throw new UsageException($"invalid {what} '{s}'");
    internal static string Name(string s) => Valid(NameRe(), s, "name");
    internal static string AttributePath(string s) => Valid(PathRe(), s, "attribute");
    internal static string? Attributes(IReadOnlyList<string>? columns) =>
        columns is null or { Count: 0 } or ["*"] ? null : "$attributes=" + string.Join(",", columns.Select(c => Valid(ColumnRe(), c, "column")));
    internal static string? Order(string? order)
    {
        if (string.IsNullOrEmpty(order)) return null;
        foreach (var part in order.Split(',')) Valid(OrderRe(), part.Trim(), "order");
        return $"$orderby='{Pct(order)}'";
    }

    [GeneratedRegex(@"^([0-9]+)!([0-9]+)!([0-9]+)\z")] private static partial Regex BangDate();
    [GeneratedRegex("^([0-9]{4})-([0-9]{2})-([0-9]{2})")] private static partial Regex IsoDate();
    internal static DateOnly? ParseDate(string? text)
    {
        if (string.IsNullOrEmpty(text)) return null;
        int At(Match m, int i) => int.TryParse(m.Groups[i].Value, out var n) ? n : 0;
        var bang = BangDate().Match(text);
        var iso = IsoDate().Match(text.Trim('!'));
        var (y, mo, d) = bang.Success ? (At(bang, 3), At(bang, 2), At(bang, 1)) : (At(iso, 1), At(iso, 2), At(iso, 3));
        return y is > 0 and < 10000 && mo is > 0 and < 13 && d > 0 && d <= DateTime.DaysInMonth(y, mo) ? new DateOnly(y, mo, d) : null;
    }
    internal static string WireDate(DateOnly d) => $"{d.Day}!{d.Month}!{d.Year}";

    // Reading JsonElement without exceptions: a missing part is Undefined.
    internal static JsonElement At(this JsonElement e, string name) =>
        e.ValueKind == JsonValueKind.Object && e.TryGetProperty(name, out var v) ? v : default;
    internal static IEnumerable<JsonElement> Items(this JsonElement e) =>
        e.ValueKind == JsonValueKind.Array ? e.EnumerateArray() : Enumerable.Empty<JsonElement>();
    internal static string Text(this JsonElement e) => e.ValueKind switch
    {
        JsonValueKind.String => e.GetString()!,
        JsonValueKind.Number => e.GetRawText(),
        _ => "",
    };
    internal static long Long(this JsonElement e) => e.ValueKind == JsonValueKind.Number ? e.TryGetInt64(out var n) ? n : (long)e.GetDouble() : 0;
    internal static string? SetId(JsonElement body) =>
        body.At("__ENTITYSET").Text().Split('?')[0].TrimEnd('/').Split('/')[^1] is { Length: > 0 } id ? id : null;
}
