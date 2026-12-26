using System.Text.Json;

namespace Orda;

/// <summary>What to read. Only <see cref="Where"/> uses 4D's query syntax.</summary>
public sealed record Query
{
    /// <summary>Such as <c>salary > :min AND employer.name === :1</c>. Null matches every entity.</summary>
    public string? Where { get; init; }
    /// <summary>An object or dictionary for <c>:name</c> placeholders, or a list for <c>:1</c>, <c>:2</c>.</summary>
    public object? Params { get; init; }
    /// <summary>Such as <c>lastName</c>, <c>employer.name</c> or <c>employer.*</c>. All storage attributes if null.</summary>
    public IReadOnlyList<string>? Columns { get; init; }
    /// <summary>Such as <c>lastName desc, ID</c>.</summary>
    public string? Order { get; init; }
    public int? Limit { get; init; }
    public int Offset { get; init; }
    /// <summary>Entities per request.</summary>
    public int Page { get; init; } = 100;
    /// <summary>How long the server keeps an unused result.</summary>
    public TimeSpan Timeout { get; init; } = TimeSpan.FromMinutes(10);

    public Query() { }
    public Query(string where, object? parameters = null) => (Where, Params) = (where, parameters);

    internal List<string?> FilterAndOrder() => [Wire.OptionalBind(Where, Params), Wire.Order(Order)];
    internal string TimeoutOption => $"$timeout={(long)Timeout.TotalSeconds}";
}

/// <summary>
/// A forward-only cursor; read it once with <c>await foreach</c>. Pages after the first come from an entity set held by
/// the server, so the result does not shift while it is being read. Leaving the loop, or disposing, releases it.
/// </summary>
public sealed class Rows : IAsyncEnumerable<Row>, IAsyncDisposable
{
    private readonly Connection db;
    private readonly string dataclass;
    private readonly Query query;
    private readonly string? attributes;
    private readonly bool owned;
    private readonly Queue<JsonElement> buffer = new();
    private string? set;
    private int next, end;

    /// <summary>The number of matching entities, whatever the limit.</summary>
    public int Count { get; private set; }

    private Rows(Connection db, string dataclass, Query query, string? attributes, bool owned) =>
        (this.db, this.dataclass, this.query, this.attributes, this.owned) = (db, dataclass, query, attributes, owned);

    internal static async Task<Rows> OpenAsync(Connection db, string dataclass, Query q, Selection? from, CancellationToken ct)
    {
        if (q.Page < 1 || q.Limit < 1 || q.Offset < 0) throw new UsageException("Page and Limit must be at least 1, and Offset must not be negative");
        var rows = new Rows(db, dataclass, q, Wire.Attributes(q.Columns), from is null);
        List<string?> options = from is null ? [.. q.FilterAndOrder(), "$method=entityset", q.TimeoutOption] : [];
        var size = Math.Min(q.Page, q.Limit ?? int.MaxValue);
        var body = await db.RequestAsync(Request.Get(from?.Path ?? Wire.Name(dataclass),
            [.. options, rows.attributes, $"$skip={q.Offset}", $"$top={size}"]), ct).ConfigureAwait(false);
        rows.set = from?.Id ?? Wire.SetId(body);
        rows.Count = (int)body.At("__COUNT").Long();
        rows.next = q.Offset;
        rows.end = (int)Math.Min(rows.Count, (long)q.Offset + (q.Limit ?? int.MaxValue));
        await rows.TakeAsync(body).ConfigureAwait(false);
        return rows;
    }

    private async Task TakeAsync(JsonElement body)
    {
        var list = body.At("__ENTITIES").Items().ToList();
        next = list.Count == 0 ? end : next + list.Count;
        // Entities deleted since the set was built come back null.
        foreach (var e in list) if (e.At("__KEY").Text() != "") buffer.Enqueue(e);
        if (next >= end) await ReleaseAsync().ConfigureAwait(false);
    }

    /// <summary>The next row, or null at the end.</summary>
    public async Task<Row?> ReadAsync(CancellationToken ct = default)
    {
        while (buffer.Count == 0)
        {
            if (next >= end) return null;
            if (set is null) throw new UsageException("the server did not return an entity set; use Limit and Page");
            await TakeAsync(await db.RequestAsync(Request.Get($"{Wire.Name(dataclass)}/$entityset/{set}",
                [attributes, $"$skip={next}", $"$top={Math.Min(query.Page, end - next)}"]), ct).ConfigureAwait(false)).ConfigureAwait(false);
        }
        return Row.Decode(await db.LoadCatalogAsync(ct).ConfigureAwait(false), dataclass, buffer.Dequeue(), query.Columns);
    }

    public async IAsyncEnumerator<Row> GetAsyncEnumerator(CancellationToken ct = default)
    {
        try { while (await ReadAsync(ct).ConfigureAwait(false) is { } row) yield return row; }
        finally { await DisposeAsync().ConfigureAwait(false); }
    }

    public async Task<List<Row>> ToListAsync(CancellationToken ct = default)
    {
        var all = new List<Row>();
        await foreach (var row in this.WithCancellation(ct).ConfigureAwait(false)) all.Add(row);
        return all;
    }

    private async Task ReleaseAsync()
    {
        var held = Interlocked.Exchange(ref set, null);
        if (held is not null && owned) await db.ReleaseSetAsync(dataclass, held).ConfigureAwait(false);
    }

    public async ValueTask DisposeAsync()
    {
        await ReleaseAsync().ConfigureAwait(false);
        buffer.Clear();
        next = end;
    }
}

/// <summary>
/// A result held on the server, to be read, narrowed, sorted and combined many times. Every operation returns a new
/// Selection and leaves this one as it was. Dispose each of them: it holds server memory until it times out.
/// </summary>
public sealed class Selection : IAsyncDisposable
{
    private readonly Connection db;
    private readonly string timeout;
    private string? set;

    public string Dataclass { get; }
    /// <summary>Entities when the selection was made. Includes any deleted since; see <see cref="CleanAsync"/>.</summary>
    public int Count { get; }
    /// <summary>The entity set's id on the server.</summary>
    public string Id => set ?? throw new ObjectDisposedException(nameof(Selection));
    internal string Path => $"{Wire.Name(Dataclass)}/$entityset/{Id}";

    private Selection(Connection db, string dataclass, JsonElement body, string timeout)
    {
        (this.db, Dataclass, this.timeout) = (db, dataclass, timeout);
        Count = (int)body.At("__COUNT").Long();
        set = Wire.SetId(body) ?? throw new UsageException("the server did not return an entity set");
    }

    internal static async Task<Selection> CreateAsync(Connection db, string dataclass, string path, string timeout, IEnumerable<string?> query, CancellationToken ct) =>
        new(db, dataclass, await db.RequestAsync(Request.Get(path, [.. query, "$method=entityset", timeout, "$skip=0", "$top=1"]), ct).ConfigureAwait(false), timeout);

    private Task<Selection> Derive(CancellationToken ct, params string?[] query) => CreateAsync(db, Dataclass, Path, timeout, query, ct);
    private string[] With(string op, Selection other) => ReferenceEquals(db, other.db) && Dataclass == other.Dataclass
        ? [$"$logicOperator={op}", $"$otherCollection={other.Id}"]
        : throw new UsageException($"both selections must come from this connection and from {Dataclass}");

    /// <summary>Keep the entities that also match.</summary>
    public Task<Selection> FilterAsync(string where, object? parameters = null, CancellationToken ct = default) => Derive(ct, Wire.Bind(where, parameters));
    public Task<Selection> OrderByAsync(string order, CancellationToken ct = default) => Derive(ct, Wire.Order(order));
    /// <summary>Without the entities deleted since it was made.</summary>
    public Task<Selection> CleanAsync(CancellationToken ct = default) => Derive(ct, "$clean=true");
    public Task<Selection> IntersectionAsync(Selection other, CancellationToken ct = default) => Derive(ct, With("AND", other));
    public Task<Selection> UnionAsync(Selection other, CancellationToken ct = default) => Derive(ct, With("OR", other));
    public Task<Selection> DifferenceAsync(Selection other, CancellationToken ct = default) => Derive(ct, With("EXCEPT", other));

    /// <summary>Whether both hold at least one common entity. Creates nothing on the server.</summary>
    public async Task<bool> IntersectsAsync(Selection other, CancellationToken ct = default)
    {
        var body = await db.RequestAsync(Request.Get(Path, With("INTERSECT", other)), ct).ConfigureAwait(false);
        return (body.ValueKind == JsonValueKind.Object ? body.At("result") : body).ValueKind == JsonValueKind.True;
    }

    /// <summary>Read the entities in the selection's order. Only the query's Columns, Limit, Offset and Page are used.</summary>
    public Task<Rows> RowsAsync(Query? query = null, CancellationToken ct = default) => Rows.OpenAsync(db, Dataclass, query ?? new(), this, ct);

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref set, null) is { } held) await db.ReleaseSetAsync(Dataclass, held).ConfigureAwait(false);
    }
}
