using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace Orda;

public sealed record ConnectionOptions
{
    /// <summary>The argument given to the login function: an object or dictionary. Null connects without logging in.</summary>
    public object? Credentials { get; init; }
    /// <summary>
    /// The exposed datastore function that logs in. <c>directory</c> uses the deprecated <c>$directory/login</c>,
    /// with <c>username</c> and <c>password</c> in the credentials.
    /// </summary>
    public string Login { get; init; } = "authentify";
    /// <summary>
    /// Shares one 4D session between processes. With it, login happens at the first request that needs it, and only if
    /// no usable session is stored. Without it, <see cref="Connection.OpenAsync"/> logs in.
    /// </summary>
    public FileSession? Session { get; init; }
    /// <summary>For a request and its JSON reply. File transfers are limited by your CancellationToken only.</summary>
    public TimeSpan Timeout { get; init; } = TimeSpan.FromSeconds(30);
    /// <summary>Replaces the default handler, for example to use a proxy. Its cookies and redirects must be off.</summary>
    public HttpMessageHandler? Handler { get; init; }
}

/// <summary>One item of <see cref="Connection.SaveManyAsync"/>: an insert, or an update if <c>Row</c> is set.</summary>
public sealed record Change(Row? Row, object Values);

internal sealed record Request(HttpMethod Method, string Path, IEnumerable<string?> Query)
{
    public JsonNode? Body { get; init; }
    public Stream? File { get; init; }
    public Stream? Sink { get; init; }
    /// <summary>Log in on a 401, and save a session that has proved to work.</summary>
    public bool Renew { get; init; } = true;
    public Dictionary<string, string> Headers { get; init; } = [];
    public static Request Get(string path, IEnumerable<string?> query) => new(HttpMethod.Get, path, query);
    public static Request Post(string path, IEnumerable<string?> query, JsonNode? body = null) => new(HttpMethod.Post, path, query) { Body = body };
}

/// <summary>One 4D session. Safe for concurrent use.</summary>
public sealed class Connection : IAsyncDisposable
{
    private readonly string root;
    private readonly ConnectionOptions options;
    private readonly HttpClient http;
    private readonly JsonNode? credentials;
    private readonly SemaphoreSlim renewing = new(1);       // held while logging in
    private readonly object state = new();                  // guards the fields below
    private SessionFile? store;
    private Dictionary<string, string> cookies = [], saved = [];
    private readonly HashSet<string> locks = [];
    private Catalog? catalog;
    private bool oldRelease;

    /// <summary>
    /// What the login function returned, or null if a stored session was used. 4D has no standard "wrong password"
    /// reply, so check it yourself or expect <see cref="AuthException"/> from the first read.
    /// </summary>
    public JsonElement? LoginResult { get; private set; }

    private Connection(string root, ConnectionOptions options)
    {
        (this.root, this.options) = (root, options);
        credentials = options.Credentials is null ? null : Wire.ToNode(options.Credentials);
        http = new HttpClient(options.Handler ?? new SocketsHttpHandler { UseCookies = false, AllowAutoRedirect = false }, options.Handler is null)
        { Timeout = Timeout.InfiniteTimeSpan };
    }

    /// <summary>Connect to a 4D web server such as <c>https://host:443</c>.</summary>
    public static async Task<Connection> OpenAsync(string url, ConnectionOptions? options = null, CancellationToken ct = default)
    {
        if (!Uri.TryCreate(url, UriKind.Absolute, out var u) || u.Scheme is not ("http" or "https") || u.UserInfo != "" || u.Query != "")
            throw new UsageException("the URL must look like https://host:port, without credentials in it");
        var db = new Connection(url.TrimEnd('/') + "/rest/", options ?? new());
        try
        {
            if (db.options.Session is { } session)
            {
                var identity = new JsonArray(db.root, db.options.Login, Sorted(db.credentials)).ToJsonString();
                db.store = await session.OpenAsync(identity, ct).ConfigureAwait(false);
                db.saved = db.store.Load();
                db.cookies = new(db.saved);
            }
            else if (db.credentials is not null) await db.LogInAsync(ct).ConfigureAwait(false);
            return db;
        }
        catch { db.http.Dispose(); throw; }
    }

    /// <summary>The same credentials must give the same session, whatever the order of their fields.</summary>
    private static JsonNode? Sorted(JsonNode? n) => n switch
    {
        JsonObject o => new JsonObject(o.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => KeyValuePair.Create(p.Key, Sorted(p.Value)))),
        JsonArray a => new JsonArray(a.Select(Sorted).ToArray()),
        _ => n?.DeepClone(),
    };

    // ---- transport

    private static bool Same(Dictionary<string, string> a, Dictionary<string, string> b) =>
        a.Count == b.Count && a.All(p => b.TryGetValue(p.Key, out var v) && v == p.Value);

    private Dictionary<string, string> Cookies() { lock (state) return new(cookies); }

    /// <summary>Keeps HttpClient from closing the caller's stream.</summary>
    private sealed class FileContent(Stream file) : HttpContent
    {
        private readonly long start = file.Position;
        protected override Task SerializeToStreamAsync(Stream to, System.Net.TransportContext? c) => file.CopyToAsync(to);
        protected override Task SerializeToStreamAsync(Stream to, System.Net.TransportContext? c, CancellationToken ct) => file.CopyToAsync(to, ct);
        protected override bool TryComputeLength(out long length) { length = file.Length - start; return true; }
    }

    private async Task<(int, JsonElement)> SendAsync(Request r, CancellationToken ct)
    {
        var query = string.Join("&", r.Query.Where(q => !string.IsNullOrEmpty(q)));
        var target = root + r.Path + (query == "" ? "" : "?" + query);
        // Without this, .NET would rewrite some of the escapes that 4D needs to see.
        using var m = new HttpRequestMessage(r.Method, new Uri(target, new UriCreationOptions { DangerousDisablePathAndQueryCanonicalization = true }));
        var sent = Cookies();
        if (sent.Count > 0) m.Headers.TryAddWithoutValidation("Cookie", string.Join("; ", sent.Select(c => $"{c.Key}={c.Value}")));
        foreach (var (k, v) in r.Headers) m.Headers.TryAddWithoutValidation(k, v);
        if (r.File is not null)
        {
            m.Content = new FileContent(r.File);
            m.Content.Headers.ContentType = new MediaTypeHeaderValue("application/octet-stream");
        }
        else if (r.Body is not null) m.Content = new StringContent(r.Body.ToJsonString(Wire.Json), Encoding.UTF8, "application/json");
        // .NET sends a request without content again by itself, even a POST, if the connection closes before the reply.
        // Empty content prevents that: a write must not be repeated.
        else if (r.Method == HttpMethod.Post) m.Content = new ByteArrayContent(Array.Empty<byte>());

        using var limit = CancellationTokenSource.CreateLinkedTokenSource(ct);
        if (r.File is null) limit.CancelAfter(options.Timeout);
        try
        {
            using var reply = await http.SendAsync(m, HttpCompletionOption.ResponseHeadersRead, limit.Token).ConfigureAwait(false);
            var status = (int)reply.StatusCode;
            lock (state)
                if (Same(cookies, sent) && reply.Headers.TryGetValues("Set-Cookie", out var set))   // else someone has logged in meanwhile,
                    foreach (var c in set)                                                          // and this is a late guest cookie
                        if (c.Split(';')[0].Split('=', 2) is [var k, var v]) cookies[k.Trim()] = v.Trim();
            if (r.Sink is not null && status == 200)
            {
                limit.CancelAfter(Timeout.InfiniteTimeSpan);
                await reply.Content.CopyToAsync(r.Sink, ct).ConfigureAwait(false);
                return (status, default);
            }
            var data = await reply.Content.ReadAsByteArrayAsync(limit.Token).ConfigureAwait(false);
            if (data.AsSpan().Trim(" \r\n\t"u8).IsEmpty) return (status, JsonSerializer.SerializeToElement(new JsonObject()));
            try { return (status, JsonSerializer.Deserialize<JsonElement>(data)); }
            catch (JsonException) { return (status, JsonSerializer.SerializeToElement(Encoding.UTF8.GetString(data))); }
        }
        catch (OperationCanceledException e) when (!ct.IsCancellationRequested) { throw new NetworkException($"{r.Method} /rest/{r.Path}: timed out", e); }
        catch (Exception e) when (e is HttpRequestException or IOException) { throw new NetworkException($"{r.Method} /rest/{r.Path}: {e.Message}", e); }
    }

    internal async Task<JsonElement> RequestAsync(Request r, CancellationToken ct)
    {
        var start = r.File?.Position ?? 0;
        var used = new Dictionary<string, string>();
        async Task<(int, JsonElement)> Try()
        {
            if (r.File is not null) r.File.Position = start;
            used = Cookies();
            var reply = await SendAsync(r, ct).ConfigureAwait(false);
            // Save a session only after a request that a guest could not have made. A 401 hands out a guest cookie,
            // and $catalog answers guests too; neither proves that the login worked.
            if (store is not null && r.Renew && reply.Item1 == 200 && !r.Path.StartsWith("$catalog/$", StringComparison.Ordinal))
                lock (state)
                    if (!Same(cookies, saved)) store.Save(saved = new(cookies));
            return reply;
        }
        var (status, body) = await Try().ConfigureAwait(false);
        if (status == 401 && r.Renew && credentials is not null)
        {
            lock (state)
                if (locks.Count > 0)
                {
                    locks.Clear();
                    throw new AuthException("the 4D session ended and its record locks are gone", 401, [], body);
                }
            await renewing.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                using var held = store is null ? null : await store.LockAsync(ct).ConfigureAwait(false);
                bool changed;
                lock (state)
                {
                    if (store?.Load() is { Count: > 0 } shared) { cookies = new(shared); saved = shared; }
                    changed = !Same(cookies, used);
                }
                // Someone may have just opened a session: try it before opening another.
                if (changed) (status, body) = await Try().ConfigureAwait(false);
                if (status == 401)
                {
                    await LogInAsync(ct).ConfigureAwait(false);
                    lock (state) saved = [];
                    (status, body) = await Try().ConfigureAwait(false);
                }
            }
            finally { renewing.Release(); }
        }
        ServerException.Check(status, body);
        return body;
    }

    private async Task LogInAsync(CancellationToken ct)
    {
        Request r;
        if (options.Login == "directory")
        {
            r = Request.Post("$directory/login", []);
            r.Headers["username-4D"] = (string?)credentials?["username"] ?? "";
            r.Headers["password-4D"] = (string?)credentials?["password"] ?? "";
        }
        else r = Request.Post("$catalog/" + Wire.Name(options.Login), [], new JsonArray(credentials?.DeepClone()));
        LoginResult = Unwrap(await RequestAsync(r with { Renew = false }, ct).ConfigureAwait(false));
    }

    /// <summary>End the server session. Undocumented: it is the request 4D's own web client sends.</summary>
    public async Task LogoutAsync(CancellationToken ct = default)
    {
        await RequestAsync(Request.Post("$infos", []) with { Renew = false }, ct).ConfigureAwait(false);
        lock (state) { cookies = []; saved = []; }
        store?.Clear();
    }

    /// <summary>Close connections. The server session stays open, for reuse, until it times out.</summary>
    public ValueTask DisposeAsync() { http.Dispose(); renewing.Dispose(); return default; }

    // ---- schema

    internal async Task<Catalog> LoadCatalogAsync(CancellationToken ct) =>
        catalog ??= Catalog.Parse(await RequestAsync(Request.Get("$catalog/$all", []), ct).ConfigureAwait(false));

    /// <summary>The exposed dataclasses, by name. Read once.</summary>
    public async Task<IReadOnlyDictionary<string, DataclassInfo>> CatalogAsync(CancellationToken ct = default) =>
        (await LoadCatalogAsync(ct).ConfigureAwait(false)).Dataclasses;

    private async Task<string> EntityAsync(string dataclass, string key, CancellationToken ct) =>
        Wire.EntityPath(dataclass, key, (await LoadCatalogAsync(ct).ConfigureAwait(false)).Bracket);

    private async Task<Row> RowAsync(string dataclass, JsonElement raw, IReadOnlyList<string>? columns, CancellationToken ct) =>
        raw.ValueKind == JsonValueKind.Object
            ? Row.Decode(await LoadCatalogAsync(ct).ConfigureAwait(false), dataclass, raw, columns)
            : throw new NetworkException("the server did not return an entity");

    // ---- reading

    /// <summary>Run a filter. Use <c>await foreach</c> on the result, or dispose it.</summary>
    public Task<Rows> QueryAsync(string dataclass, Query? query = null, CancellationToken ct = default) => Rows.OpenAsync(this, dataclass, query ?? new(), null, ct);

    /// <summary>Run a filter with values.</summary>
    public Task<Rows> QueryAsync(string dataclass, string where, object? parameters = null, CancellationToken ct = default) =>
        QueryAsync(dataclass, new Query(where, parameters), ct);

    /// <summary>Keep a result on the server, to use more than once. The query's Columns, Limit, Offset and Page are not used.</summary>
    public Task<Selection> SelectAsync(string dataclass, Query? query = null, CancellationToken ct = default) =>
        Selection.CreateAsync(this, dataclass, Wire.Name(dataclass), (query ??= new()).TimeoutOption, query.FilterAndOrder(), ct);

    /// <summary>Read one entity by primary key.</summary>
    public async Task<Row> GetAsync(string dataclass, object key, IReadOnlyList<string>? columns = null, CancellationToken ct = default)
    {
        var text = Convert.ToString(key, System.Globalization.CultureInfo.InvariantCulture) ?? "";
        var body = await RequestAsync(Request.Get(await EntityAsync(dataclass, text, ct).ConfigureAwait(false), [Wire.Attributes(columns)]), ct).ConfigureAwait(false);
        return await RowAsync(dataclass, body, columns, ct).ConfigureAwait(false);
    }

    /// <summary><c>sum</c>, <c>average</c>, <c>min</c>, <c>max</c> or <c>count</c> of one attribute.</summary>
    public Task<JsonElement> ComputeAsync(string dataclass, string attribute, string function, string? where = null, object? parameters = null, CancellationToken ct = default) =>
        function is "sum" or "average" or "min" or "max" or "count"
            ? RequestAsync(Request.Get($"{Wire.Name(dataclass)}/{Wire.AttributePath(attribute)}", ["$compute=" + function, Wire.OptionalBind(where, parameters)]), ct)
            : throw new UsageException($"unknown function '{function}'");

    /// <summary>The different values of one attribute. Without a limit, 4D's default applies.</summary>
    public async Task<IReadOnlyList<JsonElement>> DistinctAsync(string dataclass, string attribute, string? where = null, object? parameters = null, int? limit = null, CancellationToken ct = default) =>
        (await RequestAsync(Request.Get($"{Wire.Name(dataclass)}/{Wire.AttributePath(attribute)}",
            ["$distinct=true", Wire.OptionalBind(where, parameters), limit is null ? null : $"$top={limit}"]), ct).ConfigureAwait(false)).Items().ToList();

    /// <summary>Run a filter and return its plan as given, and its path as executed, with times and counts.</summary>
    public async Task<(JsonElement Plan, JsonElement Path)> ExplainAsync(string dataclass, string where, object? parameters = null, CancellationToken ct = default)
    {
        var body = await RequestAsync(Request.Get(Wire.Name(dataclass), [Wire.Bind(where, parameters), "$queryplan=true", "$querypath=true", "$top=1"]), ct).ConfigureAwait(false);
        return (body.At("__queryPlan"), body.At("__queryPath"));
    }

    // ---- writing

    private async Task<JsonObject> ChangeAsync(string dataclass, Change c, CancellationToken ct)
    {
        var item = (await LoadCatalogAsync(ct).ConfigureAwait(false)).Encode(dataclass, c.Values);
        if (c.Row is { } row)
        {
            if (row.Key == "" || row.Dataclass != dataclass) throw new UsageException($"the row to update must have been read from {dataclass}");
            item["__KEY"] = row.Key;
            item["__STAMP"] = row.Stamp;
        }
        return item;
    }

    private Task<JsonElement> SaveAsync(string dataclass, JsonNode body, bool atomic, CancellationToken ct) =>
        RequestAsync(Request.Post(Wire.Name(dataclass), ["$method=update", atomic ? "$atomic=true" : null], body), ct);

    private async Task<Row> SaveOneAsync(string dataclass, Change c, CancellationToken ct) =>
        await RowAsync(dataclass, await SaveAsync(dataclass, await ChangeAsync(dataclass, c, ct).ConfigureAwait(false), false, ct).ConfigureAwait(false), null, ct).ConfigureAwait(false);

    /// <summary>Create an entity and return it as saved. <paramref name="values"/> is a dictionary, or an object such as <c>new { lastName = "New" }</c>.</summary>
    public Task<Row> InsertAsync(string dataclass, object values, CancellationToken ct = default) => SaveOneAsync(dataclass, new(null, values), ct);

    /// <summary>Save changes to a row read earlier. Throws <see cref="StaleEntityException"/> if someone changed it since.</summary>
    public Task<Row> UpdateAsync(Row row, object values, CancellationToken ct = default) => SaveOneAsync(row.Dataclass, new(row, values), ct);

    /// <summary>
    /// Insert and update entities of one dataclass in one request. If atomic, all or none are saved. Otherwise an
    /// exception does not mean that nothing was saved; look at its Payload.
    /// </summary>
    public async Task<IReadOnlyList<Row>> SaveManyAsync(string dataclass, IEnumerable<Change> changes, bool atomic = true, CancellationToken ct = default)
    {
        var body = new JsonArray();
        foreach (var c in changes) body.Add(await ChangeAsync(dataclass, c, ct).ConfigureAwait(false));
        if (body.Count == 0) return [];
        var reply = await SaveAsync(dataclass, body, atomic, ct).ConfigureAwait(false);
        var items = reply.ValueKind == JsonValueKind.Array ? reply.Items() : reply.At("__ENTITIES").ValueKind == JsonValueKind.Array ? reply.At("__ENTITIES").Items() : [reply];
        var rows = new List<Row>();
        foreach (var i in items) rows.Add(await RowAsync(dataclass, i, null, ct).ConfigureAwait(false));
        return rows;
    }

    public async Task DeleteAsync(Row row, CancellationToken ct = default) =>
        await RequestAsync(Request.Post(await EntityAsync(row.Dataclass, row.Key, ct).ConfigureAwait(false), ["$method=delete"]), ct).ConfigureAwait(false);

    /// <summary>Delete every entity that matches. The filter must not be empty.</summary>
    public Task DeleteWhereAsync(string dataclass, string where, object? parameters = null, CancellationToken ct = default) =>
        string.IsNullOrWhiteSpace(where) ? throw new UsageException("DeleteWhereAsync needs a filter")
            : RequestAsync(Request.Post(Wire.Name(dataclass), [Wire.Bind(where, parameters), "$method=delete"]), ct);

    /// <summary>Lock an entity for other sessions and 4D processes until <see cref="UnlockAsync"/> or the end of the session.</summary>
    public async Task LockAsync(Row row, CancellationToken ct = default)
    {
        await RequestAsync(Request.Get(await EntityAsync(row.Dataclass, row.Key, ct).ConfigureAwait(false), ["$lock=true"]), ct).ConfigureAwait(false);
        lock (state) locks.Add($"{row.Dataclass} {row.Key}");
    }

    public async Task UnlockAsync(Row row, CancellationToken ct = default)
    {
        await RequestAsync(Request.Get(await EntityAsync(row.Dataclass, row.Key, ct).ConfigureAwait(false), ["$lock=false"]), ct).ConfigureAwait(false);
        lock (state) locks.Remove($"{row.Dataclass} {row.Key}");
    }

    /// <summary>Stream a seekable file from its current position to the end. The result can be saved into an image or BLOB attribute.</summary>
    public async Task<JsonObject> UploadAsync(Stream data, bool image = false, CancellationToken ct = default)
    {
        if (!data.CanSeek) throw new UsageException("the stream must be seekable, because an upload may have to be sent twice");
        var body = await RequestAsync(Request.Post("$upload", [image ? "$rawPict=true" : "$binary=true"]) with { File = data }, ct).ConfigureAwait(false);
        return new JsonObject { ["ID"] = body.At("ID").Text() };
    }

    /// <summary>Stream an image or BLOB. Nothing is written if 4D reports an error.</summary>
    public Task DownloadAsync(Deferred file, Stream to, CancellationToken ct = default)
    {
        var parts = file.Uri.Split("/rest/", 2);
        if (parts.Length < 2) throw new UsageException($"unexpected URI '{file.Uri}'");
        var path = parts[1].Split('?', 2);
        return RequestAsync(Request.Get(path[0], [path.ElementAtOrDefault(1)]) with { Sink = to }, ct);
    }

    // ---- server functions

    private async Task<JsonElement> InvokeAsync(string path, object?[] args, CancellationToken ct)
    {
        var body = new JsonArray();
        foreach (var a in args)
            body.Add(a switch
            {
                Row r => new JsonObject { ["__DATACLASS"] = r.Dataclass, ["__ENTITY"] = true, ["__KEY"] = r.Key },
                Selection s => new JsonObject { ["__DATASET"] = s.Id, ["__ENTITIES"] = true },
                _ => Wire.ToNode(a),
            });
        return Unwrap(await RequestAsync(Request.Post(path, [], body), ct).ConfigureAwait(false));
    }

    private static JsonElement Unwrap(JsonElement body) =>
        body.ValueKind == JsonValueKind.Object && body.EnumerateObject().Count() == 1 && body.TryGetProperty("result", out var v) ? v : body;

    /// <summary>
    /// Run an exposed function: <c>fn</c> on the datastore, <c>Class.fn</c> on a dataclass or the selection of all its entities.
    /// A Row or Selection can be passed as an argument.
    /// </summary>
    public Task<JsonElement> CallAsync(string function, object?[]? args = null, CancellationToken ct = default) =>
        InvokeAsync(function.Split('.', 2) is [var c, var f] ? $"{Wire.Name(c)}/{Wire.Name(f)}" : "$catalog/" + Wire.Name(function), args ?? [], ct);
    /// <summary>Run an exposed function of an entity.</summary>
    public async Task<JsonElement> CallAsync(Row on, string function, object?[]? args = null, CancellationToken ct = default) =>
        await InvokeAsync($"{await EntityAsync(on.Dataclass, on.Key, ct).ConfigureAwait(false)}/{Wire.Name(function)}", args ?? [], ct).ConfigureAwait(false);
    /// <summary>Run an exposed function on a selection.</summary>
    public Task<JsonElement> CallAsync(Selection on, string function, object?[]? args = null, CancellationToken ct = default) =>
        InvokeAsync($"{Wire.Name(on.Dataclass)}/{Wire.Name(function)}/$entityset/{on.Id}", args ?? [], ct);
    /// <summary>Run an exposed function of a shared singleton.</summary>
    public Task<JsonElement> CallSingletonAsync(string singleton, string function, object?[]? args = null, CancellationToken ct = default) =>
        InvokeAsync($"$singleton/{Wire.Name(singleton)}/{Wire.Name(function)}", args ?? [], ct);

    /// <summary>Turn an entity returned by a function into a Row.</summary>
    public Task<Row> ToRowAsync(JsonElement entity, CancellationToken ct = default)
    {
        var c = entity.At("__DATACLASS").Text() is { Length: > 0 } d ? d : entity.At("__entityModel").Text();
        return c == "" ? throw new UsageException("this is not an entity") : RowAsync(c, entity, null, ct);
    }

    /// <summary>Cleanup only: a set that is not released expires by itself.</summary>
    internal async Task ReleaseSetAsync(string dataclass, string id)
    {
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var c = Wire.Name(dataclass);
        try
        {
            if (!oldRelease)
                try
                {
                    await RequestAsync(Request.Post($"{c}/$entityset/$release", [], new JsonArray(id)) with { Renew = false }, limit.Token).ConfigureAwait(false);
                    return;
                }
                catch (ServerException e) when (e is not AuthException) { oldRelease = true; }      // added in 4D 21 R4
            await RequestAsync(Request.Get($"{c}/$entityset/{id}", ["$method=release"]) with { Renew = false }, limit.Token).ConfigureAwait(false);
        }
        catch (Exception e) when (e is OrdaException or OperationCanceledException or ObjectDisposedException) { }
    }
}
