// dotnet run --project tests/Orda.Tests      (needs python3, for the mock server)
// A plain program, so that the repository has no package dependencies.
using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Nodes;
using Orda;

int checks = 0, failed = 0;
void Same<T>(string what, T want, T got)
{
    checks++;
    var (w, g) = (JsonSerializer.Serialize(want), JsonSerializer.Serialize(got));
    if (w != g) { failed++; Console.WriteLine($"FAIL {what}\n  want {w}\n  got  {g}"); }
}
async Task Fails<E>(string what, Func<Task> f) where E : Exception
{
    string got = "no exception";
    try { await f(); } catch (Exception e) { got = e.GetType().Name; if (e is not E) got += ": " + e.Message; else got = typeof(E).Name; }
    Same(what, typeof(E).Name, got);
}

var folder = Path.Combine(AppContext.BaseDirectory, "spec");
var v = JsonSerializer.Deserialize<JsonElement>(File.ReadAllText(Path.Combine(folder, "vectors.json")));
IEnumerable<JsonElement> Cases(string name) => v.GetProperty(name).EnumerateArray();
string S(JsonElement e, string p) => e.GetProperty(p).ToString();
object? Params(JsonElement c) => c.GetProperty("params").ValueKind == JsonValueKind.Null ? null : c.GetProperty("params");

foreach (var c in Cases("bind")) Same(S(c, "name"), S(c, "query"), Wire.Bind(S(c, "filter"), Params(c)));
foreach (var c in Cases("bind_errors")) await Fails<UsageException>(S(c, "name"), () => { Wire.Bind(S(c, "filter"), Params(c)); return Task.CompletedTask; });
foreach (var c in Cases("entity_path")) Same(S(c, "name"), S(c, "path"), Wire.EntityPath(S(c, "dataclass"), S(c, "key"), S(c, "style") == "bracket"));
foreach (var c in Cases("decode_date")) Same("decode " + S(c, "in"), c.GetProperty("out").GetString(), Wire.ParseDate(c.GetProperty("in").GetString())?.ToString("yyyy-MM-dd"));
foreach (var c in Cases("encode_date")) Same("encode " + S(c, "in"), S(c, "out"), Wire.WireDate(DateOnly.Parse(S(c, "in"))));
foreach (var c in Cases("errors"))
{
    var want = c.GetProperty("raises").GetString() is { } r ? r.Replace("Error", "Exception") : null;
    string? got = null;
    try { ServerException.Check(c.GetProperty("status").GetInt32(), c.GetProperty("body")); } catch (OrdaException e) { got = e.GetType().Name; }
    Same(S(c, "name"), want, got);
}

ConnectionOptions Login(string name, string password, FileSession? s = null) => new() { Credentials = new { name, password }, Session = s };
long[] Span(int from, int to) => (from <= to ? Enumerable.Range(from, to - from + 1) : Enumerable.Range(to, from - to + 1).Reverse()).Select(i => (long)i).ToArray();
async Task<long[]> Ids(Task<Rows> rows) => (await (await rows).ToListAsync()).Select(r => r.Get<long>("ID")).ToArray();

foreach (var flag in new[] { "", "--legacy" })
{
    using var process = Process.Start(new ProcessStartInfo("python3", [Path.Combine(folder, "mock4d.py"), "0", .. flag == "" ? Array.Empty<string>() : [flag]]) { RedirectStandardOutput = true })!;
    try
    {
        var url = process.StandardOutput.ReadLine()!.Split(' ')[^1];
        using var web = new HttpClient();
        async Task<int> Control(string what, string read = "seats") => JsonSerializer.Deserialize<JsonElement>(await web.GetStringAsync($"{url}/mock/{what}")).GetProperty(read).GetInt32();
        await using var db = await Connection.OpenAsync(url, Login("Henry", "123"));
        string T(string what) => $"{flag} {what}";

        // reading
        await using (var rows = await db.QueryAsync("Employee", new Query("salary > :min", new { min = 2000 }) { Page = 10, Order = "salary desc", Columns = ["ID", "lastName", "employer.name", "hired"] }))
        {
            Same(T("count"), 23, rows.Count);
            var first = (await rows.ReadAsync())!;
            Same<object>(T("columns"), new object?[] { 25, "Smith", "Globex", new DateOnly(2020, 2, 25) }, first.Columns.Select(c => first[c]).ToArray());
            Same(T("order kept across pages"), Span(24, 3), await Ids(Task.FromResult(rows)));
        }
        Same(T("limit and offset"), Span(4, 13), await Ids(db.QueryAsync("Employee", new Query { Order = "ID", Limit = 10, Offset = 3, Page = 4 })));
        await foreach (var _ in await db.QueryAsync("Employee", new Query { Page = 3 })) break;
        Same(T("leaving a loop releases the set"), 0, await Control("state", "sets"));
        foreach (var n in new[] { "O'Reilly", "Quote\"d", "Élan", "Back\\" })
            Same(T("awkward value"), n, (await (await db.QueryAsync("Employee", "lastName = :1", new[] { n })).ToListAsync())[0].Get<string>("lastName"));
        Same(T("wildcard"), (25, 0), ((await db.QueryAsync("Employee", "email = :1", new[] { "@" })).Count, (await db.QueryAsync("Employee", "email === :1", new[] { "@" })).Count));
        Same(T("date parameter"), Span(7, 7), await Ids(db.QueryAsync("Employee", "hired = :d", new Dictionary<string, object> { ["d"] = new DateOnly(2020, 2, 7) })));
        var row = await db.GetAsync("Employee", 1);
        Same(T("unfetched relation"), new Ref("Company", "2"), row.Get<Ref>("employer")!);
        Same(T("null"), true, row["photo"] is null && row.Get<int?>("photo") is null);
        Same(T("numbers convert"), (1000, 1000m), (row.Get<int>("salary"), row.Get<decimal>("salary") is var m ? m : 0));
        Same(T("whole relation"), "Globex", (await db.GetAsync("Employee", 1, ["employer.*"])).Get<Row>("employer")!.Get<string>("name"));
        Same(T("1->N dates"), (12, new DateOnly(2020, 2, 2)), (await db.GetAsync("Company", 1, ["staff.hired"])).Get<List<object?>>("staff.hired") is var h ? (h!.Count, (DateOnly)h[0]!) : default);
        Same(T("deferred"), true, (await db.GetAsync("Company", 1))["staff"] is Deferred);
        Same(T("compute"), 6000, (await db.ComputeAsync("Employee", "salary", "sum", "salary <= :1", new[] { 3000 })).GetInt32());
        Same(T("distinct"), ["Acme", "Globex"], (await db.DistinctAsync("Company", "name")).Select(e => e.GetString()).ToArray());
        Same(T("explain"), 24, (await db.ExplainAsync("Employee", "salary > :1", new[] { 1000 })).Path.GetProperty("steps")[0].GetProperty("recordsfounds").GetInt32());
        await Fails<ServerException>(T("bad filter"), () => db.QueryAsync("Employee", "nope = 1"));
        await Fails<UsageException>(T("bad name"), () => db.QueryAsync("Emp/loyee"));
        await Fails<OperationCanceledException>(T("cancelled"), () => db.QueryAsync("Employee", ct: new CancellationToken(true)));

        // writing
        row = await db.InsertAsync("Employee", new { lastName = "New", hired = new DateOnly(2026, 12, 26), employer = new Ref(null, "1") });
        Same<object>(T("insert"), new object[] { new DateOnly(2026, 12, 26), new Ref("Company", "1") }, new[] { row["hired"], row["employer"] });
        var newer = await db.UpdateAsync(row, new { lastName = "Newer" });
        await Fails<StaleEntityException>(T("stale"), () => db.UpdateAsync(row, new { lastName = "Lost" }));
        await db.DeleteAsync(newer);
        await Fails<UsageException>(T("unknown attribute"), () => db.InsertAsync("Employee", new { nope = 1 }));
        var one = await db.GetAsync("Employee", 1);
        await Fails<ServerException>(T("atomic"), () => db.SaveManyAsync("Employee", [new(one, new { salary = 9 }), new(newer, new { salary = 9 })]));
        Same(T("rolled back"), 1000.0, (await db.GetAsync("Employee", 1)).Get<double>("salary"));
        Same(T("save many"), 2, (await db.SaveManyAsync("Employee", [new(one, new { salary = 1000 }), new(null, new { lastName = "Extra" })])).Count);
        one = await db.UpdateAsync(await db.GetAsync("Employee", 1), new { badge = long.MaxValue });
        Same(T("64-bit"), long.MaxValue, one.Get<long>("badge"));
        Same(T("64-bit parameter"), 1, (await db.QueryAsync("Employee", "badge = :1", new[] { 9007199254740995 })).Count);

        // selections
        Task<long[]> Read(Selection s) => Ids(s.RowsAsync(new Query { Columns = ["ID"], Page = 4 }));
        await using var rich = await db.SelectAsync("Employee", new Query("salary > :1 AND salary < 26000", new[] { 15000 }) { Order = "ID" });
        await using var acme = await db.SelectAsync("Employee", new Query("employer.name === :1", new[] { "Acme" }));
        for (var i = 0; i < 2; i++) Same(T("read a selection twice"), Span(16, 25), await Read(rich));
        await using (var both = await rich.IntersectionAsync(acme)) Same(T("intersection"), [16, 18, 20, 22, 24], await Read(both));
        await using (var rest = await rich.DifferenceAsync(acme)) Same(T("difference"), [17, 19, 21, 23, 25], await Read(rest));
        await using (var either = await rich.UnionAsync(acme)) Same(T("union"), acme.Count + 5, either.Count);
        await using (var poor = await db.SelectAsync("Employee", new Query("salary < 3000")))
            Same(T("intersects"), (true, false), (await rich.IntersectsAsync(acme), await rich.IntersectsAsync(poor)));
        await using (var back = await rich.OrderByAsync("ID desc")) Same(T("order, limit, offset"), [23, 22, 21], await Ids(back.RowsAsync(new Query { Limit = 3, Offset = 2, Page = 2 })));
        await using (var few = await rich.FilterAsync("ID <= :max", new { max = 17 })) Same(T("filter"), [16, 17], await Read(few));
        Same(T("function on a selection"), 10, (await db.CallAsync(rich, "headcount")).GetInt32());
        await db.DeleteAsync(await db.GetAsync("Employee", 20));
        await using (var clean = await rich.CleanAsync()) Same(T("deleted entity"), (10, 9, 9), (rich.Count, (await Read(rich)).Length, clean.Count));
        await using (var other = await db.SelectAsync("Company")) await Fails<UsageException>(T("mixed dataclasses"), () => acme.UnionAsync(other));
        Same(T("only two sets are still held"), 2, await Control("state", "sets"));
        await db.DeleteWhereAsync("Employee", "salary > :1", new[] { 19000 });
        Same(T("delete where"), 20, (await db.QueryAsync("Employee")).Count);
        await Fails<UsageException>(T("empty filter"), () => db.DeleteWhereAsync("Employee", " "));

        // functions and files
        Same(T("dataclass function"), 20, (await db.CallAsync("Employee.headcount")).GetInt32());
        Same(T("entity function"), "Employee 1", (await db.CallAsync(one, "describe")).GetString());
        Same(T("row argument"), """[{"__DATACLASS":"Employee","__ENTITY":true,"__KEY":"1"}]""", (await db.CallAsync("echo", [one])).GetRawText().Replace(" ", ""));
        var data = new byte[300000];
        new Random(4).NextBytes(data);
        var source = new MemoryStream([.. "skip"u8, .. data]) { Position = 4 };
        await Control("expire");        // the first upload is refused, and must be sent again whole
        one = await db.UpdateAsync(one, new { photo = await db.UploadAsync(source, image: true) });
        Same(T("upload leaves the stream open"), true, source.CanRead);
        var target = new MemoryStream();
        await db.DownloadAsync(one.Get<Deferred>("photo")!, target);
        Same(T("file round trip"), true, target.ToArray().AsSpan().SequenceEqual(data));
        await Fails<ServerException>(T("missing file"), () => db.DownloadAsync(new Deferred("/rest/Employee(999)/photo"), target));
        Same(T("no error page in the file"), data.Length, (int)target.Length);

        // sessions
        await Control("reset");
        await db.GetAsync("Employee", 1);
        var dir = Directory.CreateTempSubdirectory("orda");
        var keep = new FileSession(Path.Combine(dir.FullName, "s"));
        int Saved() => dir.GetFiles().Count(f => f.Name.Length == 34);
        Task<Connection> With(string name, string password) => Connection.OpenAsync(url, Login(name, password, keep));
        await (await With("Henry", "123")).CatalogAsync();
        Same(T("a guest read is not a login"), 0, Saved());
        for (var i = 0; i < 5; i++) { await using var c = await With("Henry", "123"); await c.GetAsync("Employee", 1); }
        Same(T("one shared session"), (1, 2), (Saved(), await Control("state")));
        await Fails<AuthException>(T("wrong password"), async () => await (await With("Henry", "wrong")).GetAsync("Employee", 1));
        Same(T("a failed login leaves nothing behind"), 1, Saved());
        await Fails<NoLicenseException>(T("another user needs another seat"), async () => await (await With("Alice", "123")).GetAsync("Employee", 1));
        row = await db.GetAsync("Employee", 1);
        await db.LockAsync(row);
        await Fails<LockedException>(T("locked"), async () => await (await With("Henry", "123")).UpdateAsync(row, new { salary = 5 }));
        await Control("expire");
        await Fails<AuthException>(T("lost locks are reported"), () => db.GetAsync("Employee", 1));
        foreach (var shared in new[] { true, false })
        {
            await Control("reset");
            var many = await Task.WhenAll(Enumerable.Range(0, 12).Select(_ => With("Henry", "123")));
            await Control("expire");
            await Task.WhenAll(many.Select(c => Task.Run(() => (shared ? c : db).GetAsync("Employee", 1))));
            Same(T("one login for twelve tasks"), 1, await Control("state"));
        }
        await Control("reset");
        var last = await With("Henry", "123");
        await last.GetAsync("Employee", 1);
        await last.LogoutAsync();
        Same(T("logout"), 0, Saved());
        Same(T("login result"), "Wrong password", (await Connection.OpenAsync(url, Login("x", "no"))).LoginResult!.Value.GetString());
        dir.Delete(true);
    }
    finally { process.Kill(); }
}

// a server that drops a kept-alive connection without answering: a write must be sent once, and reported
{
    using var process = Process.Start(new ProcessStartInfo("python3", [Path.Combine(folder, "drop.py")]) { RedirectStandardOutput = true, RedirectStandardError = true })!;
    var writes = new (string, Func<Connection, Task>)[]
    {
        ("function call", c => c.CallAsync("write", [1])),
        ("upload", c => c.UploadAsync(new MemoryStream([1, 2, 3]))),
        ("delete where", c => c.DeleteWhereAsync("Employee", "salary > 1")),     // no body: .NET would send these again
        ("logout", c => c.LogoutAsync()),
    };
    try
    {
        var url = "http://127.0.0.1:" + process.StandardOutput.ReadLine();
        foreach (var (what, write) in writes)
        {
            await using var db = await Connection.OpenAsync(url);
            await db.CatalogAsync();        // leaves a connection open
            await Fails<NetworkException>("lost write: " + what, () => write(db));
        }
    }
    finally { process.Kill(); }
    Same("lost writes are sent once", writes.Length, process.StandardError.ReadToEnd().Split("POST ").Length - 1);
}

await Fails<NetworkException>("no server", () => Connection.OpenAsync("http://127.0.0.1:1", Login("a", "b")));
await Fails<UsageException>("credentials in the URL", () => Connection.OpenAsync("http://user:pass@host"));
Console.WriteLine($"{checks - failed}/{checks} checks passed");
return failed == 0 ? 0 : 1;
