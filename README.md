# ORDA for .NET

Query and update a 4D datastore from C#, F# or VB, over REST. PDO-style API, 4D query syntax, no SQL.
**Unofficial; not affiliated with 4D.** Prototype: not yet verified against a real 4D server.

.NET 8 or later, no packages. Not an ADO.NET provider: it does not work under Entity Framework or Dapper. Replace
`YourName` in `src/Orda/Orda.csproj` before publishing.

```csharp
using Orda;

await using var db = await Connection.OpenAsync("https://host", new ConnectionOptions {
    Credentials = new { name = "Henry", password }, Session = new FileSession("4d-session") });

var q = new Query("salary > :min AND employer.name === :co", new { min = 20000, co = "Acme" }) {
    Columns = ["ID", "lastName", "employer.name"], Order = "lastName" };
await foreach (var row in await db.QueryAsync("Employee", q))
    Console.WriteLine(row.Get<string>("lastName"));

var one = await db.GetAsync("Employee", 42);
try { one = await db.UpdateAsync(one, new { salary = 52000 }); }
catch (StaleEntityException) { /* someone saved it first */ }

await using var rich = await db.SelectAsync("Employee", new Query("salary > 20000"));   // kept on the server
await using var both = await rich.IntersectionAsync(paris);   // also Union, Difference, Filter, OrderBy, Intersects
```

- A `Connection` is safe for concurrent use.
- `Timeout` does not apply to file transfers: limit those with a `CancellationToken`.
- Anonymous objects are read by reflection. If you publish trimmed or ahead-of-time compiled, pass dictionaries;
  that has not been tested.
- In 4D: enable *Expose as REST server*, use force login, and write an exposed `authentify()` that calls
  `Session.setPrivileges()`. Without force login, every exposed table is open to anyone.
- `=` treats `@` as a wildcard, even in bound values. Use `===` for exact matches.
- 4D has no standard "wrong password" reply. Check the login result, or expect an authentication error from the first
  read.
- In services, pass a saved session, so that workers share one 4D session and licence. Each server and login gets its
  own file beside the path you give. Keep that folder private: the files are logins. With a saved session, login
  happens at the first request that needs it, not when connecting.
- The protocol rules, limits and open questions are in [`4d-orda-spec`](https://github.com/miyako/4d-orda-spec).

## Tests

    dotnet run --project tests/Orda.Tests        # also needs python3, for the mock server

`tests/Orda.Tests/spec/` is a copy of `conformance/` from [`4d-orda-spec`](https://github.com/miyako/4d-orda-spec).
