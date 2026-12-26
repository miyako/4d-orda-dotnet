using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace Orda;

/// <summary>
/// Keeps 4D session cookies between processes, so each process does not take a licence.
/// Every server and login pair gets its own file, <c>path.&lt;id&gt;</c>. The id is derived from the full
/// credentials with a random key kept in <c>path.key</c>, so a wrong password can never find someone else's
/// session. A session is only written once 4D has accepted a request made with it.
/// </summary>
public sealed class FileSession(string path)
{
    internal async Task<SessionFile> OpenAsync(string identity, CancellationToken ct)
    {
        byte[] key;
        using (await SessionFile.LockAsync(path + ".lock", ct).ConfigureAwait(false))
        {
            if (!File.Exists(path + ".key")) SessionFile.Write(path + ".key", RandomNumberGenerator.GetBytes(32));
            key = File.ReadAllBytes(path + ".key");
        }
        var id = Rfc2898DeriveBytes.Pbkdf2(Encoding.UTF8.GetBytes(identity), key, 20000, HashAlgorithmName.SHA256, 16);
        var name = Convert.ToHexString(id).ToLowerInvariant();
        return new SessionFile($"{path}.{name}", $"{path}.lock{name[0]}");
    }
}

internal sealed class SessionFile(string path, string lockPath)
{
    public Dictionary<string, string> Load()
    {
        try { return JsonSerializer.Deserialize<Dictionary<string, string>>(File.ReadAllBytes(path)) ?? []; }
        catch (Exception e) when (e is IOException or JsonException or UnauthorizedAccessException) { return []; }
    }

    /// <summary>A failure here only costs a login next time.</summary>
    public void Save(Dictionary<string, string> cookies)
    {
        try { Write(path, JsonSerializer.SerializeToUtf8Bytes(cookies)); }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException) { }
    }

    public void Clear() => File.Delete(path);

    /// <summary>Held while logging in, so that one worker logs in and the others reuse its session.</summary>
    public Task<IDisposable> LockAsync(CancellationToken ct) => LockAsync(lockPath, ct);

    public static async Task<IDisposable> LockAsync(string file, CancellationToken ct)
    {
        var directory = Path.GetDirectoryName(Path.GetFullPath(file));
        if (!Directory.Exists(directory)) throw new UsageException($"cannot use session files: there is no folder {directory}");
        while (true)
        {
            try { return new FileStream(file, Private(FileMode.OpenOrCreate)); }
            catch (IOException) { await Task.Delay(15, ct).ConfigureAwait(false); }        // held by another worker
            catch (UnauthorizedAccessException e) { throw new UsageException("cannot use session files: " + e.Message); }
        }
    }

    private static FileStreamOptions Private(FileMode mode)
    {
        var o = new FileStreamOptions { Mode = mode, Access = FileAccess.ReadWrite, Share = FileShare.None };
        if (!OperatingSystem.IsWindows()) o.UnixCreateMode = UnixFileMode.UserRead | UnixFileMode.UserWrite;
        return o;
    }

    public static void Write(string path, byte[] data)
    {
        var tmp = $"{path}.{Guid.NewGuid():N}";
        using (var f = new FileStream(tmp, Private(FileMode.CreateNew))) f.Write(data);
        File.Move(tmp, path, overwrite: true);
    }
}
