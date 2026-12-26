using System.Text.Json;

namespace Orda;

public class OrdaException(string message, Exception? inner = null) : Exception(message, inner);

/// <summary>The call was wrong; nothing was sent.</summary>
public class UsageException(string message) : OrdaException(message);

/// <summary>No usable response. A write may or may not have been applied.</summary>
public class NetworkException(string message, Exception? inner = null) : OrdaException(message, inner);

/// <summary>One entry of 4D's <c>__ERROR</c> list.</summary>
public sealed record ServerMessage(string Message, string Component, long Code);

public class ServerException(string message, int httpStatus, IReadOnlyList<ServerMessage> errors, JsonElement payload)
    : OrdaException(message)
{
    public int HttpStatus { get; } = httpStatus;
    public IReadOnlyList<ServerMessage> Errors { get; } = errors;
    /// <summary>The first 4D error code, or null.</summary>
    public long? ErrorCode => Errors.Count > 0 ? Errors[0].Code : null;
    /// <summary>The decoded response.</summary>
    public JsonElement Payload { get; } = payload;

    /// <summary>Report a failure held in a response. An HTTP 200 can still carry <c>__ERROR</c>.</summary>
    internal static void Check(int status, JsonElement body)
    {
        var items = body.Items().ToList();
        if (body.ValueKind != JsonValueKind.Array) items = [body, .. body.At("__ENTITIES").Items()];
        foreach (var item in items)
        {
            var errors = item.At("__ERROR").Items()
                .Select(e => new ServerMessage(e.At("message").Text(), e.At("componentSignature").Text(), e.At("errCode").Long())).ToList();
            var st = item.At("__STATUS");
            var code = st.At("status");
            var success = st.At("success").ValueKind switch
            {
                JsonValueKind.True => true,
                JsonValueKind.False => false,
                _ => code.ValueKind == JsonValueKind.Undefined,
            };
            if (errors.Count == 0 && success) continue;
            var message = string.Join("; ", errors.Select(e => e.Message));
            if (message == "") message = st.At("statusText").Text() is { Length: > 0 } t ? t : "4D error";
            if (code.Long() == 2 || errors.Any(e => e.Code == 1263)) throw new StaleEntityException(message, status, errors, body);
            if (code.Long() == 3) throw new LockedException(message, status, errors, body);
            throw Of(message, status, errors, body);
        }
        if (status != 200) throw Of($"HTTP {status} from 4D", status, [], body);
    }

    private static ServerException Of(string message, int status, List<ServerMessage> errors, JsonElement body) => status switch
    {
        401 => new AuthException(message, status, errors, body),
        402 => new NoLicenseException(message, status, errors, body),
        _ => new ServerException(message, status, errors, body),
    };
}

/// <summary>401: guest session, expired session, or missing privilege.</summary>
public sealed class AuthException(string m, int s, IReadOnlyList<ServerMessage> e, JsonElement p) : ServerException(m, s, e, p);
/// <summary>402: no free session or licence on the server.</summary>
public sealed class NoLicenseException(string m, int s, IReadOnlyList<ServerMessage> e, JsonElement p) : ServerException(m, s, e, p);
/// <summary>Someone else saved the entity first (optimistic lock).</summary>
public sealed class StaleEntityException(string m, int s, IReadOnlyList<ServerMessage> e, JsonElement p) : ServerException(m, s, e, p);
/// <summary>The entity is locked by another session or process.</summary>
public sealed class LockedException(string m, int s, IReadOnlyList<ServerMessage> e, JsonElement p) : ServerException(m, s, e, p);
