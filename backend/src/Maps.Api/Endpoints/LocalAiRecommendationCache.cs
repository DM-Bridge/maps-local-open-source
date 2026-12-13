using System.Security.Cryptography;
using System.Text.Json;
using Microsoft.Extensions.Caching.Memory;

namespace Maps.Api.Endpoints;

internal sealed class LocalAiRecommendationCache : IDisposable
{
    readonly MemoryCache cache = new(new MemoryCacheOptions { SizeLimit = 128 });

    internal static void Scope(HttpContext context, string scope) =>
        context.Items[typeof(LocalAiRecommendationCache)] = scope;

    internal static string? ScopeFor(HttpContext context) => context.Items[typeof(LocalAiRecommendationCache)] as string;

    internal static void IncludeReferences(HttpContext context, object references)
    {
        if (ScopeFor(context) is not { } scope) return;
        var fingerprint = Convert.ToHexString(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(references)));
        Scope(context, $"{scope}:{fingerprint}");
    }

    internal bool TryGet(string key, out string? value) => cache.TryGetValue(key, out value);

    internal void Save(string key, string response) => cache.Set(key, response,
        new MemoryCacheEntryOptions { Size = 1, AbsoluteExpirationRelativeToNow = TimeSpan.FromMinutes(2) });

    public void Dispose() => cache.Dispose();
}
