using System.Diagnostics;
using System.Text.Json;
using Maps.Api.Data;

namespace Maps.Api.Endpoints;

internal static class LocalReferenceSearch
{
    internal sealed record Term(string Label, string? PhysicalName, string Scope, string? ReferenceId = null, string? Edition = null);
    internal sealed record CatalogColumn(string Key, string Concept, string Query);

    internal static async Task<JsonElement> SendAsync(HttpContext context, string route, object payload)
    {
        var settings = context.RequestServices.GetRequiredService<IConfiguration>();
        if (!AiChatCompletion.TryLocalEndpoint(settings["Ai:LocalSearchEndpoint"], "ai-search", out var endpoint))
            throw new InvalidOperationException("The local search endpoint is unavailable.");
        var started = Stopwatch.GetTimestamp();
        var client = context.RequestServices.GetRequiredService<IHttpClientFactory>().CreateClient("maps-local-search");
        try
        {
            using var response = await client.PostAsJsonAsync(new Uri(endpoint, route), payload, context.RequestAborted);
            response.EnsureSuccessStatusCode();
            using var document = await response.Content.ReadFromJsonAsync<JsonDocument>(cancellationToken: context.RequestAborted);
            if (document?.RootElement.ValueKind != JsonValueKind.Object)
                throw new InvalidOperationException("Invalid local search response.");
            return document.RootElement.Clone();
        }
        finally { LocalAiMetrics.For(context)?.Search(Stopwatch.GetElapsedTime(started)); }
    }

    internal static bool IsUnavailable(HttpContext context, Exception error) => !context.RequestAborted.IsCancellationRequested &&
        error is HttpRequestException or OperationCanceledException or JsonException or InvalidOperationException;

    internal static async Task<TargetPublicSearch.CatalogResult> PublicAsync(HttpContext context, string kind,
        string query, int skip, int top, IReadOnlyList<string>? exact = null, IReadOnlyList<string>? ids = null)
    {
        try
        {
            var response = await SendAsync(context, "public/search", new { kind, query, skip, top, exact, ids });
            if (!response.TryGetProperty("rows", out var rows) || rows.ValueKind != JsonValueKind.Array || rows.GetArrayLength() > top ||
                !response.TryGetProperty("total", out var count) || !count.TryGetInt64(out var total) || total < 0)
                return new("unavailable", 0, []);
            return new("ok", total, rows.EnumerateArray().ToArray());
        }
        catch (Exception ex) when (IsUnavailable(context, ex)) { return new("unavailable", 0, []); }
    }

    internal static async Task<IReadOnlyDictionary<string, Term[]>?> ContextAsync(HttpContext context,
        IEnumerable<string> names, Guid? companyId)
    {
        var config = context.RequestServices.GetRequiredService<IConfiguration>();
        if (!AiChatCompletion.IsLocal(config) || !config.GetValue("Ai:SearchEnabled", true)) return null;

        // Only column names are sent. Exclude identifier-like text before retrieval as well as generation.
        var queries = names.Select(name => name.Split('.')[^1].Trim())
            .Where(name => name.Length is > 0 and <= 128 && !AgentQuestionPrivacy.ContainsIdentifier(name))
            .Distinct(StringComparer.Ordinal).ToArray();
        var result = new Dictionary<string, Term[]>(StringComparer.Ordinal);
        if (queries.Length == 0) return result;
        if (!config.GetValue("Ai:ProjectDictionarySearchEnabled", false)) companyId = null;

        try
        {
            var response = await SendAsync(context, "mapping/context", new { queries, companyId });
            if (!response.TryGetProperty("entries", out var entries) || entries.ValueKind != JsonValueKind.Array ||
                entries.GetArrayLength() != queries.Length)
                throw new InvalidOperationException("Invalid reference context response.");
            var projects = companyId is { } company
                ? await MapsDictionaryEndpoints.ReadProjectTermsAsync(context.RequestServices.GetRequiredService<MapsDbContext>(),
                    company, context.RequestAborted) : null;
            foreach (var entry in entries.EnumerateArray())
            {
                var query = TargetPublicSearch.Text(entry, "query");
                if (query is null || !queries.Contains(query, StringComparer.Ordinal) || result.ContainsKey(query) ||
                    !entry.TryGetProperty("public", out var publicRows) || publicRows.ValueKind != JsonValueKind.Array ||
                    !entry.TryGetProperty("project", out var projectRows) || projectRows.ValueKind != JsonValueKind.Array ||
                    publicRows.GetArrayLength() > 2 || projectRows.GetArrayLength() > 2)
                    throw new InvalidOperationException("Invalid reference context entry.");
                var terms = publicRows.EnumerateArray().Select(TargetPublicSearch.VerifiedLocalTerm).OfType<Term>().Take(1);
                var projectTerms = projectRows.EnumerateArray().Select(row => TargetPublicSearch.Text(row, "reference_id"))
                    .Where(id => id is not null && projects?.ContainsKey(id) == true)
                    .Select(id => projects![id!]).Take(1).Select(row => new Term(row.Label, row.PhysicalName, "project_standard", row.Id, row.Revision));
                result.Add(query, terms.Concat(projectTerms).ToArray());
            }
            return result;
        }
        catch (Exception ex) when (IsUnavailable(context, ex)) { throw new AzureEvidenceUnavailableException(); }
    }

    internal static async Task<Dictionary<string, JsonElement[]>?> CatalogBatchAsync(HttpContext context,
        IReadOnlyCollection<CatalogColumn> columns)
    {
        try
        {
            var result = await SendAsync(context, "public/batch", new { columns });
            if (!result.TryGetProperty("entries", out var entries) || entries.ValueKind != JsonValueKind.Array ||
                entries.GetArrayLength() != columns.Count) return null;
            var ids = columns.Select(column => column.Key).ToHashSet(StringComparer.Ordinal);
            var rows = new Dictionary<string, JsonElement[]>(StringComparer.Ordinal);
            foreach (var entry in entries.EnumerateArray())
            {
                var id = TargetPublicSearch.Text(entry, "key");
                if (id is null || !ids.Remove(id) || !entry.TryGetProperty("rows", out var values) ||
                    values.ValueKind != JsonValueKind.Array || values.GetArrayLength() > 8) return null;
                rows.Add(id, values.EnumerateArray().ToArray());
            }
            return rows;
        }
        catch (Exception ex) when (IsUnavailable(context, ex)) { return null; }
    }
}
