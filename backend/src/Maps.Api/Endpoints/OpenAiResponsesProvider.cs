using System.Diagnostics;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using Maps.Api.Auth;
using Maps.Api.Data;
using Microsoft.EntityFrameworkCore;

namespace Maps.Api.Endpoints;

internal sealed class OpenAiResponsesProvider(OpenAiBudget budget, LocalAiRecommendationCache cache) : IDisposable
{
    static readonly Uri Endpoint = new("https://api.openai.com/v1/responses");
    static readonly Regex SensitiveText = new(@"\b[\w.+-]+@[\w.-]+\.[a-zA-Z]{2,}\b|\bsk-[a-zA-Z0-9_-]{12,}\b",
        RegexOptions.CultureInvariant, TimeSpan.FromMilliseconds(100));
    readonly SemaphoreSlim calls = new(1, 1);

    internal static void BindBatch(HttpContext context, Guid batchId) => context.Items[typeof(OpenAiResponsesProvider)] = batchId;

    internal static bool Enabled(IConfiguration settings) => settings.GetValue<bool>("Ai:OpenAiExternalEnabled") &&
        !string.IsNullOrWhiteSpace(settings["Ai:OpenAiApiKey"]);

    internal static bool IsAllowed(HttpContext context, IConfiguration settings)
    {
        if (!Enabled(settings) || !context.User.Identities.Any(identity => identity.IsAuthenticated) ||
            !context.User.IsInRole(Roles.Admin) ||
            context.Items[typeof(OpenAiResponsesProvider)] is not Guid batch || batch == Guid.Empty)
            return false;

        var configured = settings["Ai:OpenAiAllowedBatches"];
        // An empty list allows server-bound batches; a configured list remains an additional restriction.
        if (string.IsNullOrWhiteSpace(configured)) return true;
        var approved = configured.Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries);
        return approved.Length > 0 && approved.All(item => Guid.TryParseExact(item, "D", out var id) && id != Guid.Empty) &&
            approved.Any(item => Guid.ParseExact(item, "D") == batch);
    }

    internal static bool IsPrivate(string? value) => AgentQuestionPrivacy.ContainsIdentifier(value) ||
        !string.IsNullOrEmpty(value) && SensitiveText.IsMatch(value);

    internal async Task<string> CompleteAsync(HttpContext context, IConfiguration settings, object[] messages, int tokens,
        bool json, Func<string, bool>? validateCache)
    {
        if (!IsAllowed(context, settings)) throw new AzureEvidenceUnavailableException();
        var batch = (Guid)context.Items[typeof(OpenAiResponsesProvider)]!;
        var model = settings["Ai:OpenAiModel"] ?? "gpt-6-luna";
        var rate = model switch
        {
            "gpt-6-luna" => (Input: 0.10m, Output: 0.50m),
            "gpt-6.1-terra" => (Input: 1.00m, Output: 5.00m),
            _ => throw new AzureEvidenceUnavailableException(),
        };
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(context.RequestAborted);
        timeout.CancelAfter(TimeSpan.FromSeconds(Math.Clamp(settings.GetValue("Ai:OpenAiTimeoutSeconds", 90), 5, 300)));
        var ct = timeout.Token;
        try
        {
            var db = context.RequestServices.GetService<MapsDbContext>();
            if (db is null || !await db.Batches.AsNoTracking().AnyAsync(row => row.Id == batch &&
                row.FinishedAt == null && row.RejectedAt == null, ct))
                throw new AzureEvidenceUnavailableException();

            var input = messages.Select(message => AiChatCompletion.FormatMessage(message, external: true))
                .Select(message => new { role = message.Role, content = message.Content }).ToArray();
            // Bytes plus framing overestimate the input tokens and reserve spend before dispatch.
            var maximumInput = input.Sum(message => Encoding.UTF8.GetByteCount(message.content)) + 256;
            if (maximumInput > Math.Clamp(settings.GetValue("Ai:OpenAiMaxInputBytes", 8000), 1024, 32000))
                throw new AzureEvidenceUnavailableException();
            var maximumOutput = Math.Min(tokens, Math.Clamp(settings.GetValue("Ai:OpenAiMaxOutputTokens", 2000), 256, 8000));
            var stream = LocalAiProgress.IsStreaming(context);
            var cacheKey = json && validateCache is not null && settings.GetValue("Ai:RecommendationCache", true) &&
                LocalAiRecommendationCache.ScopeFor(context) is { } scope
                ? Convert.ToHexString(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new
                {
                    provider = "openai", model, revision = settings["Ai:OpenAiModelEdition"], input, maximumOutput, batch, scope,
                    embedding = settings["Ai:EmbeddingEdition"],
                }))) : null;

            await calls.WaitAsync(ct);
            try
            {
                if (cacheKey is not null && cache.TryGet(cacheKey, out var saved) && saved is not null)
                {
                    LocalAiMetrics.For(context)?.Cached();
                    return saved;
                }
                var estimate = (maximumInput * rate.Input + maximumOutput * rate.Output) / 1_000_000;
                if (!budget.TryReserve(context, estimate)) throw new AzureEvidenceUnavailableException();
                using var request = new HttpRequestMessage(HttpMethod.Post, Endpoint);
                request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", settings["Ai:OpenAiApiKey"]);
                request.Content = JsonContent.Create(new
                {
                    model, input, store = false, stream, max_output_tokens = maximumOutput,
                    reasoning = new { effort = "none" },
                    text = new { format = new { type = json ? "json_object" : "text" } },
                });
                var started = Stopwatch.GetTimestamp();
                using var response = await context.RequestServices.GetRequiredService<IHttpClientFactory>().CreateClient("maps-openai-public")
                    .SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct);
                response.EnsureSuccessStatusCode();
                var result = stream ? await ReadStreamAsync(context, response, ct) : await ReadResponseAsync(response, ct);
                var usage = result.TryGetProperty("usage", out var counts) ? counts : default;
                var inputTokens = ReadCount(usage, "input_tokens");
                var outputTokens = ReadCount(usage, "output_tokens");
                LocalAiMetrics.For(context)?.CloudInference(Stopwatch.GetElapsedTime(started), inputTokens, outputTokens,
                    (inputTokens * rate.Input + outputTokens * rate.Output) / 1_000_000);
                var answer = Parse(result);
                if (cacheKey is not null && validateCache!(answer)) cache.Save(cacheKey, answer);
                return answer;
            }
            finally { calls.Release(); }
        }
        catch (Exception ex) when (!context.RequestAborted.IsCancellationRequested && ex is
            HttpRequestException or OperationCanceledException or JsonException or InvalidOperationException or
            IOException or UnauthorizedAccessException or RegexMatchTimeoutException or FormatException)
        { throw new AzureEvidenceUnavailableException(); }
    }

    static long ReadCount(JsonElement row, string name) => row.ValueKind == JsonValueKind.Object &&
        row.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.Number && value.TryGetInt64(out var count) && count >= 0 ? count : 0;

    static async Task<JsonElement> ReadResponseAsync(HttpResponseMessage response, CancellationToken ct)
    {
        using var document = await response.Content.ReadFromJsonAsync<JsonDocument>(cancellationToken: ct);
        return document?.RootElement.Clone() ?? throw new AzureEvidenceUnavailableException();
    }

    static async Task<JsonElement> ReadStreamAsync(HttpContext context, HttpResponseMessage response, CancellationToken ct)
    {
        using var reader = new StreamReader(await response.Content.ReadAsStreamAsync(ct));
        var fragments = 0;
        while (await reader.ReadLineAsync(ct) is { } line)
        {
            if (!line.StartsWith("data: {", StringComparison.Ordinal)) continue;
            using var document = JsonDocument.Parse(line[6..]);
            var evt = document.RootElement;
            var kind = TargetPublicSearch.Text(evt, "type");
            if (kind is "response.completed" or "response.incomplete" or "response.failed" && evt.TryGetProperty("response", out var result))
                return result.Clone();
            if (kind == "response.output_text.delta" && (++fragments == 1 || fragments % 24 == 0))
                await LocalAiProgress.ReportAsync(context, "generation", fragments);
            if (kind == "error") break;
        }
        throw new AzureEvidenceUnavailableException();
    }

    internal static string Parse(JsonElement response)
    {
        if (TargetPublicSearch.Text(response, "status") != "completed" ||
            !response.TryGetProperty("output", out var output) || output.ValueKind != JsonValueKind.Array)
            throw new AzureEvidenceUnavailableException();
        var text = new StringBuilder();
        foreach (var item in output.EnumerateArray())
        {
            if (TargetPublicSearch.Text(item, "type") != "message" || TargetPublicSearch.Text(item, "role") != "assistant" ||
                !item.TryGetProperty("content", out var content) || content.ValueKind != JsonValueKind.Array) continue;
            foreach (var part in content.EnumerateArray())
            {
                var type = TargetPublicSearch.Text(part, "type");
                if (type == "refusal") throw new AzureEvidenceUnavailableException();
                if (type == "output_text") text.Append(TargetPublicSearch.Text(part, "text"));
                if (text.Length > 64_000) throw new AzureEvidenceUnavailableException();
            }
        }
        var answer = text.ToString();
        if (string.IsNullOrWhiteSpace(answer) || IsPrivate(answer)) throw new AzureEvidenceUnavailableException();
        return answer;
    }

    public void Dispose() => calls.Dispose();
}
