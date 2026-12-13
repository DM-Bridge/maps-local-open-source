using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using Azure.Core;
using Azure.Identity;

namespace Maps.Api.Endpoints;

internal static class AiChatCompletion
{
    internal enum Provider { Azure, Ollama, OpenAi, Invalid }
    static readonly DefaultAzureCredential Credential = new();
    static readonly TokenRequestContext AzureScope = new(["https://cognitiveservices.azure.com/.default"]);
    static readonly JsonSerializerOptions LocalPromptJson = new() { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    internal static bool IsLocal(IConfiguration settings) =>
        !string.IsNullOrWhiteSpace(settings["Local:WorkerUrl"]) ||
        !string.IsNullOrWhiteSpace(settings["Ai:LocalSearchEndpoint"]) || Selected(settings) == Provider.Ollama;

    internal static Provider Selected(IConfiguration settings) => settings["Ai:Provider"]?.Trim().ToLowerInvariant() switch
    {
        "openai" => Provider.OpenAi,
        "ollama" => Provider.Ollama,
        "azure" => Provider.Azure,
        null or "" => string.IsNullOrWhiteSpace(settings["Local:WorkerUrl"]) ? Provider.Azure : Provider.Ollama,
        _ => Provider.Invalid,
    };

    internal static bool TryLocalEndpoint(string? value, string service, out Uri endpoint)
    {
        if (Uri.TryCreate(value, UriKind.Absolute, out var uri) &&
            uri.Scheme is "http" or "https" && uri.PathAndQuery == "/" &&
            uri.UserInfo.Length == 0 && uri.Fragment.Length == 0 &&
            (uri.IsLoopback || uri.Host == service || uri.Host == "host.docker.internal"))
        {
            endpoint = uri;
            return true;
        }
        endpoint = null!;
        return false;
    }

    internal static async Task<string> CompleteAsync(HttpContext context, object[] messages, int tokens,
        int azureTimeoutSeconds, bool json = true, Func<string, bool>? validateCache = null)
    {
        var settings = context.RequestServices.GetRequiredService<IConfiguration>();
        var provider = Selected(settings);
        if (provider == Provider.OpenAi)
            return await context.RequestServices.GetRequiredService<OpenAiResponsesProvider>()
                .CompleteAsync(context, settings, messages, tokens, json, validateCache);
        if (provider == Provider.Invalid) throw new AzureEvidenceUnavailableException();
        var local = provider == Provider.Ollama;
        var model = settings[local ? "Ai:OllamaModel" : "Ai:OpenAiDeployment"];
        if (string.IsNullOrWhiteSpace(model) || model.Length > 128 ||
            model.Any(c => !(char.IsLetterOrDigit(c) || c is '-' or '_' or '.' || local && c is ':' or '/')))
            throw new AzureEvidenceUnavailableException();

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(context.RequestAborted);
        try
        {
            var client = context.RequestServices.GetRequiredService<IHttpClientFactory>()
                .CreateClient(local ? "maps-ollama" : "maps-openai");
            LocalAiRecommendationCache? cache = null;
            string? cacheKey = null;
            string? modelDigest = null;
            Uri? localEndpoint = null;
            var stream = local && LocalAiProgress.IsStreaming(context);
            timeout.CancelAfter(TimeSpan.FromSeconds(local
                ? Math.Clamp(settings.GetValue("Ai:OllamaTimeoutSeconds", 300), 5, 600)
                : azureTimeoutSeconds));
            using var request = new HttpRequestMessage(HttpMethod.Post, (Uri?)null);
            if (local)
            {
                if (!TryLocalEndpoint(settings["Ai:OllamaEndpoint"], "ollama", out var endpoint))
                    throw new AzureEvidenceUnavailableException();
                localEndpoint = endpoint;
                request.RequestUri = new(endpoint, "api/chat");
                var localMessages = messages.Select(message => FormatMessage(message, external: false)).ToArray();
                var maxContext = Math.Clamp(settings.GetValue("Ai:OllamaContextTokens", 8192), 2048, 32768);
                // Reserve a byte per prompt token plus chat-template overhead before shrinking the context.
                var required = localMessages.Sum(message => Encoding.UTF8.GetByteCount(message.Content)) + tokens + 256;
                var options = new
                {
                    temperature = Math.Clamp(settings.GetValue("Ai:OllamaTemperature", 0.0), 0, 2),
                    num_ctx = required <= 4096 ? Math.Min(4096, maxContext) : maxContext,
                    num_predict = tokens,
                };
                var formattedMessages = localMessages.Select(message => new { role = message.Role, content = message.Content }).ToArray();
                var think = settings.GetValue("Ai:OllamaThinking", false);
                var keepAlive = settings.GetValue("Ai:OllamaKeepAlive", "30s");
                if (json && validateCache is not null && LocalAiRecommendationCache.ScopeFor(context) is { } scope &&
                    settings.GetValue("Ai:RecommendationCache", true) &&
                    await DigestAsync(client, endpoint, model, timeout.Token) is { } digest)
                {
                    modelDigest = digest;
                    cache = context.RequestServices.GetService<LocalAiRecommendationCache>();
                    cacheKey = Convert.ToHexString(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(
                        new { scope, endpoint, model, digest, formattedMessages, think, options, embeddingEdition = settings["Ai:EmbeddingEdition"] })));
                    if (cache?.TryGet(cacheKey, out var previous) == true && previous is not null)
                    {
                        LocalAiMetrics.For(context)?.Cached();
                        return previous;
                    }
                }
                request.Content = json
                    ? JsonContent.Create(new { model, messages = formattedMessages, stream, think, format = "json", options, keep_alive = keepAlive })
                    : JsonContent.Create(new { model, messages = formattedMessages, stream, think, options, keep_alive = keepAlive });
            }
            else
            {
                var endpoint = settings["Ai:OpenAiEndpoint"];
                if (!AzureOpenAiEvidenceAssistant.IsValidEndpoint(endpoint))
                    throw new AzureEvidenceUnavailableException();
                request.RequestUri = new Uri(new Uri(endpoint!), "openai/v1/chat/completions");
                var credential = context.RequestServices.GetService<TokenCredential>() ?? Credential;
                var token = await credential.GetTokenAsync(AzureScope, timeout.Token);
                request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token.Token);
                request.Content = JsonContent.Create(new { model, messages, max_completion_tokens = tokens });
            }

            using var response = await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, timeout.Token);
            response.EnsureSuccessStatusCode();
            if (stream)
            {
                var streamedAnswer = await ReadStreamAsync(context, response, timeout.Token);
                if (cacheKey is not null && cache is not null && validateCache!(streamedAnswer) &&
                    await DigestAsync(client, localEndpoint!, model, timeout.Token) == modelDigest)
                    cache.Save(cacheKey, streamedAnswer);
                return streamedAnswer;
            }
            using var document = await response.Content.ReadFromJsonAsync<JsonDocument>(cancellationToken: timeout.Token);
            var root = document?.RootElement ?? default;
            if (root.ValueKind != JsonValueKind.Object) throw new AzureEvidenceUnavailableException();
            if (local) LocalAiMetrics.For(context)?.Inference(root);
            if (local && (!root.TryGetProperty("done", out var done) || done.ValueKind != JsonValueKind.True ||
                TargetPublicSearch.Text(root, "done_reason") == "length"))
                throw new AzureEvidenceUnavailableException();
            if (!local)
            {
                if (!root.TryGetProperty("choices", out var choices) || choices.ValueKind != JsonValueKind.Array ||
                    choices.GetArrayLength() == 0 || choices[0].ValueKind != JsonValueKind.Object)
                    throw new AzureEvidenceUnavailableException();
                root = choices[0];
            }
            var answer = root.TryGetProperty("message", out var message)
                ? TargetPublicSearch.Text(message, "content") : null;
            if (string.IsNullOrWhiteSpace(answer)) throw new AzureEvidenceUnavailableException();
            if (cacheKey is not null && cache is not null && validateCache!(answer) &&
                await DigestAsync(client, localEndpoint!, model, timeout.Token) == modelDigest)
                cache.Save(cacheKey, answer);
            return answer;
        }
        catch (Exception ex) when (!context.RequestAborted.IsCancellationRequested &&
            ex is HttpRequestException or OperationCanceledException or AuthenticationFailedException or
            JsonException or InvalidOperationException or FormatException)
        {
            throw new AzureEvidenceUnavailableException();
        }
    }

    static async Task<string?> DigestAsync(HttpClient client, Uri endpoint, string model, CancellationToken ct)
    {
        try
        {
            using var response = await client.GetAsync(new Uri(endpoint, "api/tags"), ct);
            if (!response.IsSuccessStatusCode) return null;
            using var document = await response.Content.ReadFromJsonAsync<JsonDocument>(cancellationToken: ct);
            if (document?.RootElement.ValueKind != JsonValueKind.Object ||
                !document.RootElement.TryGetProperty("models", out var models) || models.ValueKind != JsonValueKind.Array)
                return null;
            var row = models.EnumerateArray().FirstOrDefault(row => TargetPublicSearch.Text(row, "name") == model);
            return TargetPublicSearch.Text(row, "digest");
        }
        catch (Exception ex) when (ex is HttpRequestException or JsonException or OperationCanceledException) { return null; }
    }

    static async Task<string> ReadStreamAsync(HttpContext context, HttpResponseMessage response, CancellationToken ct)
    {
        using var source = new StreamReader(await response.Content.ReadAsStreamAsync(ct));
        var result = new StringBuilder();
        var fragments = 0;
        while (await source.ReadLineAsync(ct) is { } line)
        {
            using var document = JsonDocument.Parse(line);
            var root = document.RootElement;
            if (root.TryGetProperty("message", out var message) && TargetPublicSearch.Text(message, "content") is { Length: > 0 } text)
            {
                result.Append(text);
                if (result.Length > 64_000) throw new AzureEvidenceUnavailableException();
                if (++fragments == 1 || fragments % 24 == 0)
                    await LocalAiProgress.ReportAsync(context, "generation", fragments);
            }
            if (!root.TryGetProperty("done", out var done) || done.ValueKind != JsonValueKind.True) continue;
            LocalAiMetrics.For(context)?.Inference(root);
            if (TargetPublicSearch.Text(root, "done_reason") == "length" || result.Length == 0)
                throw new AzureEvidenceUnavailableException();
            return result.ToString();
        }
        throw new AzureEvidenceUnavailableException();
    }

    internal static (string? Role, string Content) FormatMessage(object message, bool external)
    {
        var value = JsonSerializer.SerializeToElement(message);
        var role = TargetPublicSearch.Text(value, "role");
        var content = TargetPublicSearch.Text(value, "content") ?? "";
        if (role == "user" && JsonNode.Parse(content) is { } prompt)
        {
            Mask(prompt, external);
            content = prompt.ToJsonString(LocalPromptJson);
        }
        return (role, content);
    }

    static readonly HashSet<string> ExternalOmissions = new(StringComparer.OrdinalIgnoreCase)
    {
        "customerMetadata", "businessDefinition", "customerProvidedContext", "recentTurns", "metadata", "definition",
        "proposedTransform", "transform", "codeMappingRule",
    };

    static void Mask(JsonNode node, bool external)
    {
        if (node is JsonObject obj)
        {
            foreach (var (key, child) in obj.ToArray())
            {
                if ((external && (ExternalOmissions.Contains(key) || OpenAiResponsesProvider.IsPrivate(key))) ||
                    AgentQuestionPrivacy.ContainsIdentifier(key)) obj.Remove(key);
                else if (Sensitive(child, external)) obj[key] = "[REDACTED]";
                else if (child is not null) Mask(child, external);
            }
        }
        else if (node is JsonArray array)
        {
            for (var i = 0; i < array.Count; i++)
            {
                if (Sensitive(array[i], external)) array[i] = "[REDACTED]";
                else if (array[i] is { } child) Mask(child, external);
            }
        }
    }

    static bool Sensitive(JsonNode? node, bool external) => node is JsonValue value &&
        value.TryGetValue<string>(out var text) && (external ? OpenAiResponsesProvider.IsPrivate(text) : AgentQuestionPrivacy.ContainsIdentifier(text));
}
