using System.Diagnostics;
using System.Globalization;
using System.Text.Json;

namespace Maps.Api.Endpoints;

internal sealed class LocalAiMetrics
{
    readonly long started = Stopwatch.GetTimestamp();
    long searchMs, inferenceMs, loadingMs, promptMs, modelMs, promptTokens, outputTokens, calls, cacheHits;
    decimal estimatedCloudUsd;

    internal static LocalAiMetrics? For(HttpContext context) => context.Items[typeof(LocalAiMetrics)] as LocalAiMetrics;

    internal void Search(TimeSpan elapsed) => Interlocked.Add(ref searchMs, (long)elapsed.TotalMilliseconds);
    internal void Cached() => Interlocked.Increment(ref cacheHits);

    internal void CloudInference(TimeSpan modelTime, long inputTokens, long generatedTokens, decimal estimatedUsd)
    {
        Interlocked.Increment(ref calls);
        Interlocked.Add(ref modelMs, (long)modelTime.TotalMilliseconds);
        Interlocked.Add(ref promptTokens, inputTokens);
        Interlocked.Add(ref outputTokens, generatedTokens);
        lock (this) estimatedCloudUsd += estimatedUsd;
    }

    internal void Inference(JsonElement stats)
    {
        static long Read(JsonElement row, string field) => row.TryGetProperty(field, out var value) &&
            value.TryGetInt64(out var number) && number >= 0 ? number : 0;
        Interlocked.Increment(ref calls);
        Interlocked.Add(ref loadingMs, Read(stats, "load_duration") / 1_000_000);
        Interlocked.Add(ref promptMs, Read(stats, "prompt_eval_duration") / 1_000_000);
        Interlocked.Add(ref inferenceMs, Read(stats, "eval_duration") / 1_000_000);
        Interlocked.Add(ref modelMs, Read(stats, "total_duration") / 1_000_000);
        Interlocked.Add(ref promptTokens, Read(stats, "prompt_eval_count"));
        Interlocked.Add(ref outputTokens, Read(stats, "eval_count"));
    }

    string Timing() => FormattableString.Invariant(
        $"api;dur={Stopwatch.GetElapsedTime(started).TotalMilliseconds:F0}, search;dur={searchMs}, model;dur={modelMs}, load;dur={loadingMs}, prompt;dur={promptMs}, generation;dur={inferenceMs}");

    internal void SetHeaders(HttpResponse response)
    {
        response.Headers["Server-Timing"] = Timing();
        response.Headers["X-Maps-Ai-Prompt-Tokens"] = promptTokens.ToString(CultureInfo.InvariantCulture);
        response.Headers["X-Maps-Ai-Output-Tokens"] = outputTokens.ToString(CultureInfo.InvariantCulture);
        response.Headers["X-Maps-Ai-Model-Calls"] = calls.ToString(CultureInfo.InvariantCulture);
        response.Headers["X-Maps-Ai-Cache-Hits"] = cacheHits.ToString(CultureInfo.InvariantCulture);
        response.Headers["X-Maps-Ai-Estimated-Usd"] = estimatedCloudUsd.ToString(CultureInfo.InvariantCulture);
    }

    internal void Log(ILogger logger) => logger.LogInformation(
        "AI metrics: {Timings} promptTokens={PromptTokens} outputTokens={OutputTokens} modelCalls={ModelCalls} cacheHits={CacheHits} estimatedCloudUsd={EstimatedCloudUsd}",
        Timing(), promptTokens, outputTokens, calls, cacheHits, estimatedCloudUsd);

    internal static void Enable(WebApplication app)
    {
        if (!AiChatCompletion.IsLocal(app.Configuration)) return;
        app.Use(async (context, next) =>
        {
            var path = context.Request.Path.Value ?? "";
            if (path.StartsWith("/api/ai", StringComparison.Ordinal) || path.Contains("/mapping", StringComparison.Ordinal) ||
                path.Contains("/target/source-join/", StringComparison.Ordinal))
            {
                var metrics = new LocalAiMetrics();
                context.Items[typeof(LocalAiMetrics)] = metrics;
                context.Response.OnStarting(() => { metrics.SetHeaders(context.Response); return Task.CompletedTask; });
                await next(context);
                if (metrics.calls > 0 || metrics.cacheHits > 0 || metrics.searchMs > 0) metrics.Log(app.Logger);
            }
            else await next(context);
        });
    }
}
