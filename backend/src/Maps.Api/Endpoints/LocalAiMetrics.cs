using System.Diagnostics;
using System.Collections.Concurrent;
using System.Globalization;
using System.Text.Json;

namespace Maps.Api.Endpoints;

internal sealed class LocalAiMetrics
{
    static readonly AsyncLocal<LocalAiMetrics?> Current = new();
    readonly long started = Stopwatch.GetTimestamp();
    long searchMs, inferenceMs, loadingMs, promptMs, modelMs, promptTokens, outputTokens, calls, cacheHits;
    decimal estimatedCloudUsd;
    readonly ConcurrentDictionary<string, (long Ticks, int Count)> stages = new();
    long searchCalls, workerSparkJobs, measuredWorkerSparkLookups;
    bool trackWorkerSparkJobs;

    internal static bool TrackWorkerSparkJobs => Current.Value?.trackWorkerSparkJobs == true;

    internal static void RecordWorkerSparkJobs(int jobs)
    {
        if (Current.Value is { trackWorkerSparkJobs: true } metrics)
        {
            Interlocked.Increment(ref metrics.measuredWorkerSparkLookups);
            Interlocked.Add(ref metrics.workerSparkJobs, jobs);
        }
    }

    internal static LocalAiMetrics? For(HttpContext context) => context.Items[typeof(LocalAiMetrics)] as LocalAiMetrics;

    internal void Search(TimeSpan elapsed)
    {
        Interlocked.Increment(ref searchCalls);
        Interlocked.Add(ref searchMs, (long)elapsed.TotalMilliseconds);
    }
    internal static IDisposable? Measure(HttpContext? context, string stage) =>
        context is null || For(context) is not { } metrics ? null : new Measurement(metrics, stage);

    internal static IDisposable? MeasureCurrent(string stage) =>
        Current.Value is { } metrics ? new Measurement(metrics, stage) : null;

    internal static void RecordCurrent(string stage, TimeSpan duration) => Current.Value?.Record(stage, duration);

    void Record(string stage, TimeSpan duration) =>
        stages.AddOrUpdate(stage, (duration.Ticks, 1), (_, prior) => (prior.Ticks + duration.Ticks, prior.Count + 1));

    sealed class Measurement(LocalAiMetrics metrics, string stage) : IDisposable
    {
        readonly long start = Stopwatch.GetTimestamp();
        public void Dispose()
        {
            metrics.Record(stage, Stopwatch.GetElapsedTime(start));
        }
    }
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
        $"api;dur={Stopwatch.GetElapsedTime(started).TotalMilliseconds:F0}, search;dur={searchMs}, model;dur={modelMs}, load;dur={loadingMs}, prompt;dur={promptMs}, generation;dur={inferenceMs}") +
        (measuredWorkerSparkLookups > 0 ? FormattableString.Invariant($", worker_spark_jobs;desc=\"jobs={workerSparkJobs} lookups={measuredWorkerSparkLookups}\"") : "") +
        string.Concat(stages.OrderBy(pair => pair.Key, StringComparer.Ordinal).Select(pair =>
            FormattableString.Invariant($", {pair.Key};dur={TimeSpan.FromTicks(pair.Value.Ticks).TotalMilliseconds:F2};desc=\"calls={pair.Value.Count}\"")));

    internal void SetHeaders(HttpResponse response)
    {
        response.Headers["Server-Timing"] = Timing();
        response.Headers["X-Maps-Ai-Prompt-Tokens"] = promptTokens.ToString(CultureInfo.InvariantCulture);
        response.Headers["X-Maps-Ai-Output-Tokens"] = outputTokens.ToString(CultureInfo.InvariantCulture);
        response.Headers["X-Maps-Ai-Model-Calls"] = calls.ToString(CultureInfo.InvariantCulture);
        response.Headers["X-Maps-Ai-Search-Calls"] = searchCalls.ToString(CultureInfo.InvariantCulture);
        response.Headers["X-Maps-Ai-Cache-Hits"] = cacheHits.ToString(CultureInfo.InvariantCulture);
        response.Headers["X-Maps-Ai-Estimated-Usd"] = estimatedCloudUsd.ToString(CultureInfo.InvariantCulture);
    }

    internal void Log(ILogger logger) => logger.LogInformation(
        "AI metrics: {Timings} promptTokens={PromptTokens} outputTokens={OutputTokens} modelCalls={ModelCalls} cacheHits={CacheHits} searchCalls={SearchCalls} estimatedCloudUsd={EstimatedCloudUsd}",
        Timing(), promptTokens, outputTokens, calls, cacheHits, searchCalls, estimatedCloudUsd);

    internal static void Enable(WebApplication app)
    {
        if (!AiChatCompletion.IsLocal(app.Configuration)) return;
        app.Use(async (context, next) =>
        {
            var path = context.Request.Path.Value ?? "";
            if (path.StartsWith("/api/ai", StringComparison.Ordinal) || path.Contains("/mapping", StringComparison.Ordinal) ||
                path.EndsWith("/ai-mapping-readiness", StringComparison.Ordinal) ||
                path.Contains("/target/source-join/", StringComparison.Ordinal))
            {
                var metrics = new LocalAiMetrics
                {
                    trackWorkerSparkJobs = path.StartsWith("/api/internal/mapping-execution/", StringComparison.Ordinal) &&
                        !path.Contains("/gold-load/", StringComparison.Ordinal),
                };
                context.Items[typeof(LocalAiMetrics)] = metrics;
                context.Response.OnStarting(() => { metrics.SetHeaders(context.Response); return Task.CompletedTask; });
                var previous = Current.Value;
                Current.Value = metrics;
                try
                {
                    await next(context);
                    if (metrics.calls > 0 || metrics.cacheHits > 0 || metrics.searchCalls > 0 ||
                        (app.Environment.IsDevelopment() && !metrics.stages.IsEmpty)) metrics.Log(app.Logger);
                }
                finally { Current.Value = previous; }
            }
            else await next(context);
        });
    }
}
