// 2026-12-24(목) [로컬 worker로 대상 DB 내보내기를 시작하려고] 내보내기 작업 시작 · 상태 조회 추가
// 2026-12-21(월) [로컬 worker가 Gold 적재도 시작하고 backend 승인 호출을 쓰도록] gold 작업 시작 · 상태 조회 추가, gold-load 호출 허용
using System.Net.Http.Json;
using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;
using System.Text.Encodings.Web;
using Microsoft.AspNetCore.Authentication;
using Microsoft.Extensions.Options;

namespace Maps.Api.Integrations;

public interface IMappingJobs
{
    Task<string> StartExecutionAsync(Dictionary<string, string> request, Guid dispatchId, CancellationToken ct);
    Task<string?> ReadStatusAsync(Guid job, CancellationToken ct, bool preparation = false);
}

internal sealed class LocalMappingJobs(HttpClient http, IConfiguration settings) : IMappingJobs, IGoldLoadJobs
{
    internal const string Scheme = "LocalMappingWorker";
    internal const string WorkerUrl = "http://worker:8090";

    internal static bool Enabled(IConfiguration settings) => settings.GetValue<bool>("MappingExecution:LocalEnabled") &&
        settings.GetValue<bool>("MappingExecution:Enabled") && settings["Local:WorkerUrl"] == WorkerUrl && LocalAiStorage.Configured(settings);

    internal static IMappingJobs? Select(IHttpClientFactory http, IConfiguration settings) =>
        string.IsNullOrWhiteSpace(settings["Local:WorkerUrl"]) ? FabricMappingJobs.Create(http, settings) :
        Enabled(settings) ? new LocalMappingJobs(http.CreateClient("local-mapping-worker"), settings) : null;

    internal static string? ReadToken(IConfiguration settings, bool create = false)
    {
        if (!Enabled(settings)) return null;
        var path = Path.Combine(settings["Local:AiResultsRoot"]!, "mapping-worker-token");
        if (create && !File.Exists(path))
        {
            Directory.CreateDirectory(Path.GetDirectoryName(path)!);
            var temporary = $"{path}.{Guid.NewGuid():N}";
            try
            {
                var options = new FileStreamOptions { Mode = FileMode.CreateNew, Access = FileAccess.Write };
                if (!OperatingSystem.IsWindows()) options.UnixCreateMode = UnixFileMode.UserRead | UnixFileMode.UserWrite;
                using (var file = new FileStream(temporary, options))
                {
                    file.Write(Encoding.ASCII.GetBytes(Convert.ToHexString(RandomNumberGenerator.GetBytes(32))));
                }
                try { File.Move(temporary, path); }
                catch (IOException) when (File.Exists(path)) { }
            }
            finally { File.Delete(temporary); }
        }
        return File.Exists(path) && new FileInfo(path).Length == 64 ? File.ReadAllText(path, Encoding.ASCII) : null;
    }

    HttpRequestMessage Request(HttpMethod method, string path)
    {
        var token = ReadToken(settings, create: method == HttpMethod.Post) ?? throw new InvalidOperationException("Missing local mapping credential.");
        var request = new HttpRequestMessage(method, path);
        request.Headers.Authorization = new("Bearer", token);
        return request;
    }

    public async Task<string> StartExecutionAsync(Dictionary<string, string> request, Guid dispatchId, CancellationToken ct)
    {
        using var message = Request(HttpMethod.Post, $"/mapping/runs/{dispatchId:D}");
        message.Content = new StringContent(System.Text.Json.JsonSerializer.Serialize(request), Encoding.UTF8, "application/json");
        using var response = await http.SendAsync(message, ct);
        response.EnsureSuccessStatusCode();
        var job = await response.Content.ReadFromJsonAsync<WorkerJob>(cancellationToken: ct);
        return job is not null && Guid.TryParseExact(job.RunId, "D", out var id) && id == dispatchId
            ? id.ToString("D") : throw new InvalidOperationException("Invalid local mapping job response.");
    }

    public async Task<string> StartGoldLoadAsync(Dictionary<string, string> executionRequest, string mappingRunId, Guid dispatchId, CancellationToken ct)
    {
        using var message = Request(HttpMethod.Post, $"/gold/runs/{dispatchId:D}");
        message.Content = new StringContent(System.Text.Json.JsonSerializer.Serialize(new { request = executionRequest, mappingRunId }), Encoding.UTF8, "application/json");
        using var response = await http.SendAsync(message, ct);
        response.EnsureSuccessStatusCode();
        var job = await response.Content.ReadFromJsonAsync<WorkerJob>(cancellationToken: ct);
        return job is not null && Guid.TryParseExact(job.RunId, "D", out var id) && id == dispatchId
            ? id.ToString("D") : throw new InvalidOperationException("Invalid local gold load job response.");
    }

    public Task<string?> ReadStatusAsync(Guid job, CancellationToken ct, bool preparation = false) =>
        preparation ? Task.FromResult<string?>(null) : ReadJobAsync("mapping", job, ct);

    public Task<string?> ReadGoldStatusAsync(Guid job, CancellationToken ct) => ReadJobAsync("gold", job, ct);

    public async Task<string> StartExportAsync(Guid targetId, string tableName, string? schemaDdl, string exportedAt, CancellationToken ct)
    {
        var job = Guid.NewGuid();
        using var message = Request(HttpMethod.Post, $"/export/runs/{job:D}");
        message.Content = new StringContent(System.Text.Json.JsonSerializer.Serialize(new { targetId = targetId.ToString("D"), tableName, schemaDdl, exportedAt }), Encoding.UTF8, "application/json");
        using var response = await http.SendAsync(message, ct);
        response.EnsureSuccessStatusCode();
        var started = await response.Content.ReadFromJsonAsync<WorkerJob>(cancellationToken: ct);
        return started is not null && Guid.TryParseExact(started.RunId, "D", out var id) && id == job
            ? id.ToString("D") : throw new InvalidOperationException("Invalid local export job response.");
    }

    public async Task<string?> ReadExportStatusAsync(Guid job, CancellationToken ct) =>
        await ReadJobAsync("export", job, ct) switch { "Completed" => "Completed", "Failed" => "Failed", null => null, _ => "InProgress" };

    async Task<string?> ReadJobAsync(string kind, Guid job, CancellationToken ct)
    {
        using var message = Request(HttpMethod.Get, $"/{kind}/runs/{job:D}");
        using var response = await http.SendAsync(message, ct);
        if (!response.IsSuccessStatusCode) return null;
        return (await response.Content.ReadFromJsonAsync<WorkerJob>(cancellationToken: ct))?.Status switch
        {
            "queued" => "NotStarted", "running" => "InProgress", "succeeded" => "Completed", "failed" => "Failed", _ => null,
        };
    }

    sealed record WorkerJob(string RunId, string? Status);
}

internal sealed class LocalMappingWorkerAuth(IOptionsMonitor<AuthenticationSchemeOptions> options, ILoggerFactory logger,
    UrlEncoder encoder, IConfiguration settings) : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
{
    protected override Task<AuthenticateResult> HandleAuthenticateAsync()
    {
        var supplied = Request.Headers.Authorization.ToString();
        if (!Request.Path.StartsWithSegments("/api/internal/mapping-execution") ||
            supplied.Length != 71 ||
            !supplied.StartsWith("Bearer ", StringComparison.Ordinal) || LocalMappingJobs.ReadToken(settings) is not { } token ||
            !CryptographicOperations.FixedTimeEquals(Encoding.ASCII.GetBytes(supplied[7..]), Encoding.ASCII.GetBytes(token)))
            return Task.FromResult(AuthenticateResult.NoResult());
        var identity = new ClaimsIdentity([new Claim(ClaimTypes.Name, "local-mapping-worker")], LocalMappingJobs.Scheme);
        return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(new ClaimsPrincipal(identity), LocalMappingJobs.Scheme)));
    }
}
