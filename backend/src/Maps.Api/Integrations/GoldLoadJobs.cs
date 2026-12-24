// 2026-12-21(월) [로컬 환경에서도 Gold 적재를 시작하려고] Fabric · 로컬 worker가 같은 방식으로 Gold 적재를 시작하고 상태를 읽는 인터페이스 추가
namespace Maps.Api.Integrations;

public interface IGoldLoadJobs
{
    Task<string> StartGoldLoadAsync(Dictionary<string, string> executionRequest, string mappingRunId, Guid dispatchId, CancellationToken ct);
    Task<string?> ReadGoldStatusAsync(Guid job, CancellationToken ct);
}

internal static class GoldLoadJobs
{
    internal static IGoldLoadJobs? Select(IHttpClientFactory http, IConfiguration settings) =>
        string.IsNullOrWhiteSpace(settings["Local:WorkerUrl"])
            ? FabricMappingJobs.Create(http, settings) is { GoldConfigured: true } fabric ? fabric : null
            : LocalMappingJobs.Enabled(settings) ? new LocalMappingJobs(http.CreateClient("local-mapping-worker"), settings) : null;
}
