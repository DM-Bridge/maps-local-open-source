// 2026-12-24(목) [Fabric 없이 Gold 테이블을 대상 DB로 내보내려고] 로컬 worker로 내보내기를 시작하고 상태를 읽는 구현 추가
namespace Maps.Api.Integrations;

internal sealed class LocalExportRunner(LocalMappingJobs jobs) : IExportRunner
{
    public bool Configured => true;

    public Task<string> StartAsync(Guid pipelineId, string tableName, string? schemaDdl, string exportedAt, CancellationToken ct) =>
        jobs.StartExportAsync(pipelineId, tableName, schemaDdl, exportedAt, ct);

    public Task<string?> ReadStatusAsync(Guid pipelineId, string jobId, CancellationToken ct) =>
        Guid.TryParseExact(jobId, "D", out var job) ? jobs.ReadExportStatusAsync(job, ct) : Task.FromResult<string?>(null);

    internal static IExportRunner Select(IHttpClientFactory http, IConfiguration settings) =>
        LocalMappingJobs.Enabled(settings)
            ? new LocalExportRunner(new LocalMappingJobs(http.CreateClient("local-mapping-worker"), settings))
            : new NotConfiguredExportRunner();
}
