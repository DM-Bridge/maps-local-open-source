// 2026-12-21(월) [Fabric 없이 Gold 적재 결과를 읽고 CSV를 내려받으려고] 로컬 worker로 매핑 실행 ID · 적재 결과 · Gold 테이블 행을 읽는 구현 추가
using System.Text.Json;
using Maps.Api.Domain;
using Maps.Api.Endpoints;

namespace Maps.Api.Integrations;

public class LocalGoldMappingRunResolver(LocalWorkerClient worker) : IGoldMappingRunResolver
{
    public async Task<GoldMappingRunLookup> ResolveAsync(MappingExecutionRelease release, CancellationToken ct)
    {
        try
        {
            var rows = await worker.QueryAsync("""
                SELECT mapping_run_id FROM LH_MAPS_META__mapping.mapping_run
                WHERE mapping_release_id = :release AND status IN ('CANDIDATE_READY', 'CANDIDATE_READY_WITH_QUARANTINE')
                ORDER BY finished_at DESC, started_at DESC LIMIT 1
                """, new { release = release.Id.ToString("D") }, ct);
            return rows.FirstOrDefault()?.S("mapping_run_id") is { Length: > 0 } id
                ? new GoldMappingRunLookup(GoldMappingRunOutcome.Found, id)
                : new GoldMappingRunLookup(GoldMappingRunOutcome.NotFound);
        }
        catch (HttpRequestException ex) when (WorkerErrors.IsMissingTable(ex))
        {
            return new GoldMappingRunLookup(GoldMappingRunOutcome.NotFound);
        }
        catch (HttpRequestException)
        {
            return new GoldMappingRunLookup(GoldMappingRunOutcome.ReadFailed, null, nameof(HttpRequestException));
        }
    }
}

public class LocalGoldResultReader(LocalWorkerClient worker) : IGoldResultReader
{
    public async Task<GoldResultLookup> ReadAsync(Guid mappingRunId, CancellationToken ct)
    {
        try
        {
            var runs = await worker.QueryAsync("""
                SELECT gold_load_run_id, status, candidate_count, gold_write_count, started_at, finished_at, failure_stage, error_code
                FROM LH_MAPS_META__mapping.gold_load_run WHERE mapping_run_id = :run ORDER BY started_at DESC LIMIT 1
                """, new { run = mappingRunId.ToString("D") }, ct);
            if (runs.FirstOrDefault() is not { } r || r.S("gold_load_run_id") is not { } goldRunId)
                return new GoldResultLookup(GoldResultOutcome.NotFound);
            var run = new GoldRunRow(goldRunId, r.S("status"), r.L("candidate_count"), r.L("gold_write_count"), r.T("started_at"), r.T("finished_at"), r.S("failure_stage"), r.S("error_code"));

            var exports = new List<GoldExportRow>();
            try
            {
                var rows = await worker.QueryAsync("""
                    SELECT target_table, target_version, status, downloadable, row_count, error_code FROM (
                        SELECT *, ROW_NUMBER() OVER (PARTITION BY target_table ORDER BY attempt_no DESC, updated_at DESC) AS rn
                        FROM LH_MAPS_META__mapping.target_export WHERE gold_load_run_id = :goldRun
                    ) x WHERE rn = 1 ORDER BY target_table
                    """, new { goldRun = goldRunId }, ct);
                exports.AddRange(rows.Select(e => new GoldExportRow(e.S("target_table") ?? "", e.S("target_version"), e.S("status"), e.B("downloadable"), e.L("row_count"), e.S("error_code"))));
            }
            catch (HttpRequestException ex) when (WorkerErrors.IsMissingTable(ex)) { }
            return new GoldResultLookup(GoldResultOutcome.Found, new GoldResultRows(run, exports));
        }
        catch (HttpRequestException ex) when (WorkerErrors.IsMissingTable(ex))
        {
            return new GoldResultLookup(GoldResultOutcome.NotFound);
        }
        catch (HttpRequestException)
        {
            return new GoldResultLookup(GoldResultOutcome.ReadFailed, null, nameof(HttpRequestException));
        }
    }
}

public class LocalGoldTableReader(LocalWorkerClient worker) : IGoldTableReader
{
    public async Task<GoldReadOutcome> ReadAsync(string table, IGoldRowSink sink, CancellationToken ct)
    {
        if (!ExportEndpoints.IsValidTable(table)) return GoldReadOutcome.NotFound;
        try
        {
            var rows = await worker.QueryAsync($"SELECT * FROM LH_MAPS_GOLD__dbo.`{table}`", null, ct);
            var columns = rows.Count > 0 ? rows[0].ColumnNames.ToList() : await ColumnsAsync(table, ct);
            await sink.BeginAsync(columns, ct);
            foreach (var row in rows)
                await sink.RowAsync(columns.Select(c => row.Value(c)).ToArray(), ct);
            return GoldReadOutcome.Done;
        }
        catch (HttpRequestException ex) when (WorkerErrors.IsMissingTable(ex))
        {
            return GoldReadOutcome.NotFound;
        }
        catch (HttpRequestException)
        {
            return GoldReadOutcome.ReadFailed;
        }
    }

    async Task<List<string>> ColumnsAsync(string table, CancellationToken ct) =>
        (await worker.QueryAsync($"DESCRIBE LH_MAPS_GOLD__dbo.`{table}`", null, ct)).Select(r => r.S("col_name") ?? "").Where(n => n.Length > 0 && !n.StartsWith('#')).ToList();
}
