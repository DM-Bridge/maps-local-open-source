// 2026-12-21(월) [CSV 내려받기에서 행 값을 형식 그대로 쓰려고] WorkerRow 값 읽기 추가
// 2026-12-11(금) [Azure · Fabric 없이 로컬 worker로 파이프라인을 실행하고 결과를 읽으려고] worker HTTP 호출 클라이언트와 게이트웨이 · 결과 조회 구현 추가
using System.Globalization;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Maps.Api.Endpoints;

namespace Maps.Api.Integrations;

public class WorkerRow(IDictionary<string, JsonElement> values)
{
    readonly Dictionary<string, JsonElement> _values = new(values, StringComparer.OrdinalIgnoreCase);

    public bool Has(string name) => _values.ContainsKey(name);

    public IEnumerable<string> ColumnNames => _values.Keys;

    public bool B(string name) => _values.TryGetValue(name, out var v) && (v.ValueKind == JsonValueKind.True || (v.ValueKind == JsonValueKind.String && bool.TryParse(v.GetString(), out var b) && b));

    public string? S(string name) =>
        _values.TryGetValue(name, out var v) && v.ValueKind != JsonValueKind.Null
            ? (v.ValueKind == JsonValueKind.String ? v.GetString() : v.ToString())
            : null;

    public long? L(string name) =>
        _values.TryGetValue(name, out var v) && v.ValueKind != JsonValueKind.Null
            ? (v.ValueKind == JsonValueKind.Number ? (v.TryGetInt64(out var n) ? n : (long)v.GetDouble()) : long.TryParse(v.GetString(), out var p) ? p : null)
            : null;

    public object? Value(string name) =>
        !_values.TryGetValue(name, out var v) ? null : v.ValueKind switch
        {
            JsonValueKind.Null or JsonValueKind.Undefined => null,
            JsonValueKind.String => v.GetString(),
            JsonValueKind.True => true,
            JsonValueKind.False => false,
            JsonValueKind.Number => v.TryGetInt64(out var n) ? (object)n : v.TryGetDecimal(out var d) ? d : v.GetDouble(),
            _ => v.ToString(),
        };

    public int? I(string name) => L(name) is { } n ? (int)n : null;

    public double? D(string name) =>
        _values.TryGetValue(name, out var v) && v.ValueKind == JsonValueKind.Number ? v.GetDouble() : null;

    public DateTime? T(string name) =>
        S(name) is { } s && DateTime.TryParse(s, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var t) ? t : null;
}

public class LocalWorkerClient(HttpClient http)
{
    static StringContent Json(object body) => new(JsonSerializer.Serialize(body, body.GetType()), System.Text.Encoding.UTF8, "application/json");

    public async Task<string> StartAsync(string pipeline, object body, CancellationToken ct)
    {
        using var res = await http.PostAsync($"pipelines/{pipeline}/runs", Json(body), ct);
        if (res.StatusCode != HttpStatusCode.Accepted)
            throw new HttpRequestException($"worker 실행 요청이 거부됐어요. {(int)res.StatusCode} {Trim(await res.Content.ReadAsStringAsync(ct))}");
        using var doc = JsonDocument.Parse(await res.Content.ReadAsStringAsync(ct));
        return doc.RootElement.GetProperty("run_id").GetString() ?? throw new HttpRequestException("worker 응답에서 실행 ID를 찾지 못했어요.");
    }

    public async Task<FabricRunInfo?> GetRunAsync(string pipeline, string runId, CancellationToken ct)
    {
        using var measure = LocalAiMetrics.MeasureCurrent("worker_status");
        using var res = await http.GetAsync($"pipelines/{pipeline}/runs/{Uri.EscapeDataString(runId)}", ct);
        if (res.StatusCode == HttpStatusCode.NotFound) return new FabricRunInfo("unknown", null, null, null, []);
        if (!res.IsSuccessStatusCode)
            throw new HttpRequestException($"worker 상태 조회가 실패했어요. {(int)res.StatusCode} {Trim(await res.Content.ReadAsStringAsync(ct))}");
        using var doc = JsonDocument.Parse(await res.Content.ReadAsStringAsync(ct));
        var root = doc.RootElement;
        var row = new WorkerRow(root.EnumerateObject().ToDictionary(p => p.Name, p => p.Value.Clone()));
        var steps = root.TryGetProperty("steps", out var items) && items.ValueKind == JsonValueKind.Array
            ? items.EnumerateArray().Select(s => new FabricStep(s.GetProperty("name").GetString() ?? "", s.GetProperty("status").GetString() switch
            {
                "succeeded" => "succeeded",
                "failed" => "failed",
                "running" or "queued" => "running",
                _ => "unknown",
            })).ToList()
            : [];
        return new FabricRunInfo(row.S("status") ?? "unknown", row.T("startedAt"), row.T("endedAt"), row.S("failureReason"), steps);
    }

    public async Task<List<WorkerRow>> QueryAsync(string sql, object? args, CancellationToken ct)
    {
        using var measure = LocalAiMetrics.MeasureCurrent("worker_sql");
        using var request = new HttpRequestMessage(HttpMethod.Post, "query") { Content = Json(new { sql, args }) };
        MarkSparkLookup(request);
        using var res = await http.SendAsync(request, ct);
        var text = await res.Content.ReadAsStringAsync(ct);
        if (!res.IsSuccessStatusCode) throw new HttpRequestException($"worker 조회가 실패했어요. {(int)res.StatusCode} {Trim(text)}");
        return ReadRows(text);
    }

    public async Task<List<WorkerRow>> PostRowsAsync(string path, object body, CancellationToken ct)
    {
        using var measure = LocalAiMetrics.MeasureCurrent(path switch
        {
            "bronze/tables" => "worker_bronze_inventory",
            "bronze/schemas" => "worker_bronze_schema",
            _ => "worker_rows",
        });
        using var request = new HttpRequestMessage(HttpMethod.Post, path) { Content = Json(body) };
        if (path == "bronze/schemas") MarkSparkLookup(request);
        using var res = await http.SendAsync(request, ct);
        var text = await res.Content.ReadAsStringAsync(ct);
        if (!res.IsSuccessStatusCode) throw new HttpRequestException($"worker 조회가 실패했어요. {(int)res.StatusCode} {Trim(text)}");
        return ReadRows(text);
    }

    static void MarkSparkLookup(HttpRequestMessage request)
    {
        if (LocalAiMetrics.TrackWorkerSparkJobs)
            request.Headers.Add("X-Maps-Measure-Spark-Jobs", "1");
    }

    static List<WorkerRow> ReadRows(string text)
    {
        using var doc = JsonDocument.Parse(text);
        if (doc.RootElement.TryGetProperty("sparkJobsObserved", out var jobs) &&
            jobs.ValueKind == JsonValueKind.Number && jobs.TryGetInt32(out var count) && count >= 0)
            LocalAiMetrics.RecordWorkerSparkJobs(count);
        var columns = doc.RootElement.GetProperty("columns").EnumerateArray().Select(c => c.GetString() ?? "").ToList();
        return doc.RootElement.GetProperty("rows").EnumerateArray()
            .Select(r => new WorkerRow(r.EnumerateArray().Select((v, i) => (columns[i], v.Clone())).ToDictionary(x => x.Item1, x => x.Item2)))
            .ToList();
    }

    static string Trim(string s) => s.Length > 300 ? s[..300] : s;
}

public class LocalFabricGateway(LocalWorkerClient worker) : IFabricGateway
{
    public Task<string?> StartPipelineAsync(PipelineStartRequest request, CancellationToken ct) =>
        StartAsync("bronze", new
        {
            ingest_date = request.IngestDate, batch_id = request.BatchId, customer_id = request.CustomerId, customer_name = request.CustomerName,
            files = JsonSerializer.Serialize(request.Files ?? []),
        }, ct);

    public Task<FabricRunInfo?> GetRunAsync(string fabricRunId, CancellationToken ct) => GetAsync("bronze", fabricRunId, ct);

    public Task<string?> StartProfilingAsync(PipelineStartRequest request, IReadOnlyList<string> fileIds, CancellationToken ct) =>
        StartAsync("profiling", new { batch_id = request.BatchId, files = fileIds }, ct);

    public Task<FabricRunInfo?> GetProfilingRunAsync(string runId, CancellationToken ct) => GetAsync("profiling", runId, ct);

    public Task<string?> StartSilverLoadAsync(string batchId, IReadOnlyList<string> fileIds, CancellationToken ct) =>
        StartAsync("silver", new { batch_id = batchId, file_ids = JsonSerializer.Serialize(fileIds) }, ct);

    public Task<FabricRunInfo?> GetSilverRunAsync(string runId, CancellationToken ct) => GetAsync("silver", runId, ct);

    public Task<LinkedRun?> StartLinkedAsync(string pipelineName, PipelineStartRequest request, CancellationToken ct) =>
        throw new LinkedPipelineException("NOT_FOUND", "로컬 환경에서는 시스템 연동 가져오기를 지원하지 않아요.");

    public Task<FabricRunInfo?> GetLinkedRunAsync(string pipelineId, string runId, CancellationToken ct) => Task.FromResult<FabricRunInfo?>(null);

    public Task<string?> StartBronzeDeleteAsync(string fileId, string batchId, string customerId, CancellationToken ct) =>
        StartAsync("bronze_delete", new { file_id = fileId, batch_id = batchId, customer_id = customerId }, ct);

    public Task<FabricRunInfo?> GetBronzeDeleteRunAsync(string runId, CancellationToken ct) => GetAsync("bronze_delete", runId, ct);

    async Task<string?> StartAsync(string pipeline, object body, CancellationToken ct) => await worker.StartAsync(pipeline, body, ct);

    async Task<FabricRunInfo?> GetAsync(string pipeline, string runId, CancellationToken ct) => await worker.GetRunAsync(pipeline, runId, ct);
}

public class LocalBronzeReader(LocalWorkerClient worker) : IBronzeReader
{
    public async Task<IReadOnlyList<string>?> GetPopulatedFileIdsAsync(Guid batchId, IReadOnlyList<string> fileIds, CancellationToken ct)
    {
        var present = new List<string>(fileIds.Count);
        foreach (var fileId in fileIds)
        {
            if (!Guid.TryParseExact(fileId, "D", out var id) || id == Guid.Empty || id.ToString("D") != fileId)
                return null;
            try
            {
                var rows = await worker.QueryAsync($"""
                    SELECT CASE WHEN __maps_meta_source_file_name IS NULL THEN 0 ELSE 1 END AS found
                    FROM LH_MAPS_Bronze__dbo.bronze_file_{id:N}
                    WHERE CAST(__maps_meta_batch_id AS STRING) = :batch LIMIT 1
                    """, new { batch = batchId.ToString("D") }, ct);
                if (rows.Count == 1) present.Add(fileId);
            }
            catch (HttpRequestException ex) when (WorkerErrors.IsMissingTable(ex)) { }
        }
        return present;
    }

    public async Task<IReadOnlyList<BronzeTableSchema>?> GetSelectedSchemasAsync(Guid batchId, IReadOnlyList<string> fileIds, CancellationToken ct)
    {
        var rows = await worker.PostRowsAsync("bronze/schemas", new { file_ids = fileIds }, ct);
        return rows.Select(row => new BronzeTableSchema(row.S("file_id")!, row.S("name")!,
            (row.S("columns") ?? "").Split('\u001f', StringSplitOptions.RemoveEmptyEntries))).ToArray();
    }

    public async Task<IReadOnlyList<BronzeTableInfo>?> GetTablesAsync(Guid batchId, CancellationToken ct)
    {
        var rows = await worker.PostRowsAsync("bronze/tables", new { batch_id = batchId.ToString() }, ct);
        return rows
            .Select(r => new BronzeTableInfo(r.S("name") ?? "", r.S("source_file_name") ?? "", r.L("row_count") ?? 0,
                (r.S("columns") ?? "").Split('\u001f', StringSplitOptions.RemoveEmptyEntries).ToList()))
            .OrderBy(t => t.SourceFileName, StringComparer.Ordinal)
            .ToList();
    }
}

public class LocalSilverLoadReader(LocalWorkerClient worker) : ISilverLoadReader
{
    public async Task<IReadOnlyList<SilverLoadRow>?> GetAsync(Guid batchId, CancellationToken ct)
    {
        List<WorkerRow> rows;
        try { rows = await worker.QueryAsync("SELECT * FROM LH_MAPS_META__dbo.silver_load_history WHERE source_batch_id = :b", new { b = batchId.ToString() }, ct); }
        catch (HttpRequestException ex) when (WorkerErrors.IsMissingTable(ex)) { return []; }
        return rows
            .Where(r => !string.IsNullOrWhiteSpace(r.S("file_id")))
            .Select(r => new SilverLoadRow(r.S("file_id")!, r.S("source_batch_id"), r.I("attempt_no") ?? 0, r.S("dq_run_id"), r.S("silver_table"), r.S("run_status"),
                r.T("started_at"), r.T("completed_at"), r.S("failed_stage"), r.S("error_code"),
                r.L("loaded_row_count"), r.L("candidate_row_count"), r.L("silver_delta_version"), r.S("silver_snapshot_id"), r.S("copy_status"), r.S("schema_id"), r.S("schema_hash"), r.S("silver_load_run_id")))
            .ToList();
    }
}

public class LocalMetaReader(LocalWorkerClient worker) : IMetaReader
{
    const string ColumnsSql = """
        SELECT * FROM (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY file_id, column_name ORDER BY profiled_at DESC) AS rn
            FROM LH_MAPS_META__profiling.column_profile WHERE batch_id = :b
        ) x WHERE rn = 1 ORDER BY file_id, column_position
        """;

    public async Task<IReadOnlyList<DqRunRow>?> GetRunsAsync(Guid batchId, CancellationToken ct) => await ReadRunsAsync(batchId.ToString(), ct);

    public async Task<MetaResults?> GetAsync(Guid batchId, CancellationToken ct)
    {
        var b = batchId.ToString();
        var columns = (await QueryOrEmptyAsync(ColumnsSql, b, ct)).Select(r => new ProfileColumnRow(r.S("file_id") ?? "", r.I("column_position") ?? 0, r.S("column_name") ?? "", r.S("inferred_data_type"),
            r.L("total_count") ?? 0, r.L("null_count") ?? 0, r.L("empty_count") ?? 0, r.L("distinct_count") ?? 0, r.I("min_length"), r.I("max_length"), r.S("min_value"), r.S("max_value"),
            r.L("blank_count"), r.L("type_invalid_count"), r.L("standard_count"), r.L("normalizable_count"), r.L("invalid_count"), r.S("semantic_type"), r.S("semantic_status"),
            r.S("display_type"), r.S("value_distribution"), r.S("value_distribution_status"))).ToList();
        var runs = await ReadRunsAsync(b, ct);
        var rules = (await QueryOrEmptyAsync("SELECT * FROM LH_MAPS_META__dbo.dq_rule_result WHERE source_batch_id = :b", b, ct))
            .Select(r => new DqRuleRow(r.S("dq_run_id") ?? "", r.I("attempt_no") ?? 0, r.S("file_id") ?? "", r.S("rule_set_version"), r.S("rule_id") ?? "", r.L("affected_row_count") ?? 0, r.L("evaluated_row_count") ?? 0, r.D("warning_rate"))).ToList();
        var checks = (await QueryOrEmptyAsync("SELECT * FROM LH_MAPS_META__dbo.dq_check_result WHERE source_batch_id = :b", b, ct))
            .Select(r => new DqCheckRow(r.S("scope_type") ?? "", r.S("dq_run_id") ?? "", r.I("attempt_no") ?? 0, r.S("file_id") ?? "", r.S("rule_id"), r.I("column_position"), r.S("column_name"), r.S("semantic_type"),
                r.L("affected_row_count"), r.L("evaluated_row_count"), r.L("evaluated_count"), r.L("null_or_blank_count"), r.L("initial_pass_count"), r.L("initial_fail_count"), r.L("cleansed_pass_count"), r.L("final_fail_count"), r.S("final_result"))).ToList();
        var quarantine = (await QueryOrEmptyAsync("SELECT file_id, dq_run_id, attempt_no, COUNT(DISTINCT record_id) AS stored_rows FROM LH_MAPS_SILVER__quarantine.dq_quarantine WHERE batch_id = :b GROUP BY file_id, dq_run_id, attempt_no", b, ct))
            .Select(r => new QuarantineStoredRow(r.S("file_id") ?? "", r.S("dq_run_id") ?? "", r.I("attempt_no") ?? 0, r.L("stored_rows") ?? 0)).ToList();
        return new MetaResults(columns, runs, rules, checks, quarantine);
    }

    async Task<IReadOnlyList<DqRunRow>> ReadRunsAsync(string batchId, CancellationToken ct) =>
        (await QueryOrEmptyAsync("SELECT * FROM LH_MAPS_META__dbo.dq_run_history WHERE source_batch_id = :b", batchId, ct))
            .Select(r => new DqRunRow(r.S("dq_run_id") ?? "", r.I("attempt_no") ?? 0, r.S("file_id") ?? "", r.S("run_kind"), r.S("run_status"), r.T("started_at"), r.T("completed_at"), r.S("failed_stage"), r.S("error_code"), r.S("publish_status"),
                r.S("schema_id"), r.S("rule_set_version"), r.S("source_batch_id"), r.L("input_row_count"), r.L("candidate_row_count"), r.L("quarantine_row_count"), r.L("excluded_blank_row_count"))).ToList();

    async Task<List<WorkerRow>> QueryOrEmptyAsync(string sql, string batchId, CancellationToken ct)
    {
        try { return await worker.QueryAsync(sql, new { b = batchId }, ct); }
        catch (HttpRequestException ex) when (WorkerErrors.IsMissingTable(ex)) { return []; }
    }
}

public static class WorkerErrors
{
    public static bool IsMissingTable(HttpRequestException ex) =>
        ex.Message.Contains("TABLE_OR_VIEW_NOT_FOUND", StringComparison.Ordinal) || ex.Message.Contains("SCHEMA_NOT_FOUND", StringComparison.Ordinal)
        || ex.Message.Contains("NoSuchTable", StringComparison.Ordinal) || ex.Message.Contains("NoSuchDatabase", StringComparison.Ordinal);
}
