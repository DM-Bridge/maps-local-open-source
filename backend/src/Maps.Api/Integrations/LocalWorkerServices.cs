// 2026-12-24(목) [Fabric 없이 대상 DB로 내보내려고] 로컬 내보내기 실행기 등록 추가
// 2026-12-21(월) [Fabric 없이 Gold 적재 결과와 CSV를 쓰려고] 로컬 Gold 읽기 구현 등록 추가
// 2026-12-11(금) [Azure · Fabric 없이 로컬 worker로 동작하게 하려고] Local:WorkerUrl 설정이 있으면 업로드 · 게이트웨이 · 결과 조회를 로컬 구현으로 바꾸는 등록 함수와 업로드 받는 주소 추가
using System.Security.Cryptography;

namespace Maps.Api.Integrations;

public class LocalQuarantineReader(LocalWorkerClient worker) : IQuarantineReader
{
    public async Task<IReadOnlyList<QuarantineRecord>?> GetPageAsync(Guid batchId, IReadOnlyList<QuarantineRun> runs, int offset, int pageSize, CancellationToken ct)
    {
        if (runs.Count == 0) return [];
        var args = new Dictionary<string, object> { ["b"] = batchId.ToString() };
        var targets = new List<string>();
        for (var i = 0; i < runs.Count; i++)
        {
            targets.Add($"(q.file_id = :f{i} AND q.dq_run_id = :r{i} AND q.attempt_no = :a{i})");
            args[$"f{i}"] = runs[i].FileId;
            args[$"r{i}"] = runs[i].DqRunId;
            args[$"a{i}"] = runs[i].AttemptNo;
        }
        var sql = $"""
            WITH page AS (
                SELECT q.file_id, q.dq_run_id, q.attempt_no, q.record_id, q.quarantined_at
                FROM LH_MAPS_SILVER__quarantine.dq_quarantine AS q
                WHERE q.batch_id = :b AND ({string.Join(" OR ", targets)})
                ORDER BY q.file_id, q.record_id
                LIMIT {Math.Max(pageSize, 0)} OFFSET {Math.Max(offset, 0)}
            )
            SELECT p.file_id, p.record_id, p.quarantined_at, d.column_position, c.column_name, d.semantic_type, d.rule_id
            FROM page AS p
            LEFT JOIN LH_MAPS_META__dbo.dq_semantic_detail AS d
                   ON d.file_id = p.file_id AND d.dq_run_id = p.dq_run_id AND d.attempt_no = p.attempt_no
                  AND d.record_id = p.record_id AND d.final_result = 'FAIL'
            LEFT JOIN LH_MAPS_META__dbo.dq_check_result AS c
                   ON c.file_id = d.file_id AND c.dq_run_id = d.dq_run_id AND c.attempt_no = d.attempt_no
                  AND c.rule_id = d.rule_id AND c.column_position = d.column_position AND c.scope_type = 'COLUMN'
            ORDER BY p.file_id, p.record_id, d.column_position, d.rule_id
            """;
        List<WorkerRow> rows;
        try { rows = await worker.QueryAsync(sql, args, ct); }
        catch (HttpRequestException ex) when (WorkerErrors.IsMissingTable(ex)) { return []; }

        var heads = new List<(string FileId, string RecordId, DateTime? At, List<QuarantineFailure> Failures)>();
        foreach (var r in rows)
        {
            var file = r.S("file_id") ?? "";
            var record = r.S("record_id") ?? "";
            if (heads.Count == 0 || heads[^1].FileId != file || heads[^1].RecordId != record) heads.Add((file, record, r.T("quarantined_at"), []));
            if (r.S("rule_id") is not null || r.S("column_name") is not null)
                heads[^1].Failures.Add(new QuarantineFailure(r.I("column_position"), r.S("column_name"), r.S("rule_id"), r.S("semantic_type")));
        }

        var values = await ReadValuesAsync(batchId.ToString(), heads.GroupBy(h => h.FileId).ToDictionary(g => g.Key, g => g.Select(h => h.RecordId).ToList()), ct);
        return heads.Select(h => new QuarantineRecord(h.FileId, h.RecordId, h.At, h.Failures,
            values is not null && values.TryGetValue((h.FileId, h.RecordId), out var v) ? v : null)).ToList();
    }

    async Task<Dictionary<(string File, string Record), IReadOnlyList<KeyValuePair<string, string?>>>?> ReadValuesAsync(string batch, Dictionary<string, List<string>> byFile, CancellationToken ct)
    {
        var result = new Dictionary<(string, string), IReadOnlyList<KeyValuePair<string, string?>>>();
        try
        {
            foreach (var (file, ids) in byFile)
            {
                var hex = file.Replace("-", "").ToLowerInvariant();
                if (hex.Length != 32 || !hex.All(Uri.IsHexDigit)) continue;
                var args = new Dictionary<string, object> { ["b"] = batch };
                for (var i = 0; i < ids.Count; i++) args[$"i{i}"] = ids[i];
                var sql = $"SELECT * FROM LH_MAPS_Bronze__dbo.bronze_file_{hex} WHERE CAST(`__maps_meta_batch_id` AS STRING) = :b AND CAST(`__maps_meta_record_id` AS STRING) IN ({string.Join(", ", ids.Select((_, i) => $":i{i}"))})";
                var rows = await worker.PostRowsAsync("query", new { sql, args }, ct);
                foreach (var r in rows)
                    result[(file, r.S("__maps_meta_record_id") ?? "")] = r.ColumnNames.Where(n => !n.StartsWith("__maps_meta_", StringComparison.Ordinal))
                        .Select(n => new KeyValuePair<string, string?>(n, r.S(n))).ToList();
            }
            return result;
        }
        catch (HttpRequestException)
        {
            return null;
        }
    }
}

public class LocalSourceSchemaReader(LocalWorkerClient worker) : ISourceSchemaReader
{
    public async Task<SchemaRegistryRecords?> GetRegistryAsync(Guid batchId, string fileId, CancellationToken ct)
    {
        using var measure = Maps.Api.Endpoints.LocalAiMetrics.MeasureCurrent("source_registry");
        var n = FabricSourceSchemaReader.MaxRows;
        var f = new { f = fileId };
        var mappings = (await Rows($"SELECT file_id, schema_id, schema_hash FROM LH_MAPS_META__schema_registry.file_schema_mapping WHERE file_id = :f LIMIT {n}", f, ct))
            .Select(r => new SchemaMappingRow(r.S("file_id") ?? "", r.S("schema_id") ?? "", r.S("schema_hash") ?? "")).ToList();
        var definitions = (await Rows($"""
            SELECT d.schema_id, d.schema_hash, d.column_count, d.column_position, d.column_name, d.source_data_type, d.nullable
            FROM LH_MAPS_META__schema_registry.schema_definition d
            WHERE d.schema_id IN (SELECT m.schema_id FROM LH_MAPS_META__schema_registry.file_schema_mapping m WHERE m.file_id = :f)
            ORDER BY d.schema_id, d.column_position LIMIT {n}
            """, f, ct))
            .Select(r => new SchemaDefinitionRow(r.S("schema_id") ?? "", r.S("schema_hash") ?? "", r.I("column_count") ?? 0, r.I("column_position") ?? 0, r.S("column_name") ?? "", r.S("source_data_type") ?? "", r.B("nullable"))).ToList();
        var inferences = (await Rows($"""
            SELECT batch_id, file_id, schema_id, column_position, column_name, source_data_type, inferred_data_type, inference_status
            FROM LH_MAPS_META__schema_registry.file_type_inference WHERE batch_id = :b AND file_id = :f ORDER BY column_position LIMIT {n}
            """, new { b = batchId.ToString("D"), f = fileId }, ct))
            .Select(r => new TypeInferenceRow(r.S("batch_id") ?? "", r.S("file_id") ?? "", r.S("schema_id") ?? "", r.I("column_position") ?? 0, r.S("column_name") ?? "", r.S("source_data_type") ?? "", r.S("inferred_data_type") ?? "", r.S("inference_status") ?? "")).ToList();
        return new SchemaRegistryRecords(mappings, definitions, inferences);
    }

    async Task<List<WorkerRow>> Rows(string sql, object args, CancellationToken ct)
    {
        try { return await worker.QueryAsync(sql, args, ct); }
        catch (HttpRequestException ex) when (WorkerErrors.IsMissingTable(ex)) { return []; }
    }
}

public static class LocalWorkerServices
{
    public static IServiceCollection AddLocalWorker(this IServiceCollection services, IConfiguration cfg)
    {
        var workerUrl = cfg["Local:WorkerUrl"];
        if (string.IsNullOrWhiteSpace(workerUrl)) return services;

        services.AddHttpClient<LocalWorkerClient>(c =>
        {
            c.BaseAddress = new Uri(workerUrl.TrimEnd('/') + "/");
            c.Timeout = TimeSpan.FromMinutes(3);
        });
        services.AddScoped<IFabricGateway, LocalFabricGateway>();
        services.AddScoped<IBronzeReader, LocalBronzeReader>();
        services.AddScoped<IMetaReader, LocalMetaReader>();
        services.AddScoped<ISilverLoadReader, LocalSilverLoadReader>();
        services.AddScoped<IQuarantineReader, LocalQuarantineReader>();
        services.AddSingleton<ISourceSchemaReader, LocalSourceSchemaReader>();
        services.AddScoped<IGoldMappingRunResolver, LocalGoldMappingRunResolver>();
        services.AddScoped<IGoldResultReader, LocalGoldResultReader>();
        services.AddScoped<IGoldTableReader, LocalGoldTableReader>();
        services.AddScoped(sp => LocalExportRunner.Select(sp.GetRequiredService<IHttpClientFactory>(), cfg));

        var key = cfg["Local:UploadSigningKey"];
        var signingKey = string.IsNullOrWhiteSpace(key) ? RandomNumberGenerator.GetBytes(32) : System.Text.Encoding.UTF8.GetBytes(key);
        services.AddSingleton<IUploadUrlIssuer>(_ => new LocalUploadUrlIssuer(
            cfg["Local:LandingRoot"] ?? "/data/lakehouse/Files/landing", cfg["Local:PublicApiUrl"] ?? "http://localhost:5080", signingKey));
        return services;
    }

    public static void MapLocalUpload(this WebApplication app)
    {
        if (string.IsNullOrWhiteSpace(app.Configuration["Local:WorkerUrl"])) return;
        app.MapPut(LocalUploadUrlIssuer.Route, async (HttpContext http, string path, long exp, string sig, IUploadUrlIssuer issuer, CancellationToken ct) =>
        {
            if (issuer is not LocalUploadUrlIssuer local) return Results.NotFound();
            if (!local.IsValid(path, exp, sig)) return Results.Json(new { message = "업로드 주소가 만료되었거나 올바르지 않아요." }, statusCode: StatusCodes.Status403Forbidden);
            var target = local.LocalPath(path);
            if (target is null) return Results.BadRequest(new { message = "경로가 올바르지 않아요." });
            if (File.Exists(target) && http.Request.Headers.IfNoneMatch.ToString() == "*") return Results.StatusCode(StatusCodes.Status409Conflict);
            Directory.CreateDirectory(Path.GetDirectoryName(target)!);
            var temp = target + ".uploading";
            await using (var output = File.Create(temp))
                await http.Request.Body.CopyToAsync(output, ct);
            File.Move(temp, target, overwrite: true);
            return Results.StatusCode(StatusCodes.Status201Created);
        }).AllowAnonymous().DisableAntiforgery();
    }
}
