// 2026-12-21(월) [Fabric 없이 Gold 적재 결과와 CSV를 읽는 로컬 구현을 확인하려고] 로컬 worker 응답으로 시험 추가
using System.Net;
using System.Text;
using System.Text.Json;
using Maps.Api.Domain;
using Maps.Api.Integrations;
using Xunit;

namespace Maps.Api.Tests;

public class LocalGoldTests
{
    sealed class StubWorker(Func<string, (HttpStatusCode Code, string Body)> reply) : HttpMessageHandler
    {
        public List<string> Sql { get; } = [];
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            var sql = JsonDocument.Parse(await request.Content!.ReadAsStringAsync(ct)).RootElement.GetProperty("sql").GetString()!;
            Sql.Add(sql);
            var (code, body) = reply(sql);
            return new HttpResponseMessage(code) { Content = new StringContent(body, Encoding.UTF8, "application/json") };
        }
    }

    sealed class Collect : IGoldRowSink
    {
        public IReadOnlyList<string> Columns { get; private set; } = [];
        public List<object?[]> Rows { get; } = [];
        public Task BeginAsync(IReadOnlyList<string> columns, CancellationToken ct) { Columns = columns; return Task.CompletedTask; }
        public Task RowAsync(object?[] values, CancellationToken ct) { Rows.Add(values); return Task.CompletedTask; }
    }

    static LocalWorkerClient Client(StubWorker handler) =>
        new(new HttpClient(handler) { BaseAddress = new Uri("http://worker:8090/") });

    static (HttpStatusCode, string) Rows(string columns, string rows) => (HttpStatusCode.OK, $$"""{"columns":{{columns}},"rows":{{rows}}}""");

    static (HttpStatusCode, string) Missing() => (HttpStatusCode.InternalServerError, """{"error":"AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view cannot be found"}""");

    [Fact]
    public async Task The_resolver_returns_the_newest_candidate_run_of_the_release()
    {
        var release = new MappingExecutionRelease { Id = Guid.NewGuid() };
        var handler = new StubWorker(_ => Rows("""["mapping_run_id"]""", """[["0a0b0c0d-0000-4000-8000-000000000001"]]"""));
        var lookup = await new LocalGoldMappingRunResolver(Client(handler)).ResolveAsync(release, default);
        Assert.Equal((GoldMappingRunOutcome.Found, "0a0b0c0d-0000-4000-8000-000000000001"), (lookup.Outcome, lookup.Id));
        Assert.Contains("CANDIDATE_READY_WITH_QUARANTINE", handler.Sql[0]);
    }

    [Fact]
    public async Task The_resolver_separates_no_row_missing_table_and_read_failure()
    {
        var release = new MappingExecutionRelease { Id = Guid.NewGuid() };
        Assert.Equal(GoldMappingRunOutcome.NotFound, (await new LocalGoldMappingRunResolver(Client(new StubWorker(_ => Rows("""["mapping_run_id"]""", "[]")))).ResolveAsync(release, default)).Outcome);
        Assert.Equal(GoldMappingRunOutcome.NotFound, (await new LocalGoldMappingRunResolver(Client(new StubWorker(_ => Missing()))).ResolveAsync(release, default)).Outcome);
        Assert.Equal(GoldMappingRunOutcome.ReadFailed, (await new LocalGoldMappingRunResolver(Client(new StubWorker(_ => (HttpStatusCode.BadGateway, "{}")))).ResolveAsync(release, default)).Outcome);
    }

    [Fact]
    public async Task The_result_reader_joins_the_load_run_with_its_export_rows()
    {
        var handler = new StubWorker(sql => sql.Contains("FROM LH_MAPS_META__mapping.gold_load_run")
            ? Rows("""["gold_load_run_id","status","candidate_count","gold_write_count","started_at","finished_at","failure_stage","error_code"]""",
                """[["g1","GOLD_LOADED",3,3,"2026-12-21T01:00:00","2026-12-21T01:00:05",null,null]]""")
            : Rows("""["target_table","target_version","status","downloadable","row_count","error_code"]""",
                """[["customer","v1","AVAILABLE",true,3,null],["order","v1","EXPORT_FAILED",false,null,"EXPORT_WRITE_FAILED"]]"""));
        var lookup = await new LocalGoldResultReader(Client(handler)).ReadAsync(Guid.NewGuid(), default);
        Assert.Equal(GoldResultOutcome.Found, lookup.Outcome);
        Assert.Equal(("g1", "GOLD_LOADED", 3L), (lookup.Rows!.Run.GoldRunId, lookup.Rows.Run.Status, lookup.Rows.Run.GoldWriteCount));
        Assert.Collection(lookup.Rows.Exports,
            e => Assert.Equal(("customer", "AVAILABLE", true, 3L), (e.TargetTable, e.Status, e.Downloadable, e.RowCount)),
            e => Assert.Equal(("order", false, "EXPORT_WRITE_FAILED"), (e.TargetTable, e.Downloadable, e.ErrorCode)));
    }

    [Fact]
    public async Task The_result_reader_treats_a_missing_export_table_as_no_export_rows_and_a_missing_load_table_as_not_found()
    {
        var run = Rows("""["gold_load_run_id","status","candidate_count","gold_write_count","started_at","finished_at","failure_stage","error_code"]""",
            """[["g1","GOLD_LOADED",1,1,null,null,null,null]]""");
        var noExport = await new LocalGoldResultReader(Client(new StubWorker(sql => sql.Contains("FROM LH_MAPS_META__mapping.gold_load_run") ? run : Missing()))).ReadAsync(Guid.NewGuid(), default);
        Assert.Equal(GoldResultOutcome.Found, noExport.Outcome);
        Assert.Empty(noExport.Rows!.Exports);
        Assert.Equal(GoldResultOutcome.NotFound, (await new LocalGoldResultReader(Client(new StubWorker(_ => Missing()))).ReadAsync(Guid.NewGuid(), default)).Outcome);
        Assert.Equal(GoldResultOutcome.NotFound, (await new LocalGoldResultReader(Client(new StubWorker(_ => Rows("""["gold_load_run_id"]""", "[]")))).ReadAsync(Guid.NewGuid(), default)).Outcome);
        Assert.Equal(GoldResultOutcome.ReadFailed, (await new LocalGoldResultReader(Client(new StubWorker(_ => (HttpStatusCode.BadGateway, "{}")))).ReadAsync(Guid.NewGuid(), default)).Outcome);
    }

    [Fact]
    public async Task The_table_reader_streams_every_row_with_typed_values()
    {
        var handler = new StubWorker(_ => Rows("""["ID","NAME","AMOUNT","ACTIVE","MEMO"]""", """[[1,"홍길동",1234.5,true,null],[2,"둘째",0,false,"a,b"]]"""));
        var sink = new Collect();
        Assert.Equal(GoldReadOutcome.Done, await new LocalGoldTableReader(Client(handler)).ReadAsync("customer", sink, default));
        Assert.Equal(["ID", "NAME", "AMOUNT", "ACTIVE", "MEMO"], sink.Columns);
        Assert.Equal([1L, "홍길동", 1234.5m, true, null], sink.Rows[0]);
        Assert.Equal("SELECT * FROM LH_MAPS_GOLD__dbo.`customer`", handler.Sql[0]);
        Assert.Equal("ID,NAME,AMOUNT,ACTIVE,MEMO\r\n", GoldCsv.Line(sink.Columns));
    }

    [Fact]
    public async Task The_table_reader_writes_the_header_of_an_empty_table_and_rejects_bad_names()
    {
        var handler = new StubWorker(sql => sql.StartsWith("DESCRIBE")
            ? Rows("""["col_name","data_type"]""", """[["ID","int"],["NAME","string"],["# Partition Information",""]]""")
            : Rows("""["ID","NAME"]""", "[]"));
        var sink = new Collect();
        Assert.Equal(GoldReadOutcome.Done, await new LocalGoldTableReader(Client(handler)).ReadAsync("customer", sink, default));
        Assert.Equal(["ID", "NAME"], sink.Columns);
        Assert.Empty(sink.Rows);
        Assert.Equal(GoldReadOutcome.NotFound, await new LocalGoldTableReader(Client(handler)).ReadAsync("customer; DROP TABLE x", new Collect(), default));
    }

    [Fact]
    public async Task The_table_reader_reports_a_missing_table_and_a_failing_worker()
    {
        Assert.Equal(GoldReadOutcome.NotFound, await new LocalGoldTableReader(Client(new StubWorker(_ => Missing()))).ReadAsync("customer", new Collect(), default));
        Assert.Equal(GoldReadOutcome.ReadFailed, await new LocalGoldTableReader(Client(new StubWorker(_ => (HttpStatusCode.BadGateway, "{}")))).ReadAsync("customer", new Collect(), default));
    }
}
