// 2026-12-21(월) [로컬 worker가 Gold 적재를 시작하고 승인 호출을 쓰는지 확인하려고] 작업 시작 · 선택 · 서비스 인증 시험 추가
using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using Maps.Api.Data;
using Maps.Api.Integrations;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Maps.Api.Tests;

public class LocalGoldJobsTests : IClassFixture<LocalGoldJobsTests.Factory>
{
    static readonly string Root = Path.Combine(Path.GetTempPath(), "maps-gold-jobs-" + Guid.NewGuid().ToString("N"));
    const string Token = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    static readonly Dictionary<string, string?> Local = new()
    {
        ["MappingExecution:Enabled"] = "true", ["MappingExecution:LocalEnabled"] = "true",
        ["Local:WorkerUrl"] = "http://worker:8090", ["Local:AiResultsRoot"] = Root,
    };

    static LocalGoldJobsTests()
    {
        Directory.CreateDirectory(Root);
        File.WriteAllText(Path.Combine(Root, "mapping-worker-token"), Token);
    }

    sealed class Recorder(string reply) : HttpMessageHandler
    {
        public HttpRequestMessage? Request;
        public string? Body;
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            Request = request;
            Body = request.Content is null ? null : await request.Content.ReadAsStringAsync(ct);
            return new HttpResponseMessage(HttpStatusCode.Accepted) { Content = new StringContent(reply, Encoding.UTF8, "application/json") };
        }
    }

    public class Factory : WebApplicationFactory<Program>
    {
        protected override void ConfigureWebHost(Microsoft.AspNetCore.Hosting.IWebHostBuilder b)
        {
            Directory.CreateDirectory(Root);
            File.WriteAllText(Path.Combine(Root, "mapping-worker-token"), Token);
            foreach (var (key, value) in Local) b.UseSetting(key, value);
            b.ConfigureServices(s =>
            {
                foreach (var x in s.Where(x => x.ServiceType.FullName!.Contains("DbContextOptions")).ToList()) s.Remove(x);
                s.AddDbContext<MapsDbContext>(o => o.UseInMemoryDatabase("local-gold-jobs"));
            });
        }
    }

    readonly Factory f;
    public LocalGoldJobsTests(Factory f) => this.f = f;

    static IConfiguration Config(Dictionary<string, string?> values) => new ConfigurationBuilder().AddInMemoryCollection(values).Build();

    [Fact]
    public async Task Gold_load_is_posted_to_the_worker_gold_route_under_the_dispatch_id_with_the_worker_token()
    {
        var dispatch = Guid.NewGuid();
        var handler = new Recorder($$"""{"runId":"{{dispatch:D}}"}""");
        IGoldLoadJobs jobs = new LocalMappingJobs(new HttpClient(handler) { BaseAddress = new Uri("http://worker:8090") }, Config(Local));
        var job = await jobs.StartGoldLoadAsync(new Dictionary<string, string> { ["batch_id"] = "b" }, "run-1", dispatch, default);
        Assert.Equal(dispatch.ToString("D"), job);
        Assert.Equal($"/gold/runs/{dispatch:D}", handler.Request!.RequestUri!.AbsolutePath);
        Assert.Equal(new AuthenticationHeaderValue("Bearer", Token), handler.Request.Headers.Authorization);
        using var body = JsonDocument.Parse(handler.Body!);
        Assert.Equal("run-1", body.RootElement.GetProperty("mappingRunId").GetString());
        Assert.Equal("b", body.RootElement.GetProperty("request").GetProperty("batch_id").GetString());
    }

    [Fact]
    public async Task A_worker_answer_for_another_dispatch_is_rejected()
    {
        var handler = new Recorder($$"""{"runId":"{{Guid.NewGuid():D}}"}""");
        IGoldLoadJobs jobs = new LocalMappingJobs(new HttpClient(handler) { BaseAddress = new Uri("http://worker:8090") }, Config(Local));
        await Assert.ThrowsAsync<InvalidOperationException>(() => jobs.StartGoldLoadAsync([], "run-1", Guid.NewGuid(), default));
    }

    [Fact]
    public void Local_mode_selects_the_worker_and_never_falls_back_to_fabric()
    {
        var factory = new FakeFactory();
        Assert.IsType<LocalMappingJobs>(GoldLoadJobs.Select(factory, Config(Local)));
        Assert.Null(GoldLoadJobs.Select(factory, Config(new(Local) { ["MappingExecution:LocalEnabled"] = "false" })));
        Assert.Null(GoldLoadJobs.Select(factory, Config([])));
    }

    // 2026-12-24(목) [대상 DB 내보내기를 worker로 보내는지 확인하려고] 내보내기 시작 · 상태 · 선택 시험 추가
    [Fact]
    public async Task Export_is_posted_to_the_worker_export_route_with_the_target_table_and_schema()
    {
        var target = Guid.NewGuid();
        var handler = new Recorder("""{"runId":"__JOB__"}""");
        var runner = new LocalExportRunner(new LocalMappingJobs(new HttpClient(new Echo(handler)) { BaseAddress = new Uri("http://worker:8090") }, Config(Local)));
        var job = await runner.StartAsync(target, "customer", "CREATE TABLE customer (id int)", "2026-12-24 22:00:00", default);
        Assert.Equal($"/export/runs/{job}", handler.Request!.RequestUri!.AbsolutePath);
        Assert.Equal(new AuthenticationHeaderValue("Bearer", Token), handler.Request.Headers.Authorization);
        using var body = JsonDocument.Parse(handler.Body!);
        Assert.Equal(target.ToString("D"), body.RootElement.GetProperty("targetId").GetString());
        Assert.Equal(("customer", "2026-12-24 22:00:00"), (body.RootElement.GetProperty("tableName").GetString(), body.RootElement.GetProperty("exportedAt").GetString()));
    }

    sealed class Echo(Recorder inner) : DelegatingHandler(inner)
    {
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            var id = request.RequestUri!.AbsolutePath.Split('/')[^1];
            var response = await base.SendAsync(request, ct);
            response.Content = new StringContent($$"""{"runId":"{{id}}"}""", Encoding.UTF8, "application/json");
            return response;
        }
    }

    [Theory]
    [InlineData("queued", "InProgress")]
    [InlineData("running", "InProgress")]
    [InlineData("succeeded", "Completed")]
    [InlineData("failed", "Failed")]
    public async Task Export_status_maps_worker_states_to_the_ones_the_export_page_settles_on(string worker, string expected)
    {
        var handler = new Recorder($$"""{"runId":"{{Guid.NewGuid():D}}","status":"{{worker}}"}""");
        var runner = new LocalExportRunner(new LocalMappingJobs(new HttpClient(handler) { BaseAddress = new Uri("http://worker:8090") }, Config(Local)));
        Assert.Equal(expected, await runner.ReadStatusAsync(Guid.NewGuid(), Guid.NewGuid().ToString("D"), default));
        Assert.StartsWith("/export/runs/", handler.Request!.RequestUri!.AbsolutePath);
        Assert.Null(await runner.ReadStatusAsync(Guid.NewGuid(), "not-a-guid", default));
    }

    [Fact]
    public void Export_is_configured_only_when_the_local_worker_is_enabled()
    {
        Assert.True(LocalExportRunner.Select(new FakeFactory(), Config(Local)).Configured);
        Assert.False(LocalExportRunner.Select(new FakeFactory(), Config([])).Configured);
    }

    sealed class FakeFactory : IHttpClientFactory
    {
        public HttpClient CreateClient(string name) => new();
    }

    [Fact]
    public async Task The_worker_token_is_accepted_on_gold_load_service_calls_and_other_tokens_are_not()
    {
        var url = $"/api/internal/mapping-execution/{Guid.NewGuid():D}/{Guid.NewGuid():D}/gold-load/claim";
        var body = new StringContent("{}", Encoding.UTF8, "application/json");
        var accepted = f.CreateClient();
        accepted.DefaultRequestHeaders.Authorization = new("Bearer", Token);
        Assert.NotEqual(HttpStatusCode.Unauthorized, (await accepted.PostAsync(url, body)).StatusCode);
        Assert.NotEqual(HttpStatusCode.Forbidden, (await accepted.PostAsync(url, new StringContent("{}", Encoding.UTF8, "application/json"))).StatusCode);

        var rejected = f.CreateClient();
        rejected.DefaultRequestHeaders.Authorization = new("Bearer", new string('f', 64));
        var denied = (await rejected.PostAsync(url, new StringContent("{}", Encoding.UTF8, "application/json"))).StatusCode;
        Assert.True(denied is HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden);
    }
}
