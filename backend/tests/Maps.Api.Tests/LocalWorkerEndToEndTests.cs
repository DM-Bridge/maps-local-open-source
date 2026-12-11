// 2026-12-11(금) [Azure · Fabric 없이 웹 API가 로컬 worker로 업로드부터 Silver 적재까지 이어지는지 확인하려고] 실제 worker를 부르는 통합 테스트와 로컬 업로드 단위 테스트 추가
using System.Net;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Maps.Api.Data;
using Maps.Api.Integrations;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Maps.Api.Tests;

public class LocalUploadUrlIssuerTests : IDisposable
{
    readonly string root = Path.Combine(Path.GetTempPath(), "maps-landing-" + Guid.NewGuid().ToString("N"));
    readonly LocalUploadUrlIssuer issuer;

    public LocalUploadUrlIssuerTests() => issuer = new LocalUploadUrlIssuer(root, "http://localhost:5080", new byte[32]);

    public void Dispose() { if (Directory.Exists(root)) Directory.Delete(root, true); }

    [Fact]
    public async Task 서명한_주소만_유효하고_만료되거나_바뀐_경로는_거부한다()
    {
        var issued = (await issuer.IssueAsync(Guid.NewGuid(), Guid.NewGuid(), "_landing/ingest_date=2026-12-11/batch_id=b/customer_id=c/customer_name=n/a.csv"))!.Value;
        var query = System.Web.HttpUtility.ParseQueryString(new Uri(issued.Url).Query);
        var exp = long.Parse(query["exp"]!);
        Assert.True(issuer.IsValid(issued.BlobPath, exp, query["sig"]!));
        Assert.False(issuer.IsValid(issued.BlobPath + "x", exp, query["sig"]!));
        Assert.False(issuer.IsValid(issued.BlobPath, exp - 3600 * 24, query["sig"]!));
        Assert.False(issuer.IsValid(issued.BlobPath, exp, "00" + query["sig"]![2..]));
    }

    [Fact]
    public void 폴더_밖을_가리키는_경로는_저장하지_않는다()
    {
        Assert.Null(issuer.LocalPath("_landing/../secret.csv"));
        Assert.Null(issuer.LocalPath("other/a.csv"));
        Assert.NotNull(issuer.LocalPath("_landing/ingest_date=2026-12-11/a.csv"));
    }

    [Fact]
    public async Task 접두어_확인과_목록과_폴더_삭제가_저장_경로와_맞는다()
    {
        const string dir = "_landing/ingest_date=2026-12-11/batch_id=b/customer_id=c/customer_name=n";
        var file = issuer.LocalPath($"{dir}/a.csv")!;
        Directory.CreateDirectory(Path.GetDirectoryName(file)!);
        await File.WriteAllTextAsync(file, "x");

        Assert.True(await issuer.ExistsWithPrefixAsync($"{dir}/a.csv"));
        Assert.False(await issuer.ExistsWithPrefixAsync($"{dir}/b.csv"));
        Assert.Equal([$"{dir}/a.csv"], (await issuer.ListPathsAsync("_landing/ingest_date=2026-12-11/batch_id=b/")).ToArray());
        Assert.True(await issuer.DeleteFolderAsync("_landing/ingest_date=2026-12-11/batch_id=b"));
        Assert.False(File.Exists(file));
        Assert.False(await issuer.DeleteFolderAsync("_landing/ingest_date=2026-12-11/batch_id=b"));
    }
}

public class LocalWorkerEndToEndTests : IClassFixture<LocalWorkerEndToEndTests.Factory>
{
    static readonly string? WorkerUrl = Environment.GetEnvironmentVariable("MAPS_TEST_WORKER_URL");
    static readonly string? LandingRoot = Environment.GetEnvironmentVariable("MAPS_TEST_LANDING_ROOT");

    sealed class ErrorLog : Microsoft.Extensions.Logging.ILoggerProvider, Microsoft.Extensions.Logging.ILogger
    {
        public static readonly List<string> Entries = [];
        public Microsoft.Extensions.Logging.ILogger CreateLogger(string category) => this;
        public void Dispose() { }
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(Microsoft.Extensions.Logging.LogLevel level) => level >= Microsoft.Extensions.Logging.LogLevel.Error;
        public void Log<TState>(Microsoft.Extensions.Logging.LogLevel level, Microsoft.Extensions.Logging.EventId id, TState state, Exception? ex, Func<TState, Exception?, string> fmt)
        {
            if (level >= Microsoft.Extensions.Logging.LogLevel.Error) lock (Entries) Entries.Add(fmt(state, ex) + " " + ex);
        }
    }

    public class Factory : WebApplicationFactory<Program>
    {
        protected override void ConfigureWebHost(Microsoft.AspNetCore.Hosting.IWebHostBuilder b)
        {
            b.UseSetting("Local:WorkerUrl", WorkerUrl ?? "http://localhost:1");
            b.UseSetting("Local:LandingRoot", LandingRoot ?? Path.GetTempPath());
            b.UseSetting("Local:UploadSigningKey", "test-key");
            
            b.ConfigureServices(s =>
            {
                foreach (var x in s.Where(x => x.ServiceType.FullName!.Contains("DbContextOptions")).ToList()) s.Remove(x);
                s.AddDbContext<MapsDbContext>(o => o.UseInMemoryDatabase("local-worker"));
                s.AddSingleton<Microsoft.Extensions.Logging.ILoggerProvider>(new ErrorLog());
            });
        }
    }

    readonly Factory f;
    public LocalWorkerEndToEndTests(Factory f) => this.f = f;

    HttpClient As(string role)
    {
        var c = f.CreateClient();
        c.DefaultRequestHeaders.Add("X-Dev-Role", role);
        c.Timeout = TimeSpan.FromMinutes(5);
        return c;
    }

    async Task<string> WaitAsync(string url, int seconds = 420)
    {
        var admin = As("admin");
        var deadline = DateTime.UtcNow.AddSeconds(seconds);
        string text;
        do
        {
            await Task.Delay(3000);
            text = await admin.GetStringAsync(url);
        } while (JsonDocument.Parse(text).RootElement.GetProperty("status").GetString() == "running" && DateTime.UtcNow < deadline);
        return text;
    }

    [Fact]
    public async Task 업로드부터_브론즈_프로파일링_DQ_실버까지_웹_API로_이어진다()
    {
        if (string.IsNullOrWhiteSpace(WorkerUrl) || string.IsNullOrWhiteSpace(LandingRoot)) return;

        var samplePath = Environment.GetEnvironmentVariable("MAPS_TEST_SAMPLE_CSV");
        if (string.IsNullOrWhiteSpace(samplePath)) return;
        var csv = await File.ReadAllTextAsync(samplePath);

        await As("admin").PostAsJsonAsync("/api/companies", new { name = "로컬사", industry = "금융", status = "활성", memo = "", retention = "완료 후 30일", consent = true, contacts = new object[0] });
        var members = JsonDocument.Parse(await As("requester").GetStringAsync("/api/members/selectable")).RootElement;
        var companyId = members.EnumerateArray().First(t => t.GetProperty("company").GetString() == "로컬사").GetProperty("id").GetString()!;
        var created = await As("requester").PostAsJsonAsync("/api/batches", new { companyId });
        var batch = JsonDocument.Parse(await created.Content.ReadAsStringAsync()).RootElement.GetProperty("id").GetString()!;

        var issued = await As("requester").PostAsJsonAsync($"/api/batches/{batch}/files/sas", new[] { new { name = "customers.csv", size = Encoding.UTF8.GetByteCount(csv) } });
        Assert.Equal(HttpStatusCode.OK, issued.StatusCode);
        var item = JsonDocument.Parse(await issued.Content.ReadAsStringAsync()).RootElement[0];
        var uploadUrl = item.GetProperty("uploadUrl").GetString()!;
        var relative = uploadUrl[uploadUrl.IndexOf("/api/local-upload", StringComparison.Ordinal)..];

        using var put = new HttpRequestMessage(HttpMethod.Put, relative) { Content = new StringContent(csv, Encoding.UTF8) };
        put.Headers.Add("x-ms-blob-type", "BlockBlob");
        put.Headers.Add("If-None-Match", "*");
        Assert.Equal(HttpStatusCode.Created, (await f.CreateClient().SendAsync(put)).StatusCode);
        using var again = new HttpRequestMessage(HttpMethod.Put, relative) { Content = new StringContent(csv, Encoding.UTF8) };
        again.Headers.Add("If-None-Match", "*");
        Assert.Equal(HttpStatusCode.Conflict, (await f.CreateClient().SendAsync(again)).StatusCode);

        Assert.Equal(HttpStatusCode.OK, (await As("requester").PostAsync($"/api/batches/{batch}/upload/complete", null)).StatusCode);
        Assert.Equal(HttpStatusCode.Accepted, (await As("admin").PostAsync($"/api/batches/{batch}/start", null)).StatusCode);
        Assert.Equal("succeeded", JsonDocument.Parse(await WaitAsync($"/api/batches/{batch}/run")).RootElement.GetProperty("status").GetString());

        var bronze = JsonDocument.Parse(await As("admin").GetStringAsync($"/api/batches/{batch}/bronze")).RootElement;
        Assert.Contains("customers.csv", bronze.GetRawText());
        Assert.Equal(HttpStatusCode.OK, (await As("admin").PostAsync($"/api/batches/{batch}/bronze/confirm", null)).StatusCode);

        Assert.Equal(HttpStatusCode.Accepted, (await As("admin").PostAsync($"/api/batches/{batch}/profiling/start", null)).StatusCode);
        Assert.Equal("succeeded", JsonDocument.Parse(await WaitAsync($"/api/batches/{batch}/profiling/run")).RootElement.GetProperty("status").GetString());

        var profilingRes = await As("admin").GetAsync($"/api/batches/{batch}/profiling");
        Assert.True(profilingRes.IsSuccessStatusCode, string.Join("\n", ErrorLog.Entries));
        var profiling = await profilingRes.Content.ReadAsStringAsync();
        Assert.Contains("customer_no", profiling);
        var dq = await As("admin").GetStringAsync($"/api/batches/{batch}/dq");
        var counts = JsonDocument.Parse(dq).RootElement;
        Assert.Equal(20, counts.GetProperty("total").GetInt32());
        Assert.Equal(18, counts.GetProperty("ok").GetInt32());
        Assert.Equal(2, counts.GetProperty("quarantined").GetInt32());

        var quarantine = JsonDocument.Parse(await As("admin").GetStringAsync($"/api/batches/{batch}/quarantine")).RootElement;
        Assert.Equal(2, quarantine.GetProperty("total").GetInt32());
        Assert.Equal(2, quarantine.GetProperty("rows").GetArrayLength());
        Assert.Contains("invalid-email", quarantine.GetRawText());

        using var scope = f.Services.CreateScope();
        var fileId = (await scope.ServiceProvider.GetRequiredService<MapsDbContext>().BatchFiles.FirstAsync(x => x.BatchId == Guid.Parse(batch))).Id.ToString();
        Assert.Equal(HttpStatusCode.NoContent, (await As("admin").PostAsJsonAsync($"/api/batches/{batch}/dq-review/decisions", new { fileIds = new[] { fileId }, decision = "silver" })).StatusCode);
        Assert.Equal(HttpStatusCode.Accepted, (await As("admin").PostAsJsonAsync($"/api/batches/{batch}/dq-review/silver-load", new { fileIds = new[] { fileId } })).StatusCode);
        var worker = scope.ServiceProvider.GetRequiredService<LocalWorkerClient>();
        var loaded = new List<WorkerRow>();
        for (var i = 0; i < 60 && !loaded.Any(r => r.S("run_status") == "SUCCEEDED"); i++)
        {
            await Task.Delay(5000);
            loaded = await worker.QueryAsync("SELECT * FROM LH_MAPS_META__dbo.silver_load_history WHERE source_batch_id = :b", new { b = batch }, CancellationToken.None);
        }
        Assert.Single(loaded);
        Assert.Equal("SUCCEEDED", loaded[0].S("run_status"));
        Assert.Equal(18, loaded[0].L("loaded_row_count") ?? -1);
    }
}
