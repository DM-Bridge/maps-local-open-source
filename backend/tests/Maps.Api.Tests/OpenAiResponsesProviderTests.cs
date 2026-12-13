using System.Net;
using System.Net.Http.Json;
using System.Security.Claims;
using System.Text.Json;
using Maps.Api.Auth;
using Maps.Api.Data;
using Maps.Api.Domain;
using Microsoft.EntityFrameworkCore;
using Maps.Api.Endpoints;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace Maps.Api.Tests;

public sealed class OpenAiResponsesProviderTests : IDisposable
{
    readonly string root = Path.Combine(Path.GetTempPath(), $"maps-openai-test-{Guid.NewGuid():N}");

    [Fact]
    public async Task SendsMinimizedApprovedMetadataAndReusesOnlyTheSameScope()
    {
        var batch = Guid.NewGuid();
        var settings = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Ai:Provider"] = "openai", ["Ai:OpenAiExternalEnabled"] = "true", ["Ai:OpenAiApiKey"] = "mock-api-key",
            ["Ai:OpenAiAllowedBatches"] = batch.ToString("D"), ["Ai:OpenAiMonthlyCalls"] = "1", ["Local:AiResultsRoot"] = root,
        }).Build();
        using var handler = new OpenAiStub();
        var database = Guid.NewGuid().ToString();
        using var services = new ServiceCollection().AddSingleton<IConfiguration>(settings)
            .AddDbContext<MapsDbContext>(options => options.UseInMemoryDatabase(database))
            .AddSingleton<LocalAiRecommendationCache>().AddSingleton<OpenAiBudget>().AddSingleton<OpenAiResponsesProvider>()
            .AddHttpClient("maps-openai-public").ConfigurePrimaryHttpMessageHandler(() => handler).Services.BuildServiceProvider();
        using var scope = services.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<MapsDbContext>();
        db.Batches.Add(new Batch { Id = batch, RunId = "fixture-1", CompanyId = Guid.NewGuid() });
        await db.SaveChangesAsync();
        var context = new DefaultHttpContext
        {
            RequestServices = scope.ServiceProvider,
            User = new ClaimsPrincipal(new ClaimsIdentity([new(ClaimTypes.Role, Roles.Admin), new(ClaimTypes.Name, "fixture")], "test")),
        };
        var messages = new object[] { new { role = "system", content = "Return JSON." }, new { role = "user", content =
            """{"sourceColumn":"주문번호","customerMetadata":"sensitive note","question":"fixture@example.com"}""" } };
        OpenAiResponsesProvider.BindBatch(context, Guid.NewGuid());
        await Assert.ThrowsAsync<AzureEvidenceUnavailableException>(() => AiChatCompletion.CompleteAsync(context, messages, 256, 20));
        Assert.Equal(0, handler.Calls);

        OpenAiResponsesProvider.BindBatch(context, batch);
        LocalAiRecommendationCache.Scope(context, "source-1:target-1");
        var answer = await AiChatCompletion.CompleteAsync(context, messages, 256, 20, validateCache: _ => true);
        Assert.Equal("{\"term\":\"주문번호\"}", answer);
        Assert.Equal(answer, await AiChatCompletion.CompleteAsync(context, messages, 256, 20, validateCache: _ => true));
        Assert.Equal(1, handler.Calls);
        Assert.Contains("주문번호", handler.UserInput);
        Assert.Contains("[REDACTED]", handler.UserInput);
        Assert.DoesNotContain("sensitive note", handler.UserInput);
        Assert.DoesNotContain("fixture@example.com", handler.UserInput);

        LocalAiRecommendationCache.Scope(context, "source-1:target-2");
        Assert.False(new OpenAiBudget(settings).TryReserve(context, 0.001m));
        await Assert.ThrowsAsync<AzureEvidenceUnavailableException>(() => AiChatCompletion.CompleteAsync(context, messages, 256, 20, validateCache: _ => true));
        Assert.Equal(1, handler.Calls);
    }

    [Fact]
    public async Task AllowsNewOpenBatchesWithoutAnAllowlistAndRejectsUntrustedOrClosedBatches()
    {
        var first = Guid.NewGuid();
        var second = Guid.NewGuid();
        var closed = Guid.NewGuid();
        var rejected = Guid.NewGuid();
        var settings = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Ai:Provider"] = "openai", ["Ai:OpenAiExternalEnabled"] = "true", ["Ai:OpenAiApiKey"] = "mock-api-key",
            ["Local:AiResultsRoot"] = root,
        }).Build();
        using var handler = new OpenAiStub();
        var database = Guid.NewGuid().ToString();
        using var services = new ServiceCollection().AddSingleton<IConfiguration>(settings)
            .AddDbContext<MapsDbContext>(options => options.UseInMemoryDatabase(database))
            .AddSingleton<LocalAiRecommendationCache>().AddSingleton<OpenAiBudget>().AddSingleton<OpenAiResponsesProvider>()
            .AddHttpClient("maps-openai-public").ConfigurePrimaryHttpMessageHandler(() => handler).Services.BuildServiceProvider();
        using var scope = services.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<MapsDbContext>();
        db.Batches.AddRange(
            new Batch { Id = first, RunId = "fixture-1", CompanyId = Guid.NewGuid() },
            new Batch { Id = second, RunId = "fixture-2", CompanyId = Guid.NewGuid() },
            new Batch { Id = closed, RunId = "fixture-3", CompanyId = Guid.NewGuid(), FinishedAt = DateTime.UtcNow },
            new Batch { Id = rejected, RunId = "fixture-4", CompanyId = Guid.NewGuid(), RejectedAt = DateTime.UtcNow });
        await db.SaveChangesAsync();
        var admin = new ClaimsPrincipal(new ClaimsIdentity([new(ClaimTypes.Role, Roles.Admin), new(ClaimTypes.Name, "fixture")], "test"));
        var context = new DefaultHttpContext { RequestServices = scope.ServiceProvider, User = admin };
        var messages = new object[] { new { role = "system", content = "Return JSON." },
            new { role = "user", content = """{"sourceColumn":"order_id"}""" } };
        Task<string> Complete() => AiChatCompletion.CompleteAsync(context, messages, 256, 20, validateCache: _ => true);

        await Assert.ThrowsAsync<AzureEvidenceUnavailableException>(Complete);
        foreach (var invalid in new[] { Guid.Empty, Guid.NewGuid(), closed, rejected })
        {
            OpenAiResponsesProvider.BindBatch(context, invalid);
            await Assert.ThrowsAsync<AzureEvidenceUnavailableException>(Complete);
        }
        OpenAiResponsesProvider.BindBatch(context, first);
        context.User = new ClaimsPrincipal(new ClaimsIdentity([new(ClaimTypes.Role, Roles.Viewer)], "test"));
        await Assert.ThrowsAsync<AzureEvidenceUnavailableException>(Complete);
        context.User = new ClaimsPrincipal(new ClaimsIdentity([new(ClaimTypes.Role, Roles.Admin)]));
        await Assert.ThrowsAsync<AzureEvidenceUnavailableException>(Complete);
        context.User = admin;
        settings["Ai:OpenAiExternalEnabled"] = "false";
        await Assert.ThrowsAsync<AzureEvidenceUnavailableException>(Complete);
        settings["Ai:OpenAiExternalEnabled"] = "true";
        settings["Ai:OpenAiApiKey"] = "";
        await Assert.ThrowsAsync<AzureEvidenceUnavailableException>(Complete);
        settings["Ai:OpenAiApiKey"] = "mock-api-key";
        settings["Ai:OpenAiAllowedBatches"] = "invalid";
        await Assert.ThrowsAsync<AzureEvidenceUnavailableException>(Complete);
        Assert.Equal(0, handler.Calls);

        settings["Ai:OpenAiAllowedBatches"] = "";
        LocalAiRecommendationCache.Scope(context, "same-fixture-scope");
        await Complete();
        await Complete();
        Assert.Equal(1, handler.Calls);
        OpenAiResponsesProvider.BindBatch(context, second);
        await Complete();
        Assert.Equal(2, handler.Calls);
        settings["Ai:OpenAiAllowedBatches"] = first.ToString("D");
        await Assert.ThrowsAsync<AzureEvidenceUnavailableException>(Complete);
        Assert.Equal(2, handler.Calls);
    }

    [Fact]
    public void DefaultCallLimitsAllowMoreThanTwelveReservationsAndRetainCostCaps()
    {
        var settings = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Local:AiResultsRoot"] = root,
        }).Build();
        var context = new DefaultHttpContext
        {
            User = new ClaimsPrincipal(new ClaimsIdentity([new(ClaimTypes.Role, Roles.Admin), new(ClaimTypes.Name, "fixture")], "test")),
        };
        var budget = new OpenAiBudget(settings);
        for (var i = 0; i < 100; i++)
            Assert.True(budget.TryReserve(context, 0.0001m));
        Assert.False(budget.TryReserve(context, 0.0001m));

        context.User = new ClaimsPrincipal(new ClaimsIdentity([new(ClaimTypes.Role, Roles.Admin), new(ClaimTypes.Name, "fixture-2")], "test"));
        Assert.True(budget.TryReserve(context, 0.0001m));
        Assert.False(budget.TryReserve(context, 0.03m));
    }

    [Theory]
    [InlineData("incomplete", "output_text")]
    [InlineData("completed", "refusal")]
    public void RejectsIncompleteAndRefusedResponses(string status, string kind)
    {
        var output = new[]
        {
            new { type = "message", role = "assistant", content = new[] { new { type = kind, text = "{}" } } },
        };
        Assert.Throws<AzureEvidenceUnavailableException>(() => OpenAiResponsesProvider.Parse(JsonSerializer.SerializeToElement(new { status, output })));
    }

    sealed class OpenAiStub : HttpMessageHandler
    {
        internal int Calls { get; private set; }
        internal string UserInput { get; private set; } = "";

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Calls++;
            Assert.Equal("https://api.openai.com/v1/responses", request.RequestUri?.OriginalString);
            Assert.Equal("Bearer", request.Headers.Authorization?.Scheme);
            using var body = JsonDocument.Parse(await request.Content!.ReadAsStringAsync(cancellationToken));
            Assert.False(body.RootElement.GetProperty("store").GetBoolean());
            Assert.Equal("gpt-6-luna", body.RootElement.GetProperty("model").GetString());
            Assert.Equal("json_object", body.RootElement.GetProperty("text").GetProperty("format").GetProperty("type").GetString());
            UserInput = body.RootElement.GetProperty("input")[1].GetProperty("content").GetString()!;
            return new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = JsonContent.Create(new { status = "completed", usage = new { input_tokens = 80, output_tokens = 8 },
                    output = new[] { new { type = "message", role = "assistant", content = new[] { new { type = "output_text", text = "{\"term\":\"주문번호\"}" } } } } }),
            };
        }
    }

    public void Dispose()
    {
        if (Directory.Exists(root)) Directory.Delete(root, recursive: true);
    }
}
