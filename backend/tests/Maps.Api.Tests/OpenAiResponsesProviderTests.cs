using System.Net;
using System.Net.Http.Json;
using System.Security.Claims;
using System.Text.Json;
using Maps.Api.Auth;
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
        using var services = new ServiceCollection().AddSingleton<IConfiguration>(settings)
            .AddSingleton<LocalAiRecommendationCache>().AddSingleton<OpenAiBudget>().AddSingleton<OpenAiResponsesProvider>()
            .AddHttpClient("maps-openai-public").ConfigurePrimaryHttpMessageHandler(() => handler).Services.BuildServiceProvider();
        var context = new DefaultHttpContext
        {
            RequestServices = services,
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
