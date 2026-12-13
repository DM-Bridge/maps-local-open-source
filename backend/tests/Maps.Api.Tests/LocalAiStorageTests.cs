using System.Text;
using Maps.Api.Integrations;

namespace Maps.Api.Tests;

public sealed class LocalAiStorageTests : IDisposable
{
    readonly string root = Path.Combine(Path.GetTempPath(), $"maps-ai-results-{Guid.NewGuid():N}");

    [Fact]
    public async Task ConcurrentWritesKeepOneImmutableResultAndAllowIdenticalRetries()
    {
        const string key = "customers/company/projects/batch/target_confirmed/v1.json";
        var bytes = Encoding.UTF8.GetBytes("{\"name\":\"검증\"}");
        var stores = Enumerable.Range(0, 8).Select(_ => new LocalJsonObjectStore(root)).ToArray();
        var results = await Task.WhenAll(stores.Select(store => store.PutAsync(key, bytes, default)));
        Assert.Single(results.Where(created => created));
        await Assert.ThrowsAsync<TargetStoreException>(() => stores[0].PutAsync(key, "{}"u8.ToArray(), default));
        Assert.Equal(bytes, await new LocalJsonObjectStore(root).GetAsync(key, default));
        Assert.Single(Directory.EnumerateFiles(root, "*", SearchOption.AllDirectories));
    }

    [Theory]
    [InlineData("../escape.json")]
    [InlineData("customers/../escape.json")]
    [InlineData("customers\\escape.json")]
    [InlineData("/outside.json")]
    [InlineData("C:/outside.json")]
    [InlineData("customers//file.json")]
    public async Task RejectsInvalidObjectKeys(string key)
    {
        var store = new LocalJsonObjectStore(root);
        await Assert.ThrowsAsync<TargetStoreException>(() => store.PutAsync(key, "{}"u8.ToArray(), default));
        await Assert.ThrowsAsync<ResultStoreException>(() => store.GetAsync(key, default));
    }

    public void Dispose()
    {
        if (Directory.Exists(root)) Directory.Delete(root, recursive: true);
    }
}
