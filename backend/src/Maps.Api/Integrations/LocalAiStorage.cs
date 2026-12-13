using System.Text.RegularExpressions;
using Maps.Api.Endpoints;

namespace Maps.Api.Integrations;

internal sealed class LocalJsonObjectStore(string root) : IJsonObjectStore, IMappingResultReader, ITargetDocumentReader
{
    static readonly Regex Segment = new(@"\A[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}\z", RegexOptions.CultureInvariant);
    readonly string directory = Path.GetFullPath(root);

    string Resolve(string key, bool createParents)
    {
        var segments = key.Split('/');
        if (key.Length > 1024 || segments.Any(part => !Segment.IsMatch(part) || part.EndsWith('.')))
            throw new IOException("Invalid object key.");
        var path = directory;
        if (createParents) Directory.CreateDirectory(path);
        RejectLink(path);
        foreach (var part in segments[..^1])
        {
            path = Path.Combine(path, part);
            if (createParents) Directory.CreateDirectory(path);
            RejectLink(path);
        }
        path = Path.Combine(path, segments[^1]);
        RejectLink(path);
        return path;
    }

    static void RejectLink(string path)
    {
        try
        {
            if ((File.GetAttributes(path) & FileAttributes.ReparsePoint) != 0)
                throw new IOException("Object storage does not follow links.");
        }
        catch (FileNotFoundException) { }
        catch (DirectoryNotFoundException) { }
    }

    public async Task<byte[]?> GetAsync(string key, CancellationToken ct)
    {
        try { return await File.ReadAllBytesAsync(Resolve(key, false), ct); }
        catch (FileNotFoundException) { return null; }
        catch (DirectoryNotFoundException) { return null; }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        { throw new ResultStoreException("The local result object could not be read."); }
    }

    public async Task<bool> PutAsync(string key, byte[] content, CancellationToken ct)
    {
        string? pending = null;
        try
        {
            var path = Resolve(key, true);
            pending = Path.Combine(Path.GetDirectoryName(path)!, $".pending-{Guid.NewGuid():N}");
            await using (var stream = new FileStream(pending, FileMode.CreateNew, FileAccess.Write, FileShare.None, 8192, FileOptions.Asynchronous))
            {
                await stream.WriteAsync(content, ct);
                stream.Flush(flushToDisk: true);
            }
            ct.ThrowIfCancellationRequested();
            try { File.Move(pending, path, overwrite: false); }
            catch (IOException) when (File.Exists(path))
            {
                var existing = await File.ReadAllBytesAsync(Resolve(key, false), ct);
                if (existing.AsSpan().SequenceEqual(content)) return false;
                throw new TargetStoreException("A different document already exists at this object key.");
            }
            return true;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        { throw new TargetStoreException("The local result object could not be written."); }
        finally
        {
            if (pending is not null)
            {
                try { File.Delete(pending); }
                catch (Exception ex) when (ex is IOException or UnauthorizedAccessException) { }
            }
        }
    }
}

internal static class LocalAiStorage
{
    internal static bool Configured(IConfiguration settings) => !string.IsNullOrWhiteSpace(settings["Local:AiResultsRoot"]);

    internal static void AddLocalAiStorage(this IServiceCollection services, IConfiguration settings)
    {
        var root = settings["Local:AiResultsRoot"];
        if (string.IsNullOrWhiteSpace(root)) return;

        var targets = new LocalJsonObjectStore(Path.Combine(root, "targets"));
        var mappings = new LocalJsonObjectStore(Path.Combine(root, "mappings"));
        var delivery = new LocalJsonObjectStore(Path.Combine(root, "delivery"));
        services.AddSingleton<ITargetStore>(new AdlsTargetStore(targets, settings.GetValue<bool>("TargetStore:AllowWrites")));
        services.AddSingleton<ITargetDocumentReader>(targets);
        services.AddSingleton<IMappingResultReader>(mappings);
        services.AddSingleton<IMappingResultWriter>(new MappingResultWriter(mappings, settings.GetValue<bool>("MappingResultStore:AllowWrites")));
        services.AddSingleton(new Stage12PhysicalReviewStore(delivery, delivery, settings.GetValue<bool>("Stage12PhysicalReview:AllowWrites")));
        services.AddSingleton(new TargetModelDelivery(delivery, delivery));
    }
}
