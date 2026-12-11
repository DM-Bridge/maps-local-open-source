// 2026-12-11(금) [Azure 저장소 없이 로컬에서 파일을 올리고 worker가 읽게 하려고] 서명된 업로드 주소를 API가 직접 받아 landing 폴더에 저장하는 구현 추가
using System.Security.Cryptography;
using System.Text;

namespace Maps.Api.Integrations;

public class LocalUploadUrlIssuer(string landingRoot, string publicApiUrl, byte[] signingKey) : IUploadUrlIssuer
{
    const string LandingPrefix = "_landing/";

    public const string Route = "/api/local-upload";

    public Task<(string Url, DateTime ExpiresAt, string BlobPath)?> IssueAsync(Guid batchId, Guid fileId, string blobPath)
    {
        var expires = DateTime.UtcNow.Add(UploadUrlPolicy.Lifetime);
        var exp = new DateTimeOffset(expires).ToUnixTimeSeconds();
        var url = $"{publicApiUrl.TrimEnd('/')}{Route}?path={Uri.EscapeDataString(blobPath)}&exp={exp}&sig={Sign(blobPath, exp)}";
        return Task.FromResult<(string, DateTime, string)?>((url, expires, blobPath));
    }

    public bool IsValid(string blobPath, long exp, string sig) =>
        DateTimeOffset.UtcNow.ToUnixTimeSeconds() <= exp
        && CryptographicOperations.FixedTimeEquals(Encoding.ASCII.GetBytes(Sign(blobPath, exp)), Encoding.ASCII.GetBytes(sig));

    public string? LocalPath(string blobPath)
    {
        if (!blobPath.StartsWith(LandingPrefix, StringComparison.Ordinal)) return null;
        var relative = blobPath[LandingPrefix.Length..];
        if (relative.Split('/').Any(part => part is ".." or ".")) return null;
        var root = Path.GetFullPath(landingRoot);
        var full = Path.GetFullPath(Path.Combine(root, relative));
        return full.StartsWith(root, StringComparison.Ordinal) ? full : null;
    }

    public Task<bool> ExistsWithPrefixAsync(string pathPrefix) => Task.FromResult(Matches(pathPrefix).Any());

    public Task<HashSet<string>> ListPathsAsync(string pathPrefix) =>
        Task.FromResult(Matches(pathPrefix).Select(ToBlobPath).ToHashSet());

    public Task<bool> DeleteFolderAsync(string folderPath)
    {
        if (string.IsNullOrWhiteSpace(folderPath.Trim('/'))) throw new ArgumentException("삭제할 폴더 경로가 비어 있어요.", nameof(folderPath));
        var local = LocalPath(folderPath.Trim('/'));
        if (local is null || !Directory.Exists(local)) return Task.FromResult(false);
        Directory.Delete(local, recursive: true);
        return Task.FromResult(true);
    }

    IEnumerable<string> Matches(string pathPrefix)
    {
        var local = LocalPath(pathPrefix.TrimEnd('/'));
        if (local is null) return [];
        if (pathPrefix.EndsWith('/'))
            return Directory.Exists(local) ? Directory.EnumerateFiles(local, "*", SearchOption.AllDirectories) : [];
        var parent = Path.GetDirectoryName(local);
        if (parent is null || !Directory.Exists(parent)) return [];
        var name = Path.GetFileName(local);
        return Directory.EnumerateFileSystemEntries(parent, "*").Where(entry => Path.GetFileName(entry).StartsWith(name, StringComparison.Ordinal))
            .SelectMany(entry => Directory.Exists(entry) ? Directory.EnumerateFiles(entry, "*", SearchOption.AllDirectories) : [entry]);
    }

    string ToBlobPath(string file) =>
        LandingPrefix + Path.GetRelativePath(Path.GetFullPath(landingRoot), file).Replace('\\', '/');

    string Sign(string blobPath, long exp)
    {
        using var hmac = new HMACSHA256(signingKey);
        return Convert.ToHexString(hmac.ComputeHash(Encoding.UTF8.GetBytes($"{blobPath}\n{exp}"))).ToLowerInvariant();
    }
}
