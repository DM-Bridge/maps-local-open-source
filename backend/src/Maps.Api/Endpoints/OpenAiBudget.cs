using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Maps.Api.Auth;

namespace Maps.Api.Endpoints;

internal sealed class OpenAiBudget(IConfiguration settings)
{
    readonly object sync = new();

    sealed record Usage(string Month, string Day, int MonthlyCalls, decimal MonthlyUsd, decimal DailyUsd,
        Dictionary<string, int> DailyActors);

    internal bool TryReserve(HttpContext context, decimal maximumUsd)
    {
        var root = settings["Local:AiResultsRoot"];
        var user = context.User.FindFirst("oid")?.Value ?? context.User.FindFirst(System.Security.Claims.ClaimTypes.NameIdentifier)?.Value
            ?? context.User.Identity?.Name;
        if (string.IsNullOrWhiteSpace(root) || string.IsNullOrWhiteSpace(user) || !context.User.IsInRole(Roles.Admin)) return false;
        var actor = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(user)));
        var date = DateTimeOffset.UtcNow;
        var month = date.ToString("yyyy-MM", System.Globalization.CultureInfo.InvariantCulture);
        var day = date.ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture);
        lock (sync)
        {
            var dir = Path.GetFullPath(root);
            Directory.CreateDirectory(dir);
            var path = Path.Combine(dir, "openai-usage.json");
            var usage = File.Exists(path) ? JsonSerializer.Deserialize<Usage>(File.ReadAllBytes(path))
                ?? throw new InvalidOperationException("Cloud budget state is invalid.") : null;
            if (usage?.Month != month) usage = new(month, day, 0, 0, 0, new(StringComparer.Ordinal));
            if (usage.Day != day) usage = usage with { Day = day, DailyUsd = 0, DailyActors = new(StringComparer.Ordinal) };
            var actorCalls = usage.DailyActors.GetValueOrDefault(actor);
            if (usage.MonthlyCalls >= settings.GetValue("Ai:OpenAiMonthlyCalls", 1000) ||
                actorCalls >= settings.GetValue("Ai:OpenAiDailyCallsPerUser", 100) ||
                usage.MonthlyUsd + maximumUsd > settings.GetValue("Ai:OpenAiMonthlyUsd", 0.03m) ||
                usage.DailyUsd + maximumUsd > settings.GetValue("Ai:OpenAiDailyUsd", 0.03m)) return false;

            usage.DailyActors[actor] = actorCalls + 1;
            usage = usage with { MonthlyCalls = usage.MonthlyCalls + 1, MonthlyUsd = usage.MonthlyUsd + maximumUsd,
                DailyUsd = usage.DailyUsd + maximumUsd };
            var pending = path + "." + Guid.NewGuid().ToString("N");
            try
            {
                using (var stream = new FileStream(pending, FileMode.CreateNew, FileAccess.Write, FileShare.None))
                {
                    JsonSerializer.Serialize(stream, usage);
                    stream.Flush(flushToDisk: true);
                }
                File.Move(pending, path, overwrite: true);
            }
            finally { if (File.Exists(pending)) File.Delete(pending); }
            return true;
        }
    }
}
