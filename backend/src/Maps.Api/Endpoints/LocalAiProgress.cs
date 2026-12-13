using System.Text.Json;

namespace Maps.Api.Endpoints;

internal static class LocalAiProgress
{
    static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    internal static bool IsStreaming(HttpContext context) => context.Items.ContainsKey(typeof(LocalAiProgress));

    internal static Task ReportAsync(HttpContext context, string phase, int completed, int? total = null) =>
        IsStreaming(context) ? WriteAsync(context, new { type = "progress", phase, completed, total }) : Task.CompletedTask;

    internal static async Task StreamAsync(HttpContext context, Func<HttpContext, Task<IResult>> action)
    {
        context.Items[typeof(LocalAiProgress)] = true;
        context.Response.ContentType = "application/x-ndjson; charset=utf-8";
        context.Response.Headers.CacheControl = "no-store";
        var result = await action(context);
        var status = (result as IStatusCodeHttpResult)?.StatusCode ?? StatusCodes.Status200OK;
        var value = (result as IValueHttpResult)?.Value;
        await WriteAsync(context, new { type = "result", status, body = value });
    }

    static async Task WriteAsync(HttpContext context, object value)
    {
        var cancellation = context.RequestAborted;
        await context.Response.WriteAsync(JsonSerializer.Serialize(value, Json) + "\n", cancellation);
        await context.Response.Body.FlushAsync(cancellation);
    }
}
