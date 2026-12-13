using System.Data.Common;
using Microsoft.EntityFrameworkCore.Diagnostics;

namespace Maps.Api.Endpoints;

// Record database timings without collecting command text, arguments, or connection details.
internal sealed class LocalAiSqlMetrics : DbCommandInterceptor
{
    internal static readonly LocalAiSqlMetrics Instance = new();

    static T Measured<T>(CommandExecutedEventData eventData, T result)
    {
        LocalAiMetrics.RecordCurrent("app_sql", eventData.Duration);
        return result;
    }

    public override DbDataReader ReaderExecuted(DbCommand command, CommandExecutedEventData eventData, DbDataReader result) =>
        Measured(eventData, result);
    public override ValueTask<DbDataReader> ReaderExecutedAsync(DbCommand command, CommandExecutedEventData eventData,
        DbDataReader result, CancellationToken cancellationToken = default) =>
        ValueTask.FromResult(Measured(eventData, result));

    public override int NonQueryExecuted(DbCommand command, CommandExecutedEventData eventData, int result) =>
        Measured(eventData, result);
    public override ValueTask<int> NonQueryExecutedAsync(DbCommand command, CommandExecutedEventData eventData,
        int result, CancellationToken cancellationToken = default) =>
        ValueTask.FromResult(Measured(eventData, result));

    public override object? ScalarExecuted(DbCommand command, CommandExecutedEventData eventData, object? result) =>
        Measured(eventData, result);
    public override ValueTask<object?> ScalarExecutedAsync(DbCommand command, CommandExecutedEventData eventData,
        object? result, CancellationToken cancellationToken = default) =>
        ValueTask.FromResult(Measured(eventData, result));

    public override void CommandFailed(DbCommand command, CommandErrorEventData eventData) =>
        LocalAiMetrics.RecordCurrent("app_sql_failed", eventData.Duration);
    public override Task CommandFailedAsync(DbCommand command, CommandErrorEventData eventData,
        CancellationToken cancellationToken = default)
    {
        CommandFailed(command, eventData);
        return Task.CompletedTask;
    }
}

internal sealed class LocalAiConnectionMetrics : DbConnectionInterceptor
{
    internal static readonly LocalAiConnectionMetrics Instance = new();

    public override void ConnectionOpened(DbConnection connection, ConnectionEndEventData eventData) =>
        LocalAiMetrics.RecordCurrent("app_sql_open", eventData.Duration);
    public override Task ConnectionOpenedAsync(DbConnection connection, ConnectionEndEventData eventData,
        CancellationToken cancellationToken = default)
    {
        ConnectionOpened(connection, eventData);
        return Task.CompletedTask;
    }
}
