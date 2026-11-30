using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Exporter;

/// <summary>
/// The result of one straggler-guard check: the last observed count of open writing
/// transactions that started before the window's collection cutoff, and the total time spent
/// waiting for them to close. `WaitSeconds` is 0 when the first check already found none.
/// </summary>
public sealed record StragglerGuardResult(long LastCount, double WaitSeconds);

/// <summary>
/// Before a window is read, checks whether another session (not this exporter) still has an open writing transaction
/// that started before the window's collection cutoff. If so, it waits and re-checks, up to a bounded number of tries,
/// then proceeds regardless: this guard only warns, it never fails or blocks a run past its cap. `WaitAsync` is
/// injectable so tests never sleep for real.
///
/// The export's login is not a member of `pg_read_all_stats` and not the store owner, so for the collectors' sessions
/// `pg_stat_activity` shows it NULL `state`, `backend_xid` and `xact_start`, and a count it runs itself is always 0. A
/// Darling store therefore has `collect.export_straggler_count`, a SECURITY DEFINER function that runs the same count as
/// the store owner and returns only the number. Once per run the guard probes for that function and its EXECUTE
/// privilege (the export's deployment grants EXECUTE to its login). When either is missing, or the probe fails, it counts
/// from `pg_stat_activity` as before and prints <see cref="FallbackLine"/> once.
/// </summary>
public static class StragglerGuard
{
    /// <summary>
    /// `/* darling-export:straggler_guard */` tags the statement for easy identification in
    /// pg_stat_statements/logs. `backend_xid IS NOT NULL` limits the count to sessions that
    /// have actually written something (assigned a transaction ID), so Darling's own long
    /// MCP reads never count, and `application_name IS DISTINCT FROM @application_name`
    /// (the exporter's own `application_name`) excludes the exporter's own connections.
    /// Darling's `ExportStragglerCountFunction` runs this same predicate: change both together.
    /// </summary>
    public const string Sql = """
        /* darling-export:straggler_guard */ SELECT count(*) FROM pg_stat_activity
        WHERE datname = current_database() AND pid <> pg_backend_pid()
          AND application_name IS DISTINCT FROM @application_name
          AND backend_type = 'client backend' AND state <> 'idle'
          AND backend_xid IS NOT NULL AND xact_start < @collection_to
        """;

    /// <summary>The Darling store's count function (Darling's `ExportStragglerCountFunction`), schema-qualified.</summary>
    public const string CountFunctionName = "collect.export_straggler_count";

    /// <summary>
    /// <see cref="CountFunctionName"/> with its argument types, as `to_regprocedure` reads it. A drift from the function
    /// Darling creates makes the probe read false, which the live function-path tests catch.
    /// </summary>
    public const string CountFunctionSignature = $"{CountFunctionName}(timestamptz,text)";

    /// <summary>
    /// True only when the count function exists and this login may EXECUTE it. `to_regprocedure` returns NULL for a
    /// missing function or schema instead of raising, and `NULL AND ...` here is false.
    /// </summary>
    public const string ProbeSql = $"""
        /* darling-export:straggler_guard */ SELECT COALESCE(p.fn IS NOT NULL AND has_function_privilege(p.fn, 'EXECUTE'), false)
        FROM (SELECT to_regprocedure('{CountFunctionSignature}')::oid AS fn) AS p
        """;

    /// <summary>The count through the function: the same predicate as <see cref="Sql"/>, run as the store owner.</summary>
    public const string FunctionSql = $"""
        /* darling-export:straggler_guard */ SELECT {CountFunctionName}(@collection_to, @application_name)
        """;

    /// <summary>The one line a run prints when it counts from `pg_stat_activity` itself.</summary>
    public const string FallbackLine =
        "straggler_guard: count function not available; counting from pg_stat_activity (other roles' sessions are hidden)";

    public const int MaxRetries = 5;
    public static readonly TimeSpan RetryDelay = TimeSpan.FromSeconds(60);

    /// <summary>
    /// Runs the guard for one window. <paramref name="collectionTo"/> is the window's `--to`
    /// for the fresh family, or `--to + 2h` for Query Store (the same cutoff the exporter
    /// query itself trusts for a complete read). <paramref name="waitAsync"/> defaults to a
    /// real `Task.Delay`; tests pass a no-op so the up-to-5-minute wait never actually runs. The count function is probed
    /// once, before the first check; <paramref name="output"/> gets <see cref="FallbackLine"/> when the guard falls back.
    /// </summary>
    public static async Task<StragglerGuardResult> CheckAsync(
        NpgsqlConnectionStringBuilder connectionStringBuilder,
        DateTime collectionTo,
        CancellationToken ct,
        Func<TimeSpan, CancellationToken, Task>? waitAsync = null,
        TextWriter? output = null)
    {
        var useFunction = await CountFunctionAvailableAsync(connectionStringBuilder, ct).ConfigureAwait(false);
        if (!useFunction)
        {
            output?.WriteLine(FallbackLine);
        }

        return await CheckAsync(
            innerCt => CountStragglersAsync(connectionStringBuilder, collectionTo, useFunction, innerCt), ct, waitAsync).ConfigureAwait(false);
    }

    /// <summary>
    /// Runs <see cref="ProbeSql"/>. Any failure other than cancellation reads as "not available", so the probe can never
    /// fail a run: the guard then counts the way it did before the function existed.
    /// </summary>
    internal static async Task<bool> CountFunctionAvailableAsync(NpgsqlConnectionStringBuilder connectionStringBuilder, CancellationToken ct)
    {
        try
        {
            await using var connection = await StoreConnectionFactory.OpenAsync(connectionStringBuilder, ct).ConfigureAwait(false);
            await using var command = new NpgsqlCommand(ProbeSql, connection);
            return await command.ExecuteScalarAsync(ct).ConfigureAwait(false) is true;
        }
        catch (Exception) when (!ct.IsCancellationRequested)
        {
            return false;
        }
    }

    /// <summary>
    /// Same retry/wait logic as the connection-string overload, but with the count itself
    /// injected, so unit tests can exercise the up-to-5-tries loop without a database.
    /// </summary>
    public static async Task<StragglerGuardResult> CheckAsync(
        Func<CancellationToken, Task<long>> countAsync,
        CancellationToken ct,
        Func<TimeSpan, CancellationToken, Task>? waitAsync = null)
    {
        waitAsync ??= (delay, token) => Task.Delay(delay, token);

        long lastCount = 0;
        var totalWait = TimeSpan.Zero;

        for (var attempt = 0; attempt <= MaxRetries; attempt++)
        {
            lastCount = await countAsync(ct).ConfigureAwait(false);

            if (lastCount == 0)
            {
                break;
            }

            var isLastAttempt = attempt == MaxRetries;
            if (isLastAttempt)
            {
                break;
            }

            await waitAsync(RetryDelay, ct).ConfigureAwait(false);
            totalWait += RetryDelay;
        }

        return new StragglerGuardResult(lastCount, totalWait.TotalSeconds);
    }

    /// <summary>
    /// One count, through the function or from `pg_stat_activity`. Both statements bind the same two parameters.
    /// `@collection_to` is a timestamptz holding the UTC instant, so its comparison with `xact_start` does not depend on
    /// the session's TimeZone (a zone-less value is read in that zone).
    /// </summary>
    internal static async Task<long> CountStragglersAsync(
        NpgsqlConnectionStringBuilder connectionStringBuilder, DateTime collectionTo, bool useFunction, CancellationToken ct)
    {
        await using var connection = await StoreConnectionFactory.OpenAsync(connectionStringBuilder, ct).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(useFunction ? FunctionSql : Sql, connection);
        command.Parameters.Add(new NpgsqlParameter("application_name", NpgsqlDbType.Text)
        {
            Value = connectionStringBuilder.ApplicationName ?? "",
        });
        command.Parameters.Add(new NpgsqlParameter("collection_to", NpgsqlDbType.TimestampTz)
        {
            Value = DateTime.SpecifyKind(collectionTo, DateTimeKind.Utc),
        });
        var result = await command.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return result is null or DBNull ? 0 : Convert.ToInt64(result);
    }
}
