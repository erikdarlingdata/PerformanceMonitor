/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace Darling.Tests;

/// <summary>
/// Which SQL statements took the time of one cold first call (#11777, for the budget harness of #11715). It reads
/// <c>pg_stat_statements</c> of the store's own database after the call has ended.
/// <para>
/// THE CAPTURE DOES NOT WARM WHAT IT MEASURES. The harness restarts the store and drops the operating system's file cache
/// before each call, and then times the call. Any statement run on the store in between, even a reset on a fresh
/// connection, loads catalog pages the call would otherwise read cold, and the figure the call reports shrinks. So the
/// counters are emptied by the restart itself: <see cref="PrepareAsync"/> sets <c>pg_stat_statements.save</c> to off, which
/// makes the shutdown skip writing the counters out and the next start skip reading them in. Between the cold step and the
/// timed call this class runs nothing. <see cref="ReadAsync"/> runs after the timed span has ended.
/// <see cref="ResetAsync"/> is for a warm run, where there is no restart, and runs before the call.
/// </para>
/// <para>
/// It never fails a run. A store without the extension, without the preload or without a login that may read it answers a
/// <see cref="Capture"/> with <see cref="Capture.Captured"/> false and the reason.
/// </para>
/// <para>
/// Its own statements end with <see cref="Tag"/> as a comment and are left out of every figure. Its connections keep
/// Npgsql's type loading off (<c>Server Compatibility Mode=NoTypeLoading</c>), because that read of <c>pg_type</c> on each
/// open would otherwise show up as a statement of the call.
/// </para>
/// </summary>
internal static class DarlingFirstCallStatementCapture
{
    /// <summary>A comment in the text of every statement this class runs, so the read can leave them out.</summary>
    internal const string Tag = "pm-first-call-statement-capture";

    /// <summary>
    /// The tag goes at the END of the statement: pg_stat_statements keeps the text from the first token to the end of the statement,
    /// so a leading comment is dropped from the text and would not be found.
    /// </summary>
    private static string Tagged(string sql) => sql + " /* " + Tag + " */";

    internal const int DefaultTop = 15;
    internal const int QueryTextMax = 300;

    /// <summary>One statement (one <c>queryid</c>, summed over users and nesting levels). The JSON names are the ones a report row carries.</summary>
    internal sealed record StatementRow(
        [property: JsonPropertyName("queryid")] long QueryId,
        [property: JsonPropertyName("calls")] long Calls,
        [property: JsonPropertyName("total_plan_ms")] double PlanMs,
        [property: JsonPropertyName("total_exec_ms")] double ExecMs,
        [property: JsonPropertyName("rows")] long Rows,
        [property: JsonPropertyName("shared_blks_read")] long SharedBlksRead,
        [property: JsonPropertyName("shared_blks_hit")] long SharedBlksHit,
        [property: JsonPropertyName("query")] string Query);

    /// <summary>The sums over every statement of the database, not only the top ones.</summary>
    internal sealed record Totals(
        [property: JsonPropertyName("statements")] long Statements,
        [property: JsonPropertyName("calls")] long Calls,
        [property: JsonPropertyName("plan_ms")] double PlanMs,
        [property: JsonPropertyName("exec_ms")] double ExecMs,
        [property: JsonPropertyName("shared_blks_read")] long SharedBlksRead,
        [property: JsonPropertyName("shared_blks_hit")] long SharedBlksHit);

    /// <summary>
    /// What one tool's JSON row carries under <c>statements</c>: <c>captured</c>, <c>reason</c> (null when captured), <c>totals</c>
    /// and <c>top</c>. The record serializes to exactly that shape with <c>System.Text.Json</c> and no options.
    /// </summary>
    internal sealed record Capture(
        [property: JsonPropertyName("captured")] bool Captured,
        [property: JsonPropertyName("reason")] string? Reason,
        [property: JsonPropertyName("totals")] Totals? Totals,
        [property: JsonPropertyName("top")] IReadOnlyList<StatementRow> Top)
    {
        internal static Capture NotCaptured(string reason) => new(false, reason, null, []);
    }

    /// <summary>The answer of <see cref="PrepareAsync"/> and <see cref="ResetAsync"/>: <see cref="Reason"/> says why <see cref="Ready"/> is false.</summary>
    internal sealed record Readiness(bool Ready, string? Reason);

    /// <summary>
    /// Makes the store ready to be read: creates the extension when it is missing, turns on <c>pg_stat_statements.track_planning</c>
    /// and turns off <c>pg_stat_statements.save</c>, with <c>ALTER SYSTEM</c> so that the settings are in <c>postgresql.auto.conf</c>
    /// and survive the restart, then reloads the configuration and waits until a new session sees both. Both settings need only a
    /// reload: <c>save</c> is read at each shutdown (context <c>sighup</c>) and <c>track_planning</c> is a superuser setting
    /// (context <c>superuser</c>). Only the preload of the library, <c>shared_preload_libraries</c>, needs a restart, and a store
    /// without it answers not ready. Needs a superuser login. Call it once, after the seed and before the first cold step.
    /// </summary>
    internal static async Task<Readiness> PrepareAsync(string connectionString, CancellationToken ct)
    {
        try
        {
            await using var connection = await OpenAsync(connectionString, ct);
            await ExecAsync(connection, Tagged("CREATE EXTENSION IF NOT EXISTS pg_stat_statements"), ct);
            if (await ProbeAsync(connection, ct) is { } probeReason)
                return new Readiness(false, probeReason);
            await ExecAsync(connection, Tagged("ALTER SYSTEM SET pg_stat_statements.track_planning = on"), ct);
            await ExecAsync(connection, Tagged("ALTER SYSTEM SET pg_stat_statements.save = off"), ct);
            await ExecAsync(connection, Tagged("SELECT pg_reload_conf()"), ct);

            /* The reload reaches a new session a moment after pg_reload_conf returns. */
            var deadline = DateTime.UtcNow.AddSeconds(15);
            while (true)
            {
                await using var check = await OpenAsync(connectionString, ct);
                await using var command = new NpgsqlCommand(
                    Tagged("SELECT current_setting('pg_stat_statements.track_planning') = 'on' AND current_setting('pg_stat_statements.save') = 'off'"), check);
                if ((bool)(await command.ExecuteScalarAsync(ct))!) return new Readiness(true, null);
                if (DateTime.UtcNow > deadline) return new Readiness(false, "the reload did not reach a new session within 15 s");
                await Task.Delay(100, ct);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return new Readiness(false, Why(ex));
        }
    }

    /// <summary>
    /// Empties the counters of the store's database. For a warm run, where nothing restarts the store. Run it before the call, never
    /// between a cold step and the call.
    /// </summary>
    internal static async Task<Readiness> ResetAsync(string connectionString, CancellationToken ct)
    {
        try
        {
            await using var connection = await OpenAsync(connectionString, ct);
            await ExecAsync(connection,
                Tagged("SELECT pg_stat_statements_reset(0, (SELECT oid FROM pg_database WHERE datname = current_database()), 0)"), ct);
            return new Readiness(true, null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return new Readiness(false, Why(ex));
        }
    }

    /// <summary>
    /// The statements of the store's database since the last restart (or <see cref="ResetAsync"/>), the top <paramref name="top"/> by
    /// total plan time plus total execution time, and the totals over all of them. Call it after the timed span has ended.
    /// </summary>
    internal static async Task<Capture> ReadAsync(string connectionString, int top, CancellationToken ct)
    {
        try
        {
            await using var connection = await OpenAsync(connectionString, ct);
            const string Scope = @"
FROM pg_stat_statements
WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
AND   query NOT LIKE '%" + Tag + "%'";

            Totals totals;
            await using (var command = new NpgsqlCommand($@"
SELECT count(DISTINCT queryid)::bigint, COALESCE(sum(calls), 0)::bigint, COALESCE(sum(total_plan_time), 0)::float8, COALESCE(sum(total_exec_time), 0)::float8,
       COALESCE(sum(shared_blks_read), 0)::bigint, COALESCE(sum(shared_blks_hit), 0)::bigint{Scope} /* {Tag} */", connection))
            await using (var reader = await command.ExecuteReaderAsync(ct))
            {
                await reader.ReadAsync(ct);
                totals = new Totals(reader.GetInt64(0), reader.GetInt64(1), reader.GetDouble(2), reader.GetDouble(3), reader.GetInt64(4), reader.GetInt64(5));
            }

            var rows = new List<StatementRow>();
            await using (var command = new NpgsqlCommand($@"
SELECT COALESCE(queryid, 0)::bigint, sum(calls)::bigint, sum(total_plan_time)::float8, sum(total_exec_time)::float8, sum(rows)::bigint,
       sum(shared_blks_read)::bigint, sum(shared_blks_hit)::bigint, left(regexp_replace(max(query), '\s+', ' ', 'g'), {QueryTextMax}){Scope}
GROUP BY COALESCE(queryid, 0)
ORDER BY sum(total_plan_time + total_exec_time) DESC, 1
LIMIT @top /* {Tag} */", connection))
            {
                command.Parameters.AddWithValue("top", Math.Max(1, top));
                await using var reader = await command.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                    rows.Add(new StatementRow(reader.GetInt64(0), reader.GetInt64(1), reader.GetDouble(2), reader.GetDouble(3), reader.GetInt64(4),
                        reader.GetInt64(5), reader.GetInt64(6), reader.GetString(7)));
            }

            return new Capture(true, null, totals, rows);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return Capture.NotCaptured(Why(ex));
        }
    }

    /// <summary>The top statements of one tool's call as a short Markdown block for the report, or one line saying why there are none.</summary>
    internal static string RenderMarkdown(string label, Capture capture)
    {
        var text = new StringBuilder();
        text.AppendLine(CultureInfo.InvariantCulture, $"**{label}: statements of the call**");
        text.AppendLine();
        if (!capture.Captured || capture.Totals is null)
        {
            text.AppendLine("Not captured: " + (capture.Reason ?? "no reason given") + ".");
            return text.ToString();
        }

        var t = capture.Totals;
        text.AppendLine(CultureInfo.InvariantCulture,
            $"{t.Statements} statements, {t.Calls} calls, plan {t.PlanMs:0.0} ms, exec {t.ExecMs:0.0} ms, shared blocks read {t.SharedBlksRead}, hit {t.SharedBlksHit}.");
        if (capture.Top.Count == 0) return text.ToString();
        text.AppendLine();
        text.AppendLine("| calls | plan ms | exec ms | rows | read | hit | statement |");
        text.AppendLine("|---:|---:|---:|---:|---:|---:|---|");
        foreach (var s in capture.Top)
            text.AppendLine(CultureInfo.InvariantCulture,
                $"| {s.Calls} | {s.PlanMs:0.0} | {s.ExecMs:0.0} | {s.Rows} | {s.SharedBlksRead} | {s.SharedBlksHit} | `{s.Query.Replace('`', '\'').Replace("|", "/", StringComparison.Ordinal)}` |");
        return text.ToString();
    }

    /// <summary>Null when the view can be read, else why it cannot.</summary>
    private static async Task<string?> ProbeAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        try
        {
            await ExecAsync(connection, Tagged("SELECT 1 FROM pg_stat_statements LIMIT 1"), ct);
            return null;
        }
        catch (PostgresException ex)
        {
            return Why(ex);
        }
    }

    private static string Why(Exception ex) => ex switch
    {
        PostgresException { SqlState: PostgresErrorCodes.ObjectNotInPrerequisiteState } =>
            "pg_stat_statements is not in shared_preload_libraries, and loading it takes a restart of the store",
        PostgresException { SqlState: PostgresErrorCodes.UndefinedTable } =>
            "the pg_stat_statements extension is not created in the store's database (PrepareAsync creates it)",
        PostgresException { SqlState: PostgresErrorCodes.InsufficientPrivilege } e =>
            "the login may not do this (" + e.MessageText + ")",
        PostgresException e => e.SqlState + " " + e.MessageText,
        _ => ex.GetType().Name + ": " + ex.Message,
    };

    private static async Task<NpgsqlConnection> OpenAsync(string connectionString, CancellationToken ct)
    {
        var builder = new NpgsqlConnectionStringBuilder(connectionString)
        {
            Pooling = false,
            Timeout = 15,
            CommandTimeout = 30,
        };
        builder["Server Compatibility Mode"] = "NoTypeLoading";   /* the keyword, not the obsolete property (CS0618) */
        var connection = new NpgsqlConnection(builder.ConnectionString);
        try
        {
            await connection.OpenAsync(ct);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
