/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #9529: query_snapshots renders at most <see cref="QuerySnapshotsCollector.MaxPlansPerRun"/> estimated and live plans
/// a run and renders one estimated plan for all the requests that share a plan key. These run the collector's real batch
/// and its own <c>ReadAsync</c> against a SQL Server whose requests are blocked behind one held row lock, so each
/// statement stays running, with its scan open, while the batch reads it, and they assert what each row comes back with.
///
/// <para><b>What the live plan needs a server for.</b> Inside an APPLY, <c>sys.dm_exec_query_statistics_xml</c> given a
/// NULL session id answers with the plan of the last session it was asked for, so the batch keeps a NULL out of the
/// function with a WHERE as well as with the argument. Only the server can say that a row past the cap, or a request with
/// no plan handle, comes back with no live plan and never with another session's.</para>
///
/// <para><b>Quiet server.</b> The cap and the sharing count every request on the target, so each test skips itself when
/// the batch returns a request that is not one of its own sessions. Run it against a lab or dev server.</para>
///
/// <para>Gated on <c>DARLING_TEST_SQL</c> (the SQL Server host; optional <c>DARLING_TEST_SQL_USER</c> and
/// <c>DARLING_TEST_SQL_PASSWORD</c> for SQL auth), so it skips where the runner has no SQL Server. Each test creates one
/// scratch table in tempdb, drops it, and holds its connections unpooled. <c>DARLING_TEST_SQL_READONLY=1</c> skips the
/// class: it creates a table, and a server that holds real monitoring data must not get one.</para>
/// </summary>
[Trait("LiveSql", "leg")]
public sealed class QuerySnapshotsLiveSqlTests
{
    private const string SkipMessage =
        "Set DARLING_TEST_SQL (and, for SQL auth, DARLING_TEST_SQL_USER / DARLING_TEST_SQL_PASSWORD) to run the live query_snapshots plan tests; DARLING_TEST_SQL_READONLY=1 skips them.";

    private const string NotQuietMessage =
        "The server has running requests besides this test's sessions, so the plan cap and the plan sharing counts are not this test's to assert. Run it against a lab or dev server.";

    /* The collector under test reads the main pair, which the leg sets to the monitoring login. The pileup (its scratch tables, the row lock
       holder and the blocked sessions) is scaffolding and takes the admin pair when it is set, and the main pair when it is not. */
    private static string? ConnectionString(string applicationName, bool admin = false)
    {
        var host = Environment.GetEnvironmentVariable("DARLING_TEST_SQL");
        if (string.IsNullOrEmpty(host) || Environment.GetEnvironmentVariable("DARLING_TEST_SQL_READONLY") == "1")
        {
            return null;
        }

        var user = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_USER");
        var password = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_PASSWORD");
        if (admin && !string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_TEST_SQL_ADMIN_USER")))
        {
            user = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_ADMIN_USER");
            password = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_ADMIN_PASSWORD");
        }

        var builder = new SqlConnectionStringBuilder
        {
            DataSource = host,
            InitialCatalog = "master",
            TrustServerCertificate = true,
            Encrypt = SqlConnectionEncryptOption.Optional,
            ApplicationName = applicationName,
            Pooling = false,
            IntegratedSecurity = string.IsNullOrEmpty(user),
        };

        if (!string.IsNullOrEmpty(user))
        {
            builder.UserID = user;
            builder.Password = password ?? string.Empty;
        }

        return builder.ConnectionString;
    }

    private static async Task ExecuteAsync(string connectionString, string sql, CancellationToken ct)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new SqlCommand(sql, connection) { CommandTimeout = 60 };
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// Sessions that each run one statement and stay running, blocked behind a row lock this object holds, with the
    /// statement's scan open. Each distinct statement reads its own scratch table, so the table name in a plan says which
    /// statement the plan is of, and sessions given the same statement number run the same text, so they share a plan key.
    /// </summary>
    private sealed class Pileup : IAsyncDisposable
    {
        private readonly string _adminConnectionString;
        private readonly string _suffix;
        private readonly IReadOnlyList<int> _tables;
        private readonly SqlConnection _holder;
        private readonly List<SqlConnection> _sessions = new();
        private readonly List<Task> _running = new();

        private Pileup(string adminConnectionString, string suffix, IReadOnlyList<int> tables, SqlConnection holder, string programName)
        {
            _adminConnectionString = adminConnectionString;
            _suffix = suffix;
            _tables = tables;
            _holder = holder;
            ProgramName = programName;
        }

        /// <summary>The program name every session of this pileup connects with, which is how its rows are told apart.</summary>
        public string ProgramName { get; }

        /// <summary>What a statement's text and its plans name: the end of its table's name.</summary>
        public static string MarkerFor(int statement) => "_s" + statement.ToString("D2", CultureInfo.InvariantCulture) + "]";

        private string Table(int statement) => "tempdb.dbo.[pm9529_" + _suffix + MarkerFor(statement);

        /// <summary>The batch a session of <paramref name="statement"/> runs, which is also the batch that statement's plan is warmed with.</summary>
        private string StatementText(int statement) => "SELECT COUNT(*) FROM " + Table(statement) + ";";

        /// <summary>
        /// One session per entry of <paramref name="statements"/>, each running the statement of that number. Each distinct statement has run to
        /// completion once, on a session of the same connection settings, before any session starts, so the plan of every statement is in the plan
        /// cache and the sessions given one statement number all run that one cached plan and share one plan key. Sessions that start a batch whose
        /// plan is not cached yet each compile it, and the plan handles they end up with can differ, which gives one statement more than one plan key.
        /// </summary>
        public static async Task<Pileup> StartAsync(string baseConnectionString, IReadOnlyList<int> statements, CancellationToken ct)
        {
            var suffix = Guid.NewGuid().ToString("N")[..8];
            var programName = "pm-9529-live-" + suffix;
            var admin = new SqlConnectionStringBuilder(baseConnectionString) { ApplicationName = "pm-9529-live-admin-" + suffix }.ConnectionString;
            var sessionString = new SqlConnectionStringBuilder(baseConnectionString) { ApplicationName = programName }.ConnectionString;
            var tables = statements.Distinct().ToArray();

            var holder = new SqlConnection(admin);
            var pileup = new Pileup(admin, suffix, tables, holder, programName);
            try
            {
                await ExecuteAsync(
                    admin,
                    string.Concat(tables.Select(t => "CREATE TABLE " + pileup.Table(t) + " (c int NOT NULL); INSERT " + pileup.Table(t) + " (c) VALUES (1);")),
                    ct);

                /* Before the holder takes its row locks: a statement run now finishes. */
                await using (var warm = new SqlConnection(sessionString))
                {
                    await warm.OpenAsync(ct);
                    foreach (var table in tables)
                    {
                        await using var warming = new SqlCommand(pileup.StatementText(table), warm) { CommandTimeout = 60 };
                        await warming.ExecuteScalarAsync(ct);
                    }
                }

                /* The update changes each row, so the holder's transaction has logged a change on every page it holds a row lock on and a reader has to
                   take that lock. An update that sets a column to its own value changes nothing, and a read-committed scan can pass such a page without waiting. */
                await holder.OpenAsync(ct);
                await using (var hold = new SqlCommand(
                    "BEGIN TRANSACTION; " + string.Concat(tables.Select(t => "UPDATE " + pileup.Table(t) + " SET c = c + 1 WHERE c = 1;")), holder))
                {
                    await hold.ExecuteNonQueryAsync(ct);
                }

                foreach (var statement in statements)
                {
                    var connection = new SqlConnection(sessionString);
                    pileup._sessions.Add(connection);
                    await connection.OpenAsync(ct);

                    var command = new SqlCommand(pileup.StatementText(statement), connection) { CommandTimeout = 300 };
                    pileup._running.Add(Task.Run(async () =>
                    {
                        await using (command)
                        {
                            await command.ExecuteScalarAsync(CancellationToken.None);
                        }
                    }, CancellationToken.None));
                }

                await pileup.WaitUntilBlockedAsync(statements.Count, ct);
                return pileup;
            }
            catch
            {
                await pileup.DisposeAsync();
                throw;
            }
        }

        /* Waiting on the held row lock with a plan handle, which is the state the batch reads. A later session waits behind
           the first waiter, not behind the holder, so the wait type is what says it is blocked. */
        private async Task WaitUntilBlockedAsync(int expected, CancellationToken ct)
        {
            var deadline = DateTime.UtcNow.AddSeconds(90);
            while (true)
            {
                long blocked;
                await using (var command = new SqlCommand(
                    "SELECT COUNT_BIG(*) FROM sys.dm_exec_requests AS r JOIN sys.dm_exec_sessions AS s ON s.session_id = r.session_id "
                    + "WHERE s.program_name = @program AND r.wait_type LIKE N'LCK[_]M[_]%' AND r.plan_handle IS NOT NULL;",
                    _holder))
                {
                    command.Parameters.AddWithValue("@program", ProgramName);
                    blocked = (long)(await command.ExecuteScalarAsync(ct))!;
                }

                if (blocked == expected)
                {
                    return;
                }

                /* The holder keeps its row lock until the pileup is disposed, so a statement that has already ended never gets blocked
                   and waiting for the rest cannot succeed: stop now and say what the server shows for these sessions. */
                var ended = _running.Where(task => task.IsCompleted).ToList();
                if (ended.Count > 0 || DateTime.UtcNow > deadline)
                {
                    throw new TimeoutException(
                        $"{blocked} of {expected} sessions reached a blocked state with a plan; {ended.Count} statements had ended"
                        + (ended.Any(task => task.IsFaulted) ? $" (first error: {ended.First(task => task.IsFaulted).Exception!.GetBaseException().Message})" : string.Empty)
                        + $". The pileup's sessions on the server: {await DescribeSessionsAsync(ct)}. {await DescribeHolderAsync(ct)}");
                }

                await Task.Delay(200, ct);
            }
        }

        /* Whether the holder still has its transaction and its row locks, which says whether a statement that ended was ever blocked or was
           let go when the holder's transaction ended. */
        private async Task<string> DescribeHolderAsync(CancellationToken ct)
        {
            try
            {
                await using var command = new SqlCommand(
                    "SELECT @@SPID, @@TRANCOUNT, (SELECT COUNT_BIG(*) FROM sys.dm_tran_locks AS l WHERE l.request_session_id = @@SPID "
                    + "AND l.request_mode = N'X' AND l.request_status = N'GRANT' AND l.resource_type IN (N'RID', N'KEY'));",
                    _holder);
                await using var reader = await command.ExecuteReaderAsync(ct);
                await reader.ReadAsync(ct);
                return $"The holder is session {reader.GetInt16(0)} with {reader.GetInt32(1)} open transactions and {reader.GetInt64(2)} exclusive row locks.";
            }
            catch (Exception ex) when (ex is SqlException or InvalidOperationException)
            {
                return "The holder's connection failed: " + ex.Message;
            }
        }

        /* What the server shows for this pileup's sessions: id, request status, wait type, and whether the request has a plan handle. */
        private async Task<string> DescribeSessionsAsync(CancellationToken ct)
        {
            await using var command = new SqlCommand(
                "SELECT s.session_id, ISNULL(r.status, N'no request'), ISNULL(r.wait_type, N'no wait'), CASE WHEN r.plan_handle IS NULL THEN N'no plan handle' ELSE N'plan handle' END "
                + "FROM sys.dm_exec_sessions AS s LEFT JOIN sys.dm_exec_requests AS r ON r.session_id = s.session_id WHERE s.program_name = @program ORDER BY s.session_id;",
                _holder);
            command.Parameters.AddWithValue("@program", ProgramName);
            var parts = new List<string>();
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                parts.Add($"{reader.GetInt16(0)}: {reader.GetString(1)}, {reader.GetString(2)}, {reader.GetString(3)}");
            }

            return parts.Count == 0 ? "none" : string.Join("; ", parts);
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                if (_holder.State == System.Data.ConnectionState.Open)
                {
                    await using var release = new SqlCommand("IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;", _holder);
                    await release.ExecuteNonQueryAsync(CancellationToken.None);
                }
            }
            finally
            {
                foreach (var task in _running)
                {
                    try
                    {
                        await task;
                    }
                    catch (SqlException)
                    {
                    }
                }

                foreach (var session in _sessions)
                {
                    await session.DisposeAsync();
                }

                await _holder.DisposeAsync();
                await ExecuteAsync(
                    _adminConnectionString,
                    string.Concat(_tables.Select(t => "DROP TABLE IF EXISTS " + Table(t) + ";")),
                    CancellationToken.None);
            }
        }
    }

    /// <summary>
    /// Reads until every row is a pileup session's. The server's own telemetry session is a user session whose requests the collector reads like any
    /// other, so one read can land on a request of it for a moment. The read is repeated up to ten times, half a second apart, and the last read is returned.
    /// </summary>
    private static async Task<T> ReadUntilQuietAsync<T>(Func<Task<T>> read, Func<T, IEnumerable<string?>> programs, string pileupProgram, CancellationToken ct)
    {
        var result = await read();
        for (var attempt = 0; attempt < 10 && programs(result).Any(program => program != pileupProgram); attempt++)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            result = await read();
        }

        return result;
    }

    /// <summary>The skip message of a server that is still not quiet after the repeated reads, naming the programs whose requests the last read held.</summary>
    private static string NotQuiet(IEnumerable<string?> programs, string pileupProgram)
        => NotQuietMessage + " Programs seen besides the pileup: "
           + string.Join(
               ", ",
               programs.Where(program => program != pileupProgram).Select(program => program ?? "(no program name)").Distinct(StringComparer.Ordinal).OrderBy(program => program, StringComparer.Ordinal))
           + ".";

    /// <summary>Each plan key the rows carry, with the statement marker of its requests and how many requests have it.</summary>
    private static string PlanKeys(IEnumerable<RawRow> rows)
        => string.Join(
            "; ",
            rows.GroupBy(row => (MarkerIn(row.QueryText) ?? "(no marker)") + " " + (row.PlanKey ?? "(no plan key)"), StringComparer.Ordinal)
                .OrderBy(group => group.Key, StringComparer.Ordinal)
                .Select(group => group.Count() + " x " + group.Key));

    private static CollectorContext MakeContext(QuerySnapshotPlanCache? cache = null, IReadOnlyList<string>? excludedDatabases = null) => new()
    {
        ServerId = 1,
        ServerName = "live-sql",
        CollectionTime = DateTime.UtcNow,
        Deltas = null!,
        SnapshotPlanCache = cache,
        ExcludedDatabases = excludedDatabases ?? Array.Empty<string>(),
    };

    /// <summary>One row of the collector's own query, read by <c>ReadAsync</c>, with the run's measurements.</summary>
    private static async Task<(List<QuerySnapshotsCollector.Row> Rows, CollectorContext Context)> RunCollectorAsync(
        string connectionString, QuerySnapshotPlanCache? cache, CancellationToken ct, IReadOnlyList<string>? excludedDatabases = null)
    {
        var context = MakeContext(cache, excludedDatabases);
        var query = QuerySnapshotsCollector.Instance.BuildQuery(context);

        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = SqlServerTargetProvider.Instance.CreateCommand(query, connection, 60);
        await using DbDataReader reader = await command.ExecuteReaderAsync(ct);
        var rows = await QuerySnapshotsCollector.Instance.ReadAsync(reader, context, ct);
        return (rows, context);
    }

    /// <summary>
    /// What the target returned for one request, before <c>ReadAsync</c> gave any row a shared or held plan. <c>PlanKey</c> is the
    /// column the batch ranks the requests by: the plan handle, the statement's two offsets and the plan hash, which the requests that share
    /// one cached plan have in common.
    /// </summary>
    private sealed record RawRow(int SessionId, string? ProgramName, string? QueryText, string? QueryPlan, string? LiveQueryPlan, int? PlanState, string? PlanKey);

    /// <summary>The collector's own query read column by column, the way the live snapshot button reads its query.</summary>
    private static Task<List<RawRow>> RunRawAsync(string connectionString, string sql, CancellationToken ct)
        => ReadRawAsync(connectionString, new CollectorQuery(sql), ct);

    private static async Task<List<RawRow>> ReadRawAsync(string connectionString, CollectorQuery query, CancellationToken ct)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = SqlServerTargetProvider.Instance.CreateCommand(query, connection, 60);
        await using DbDataReader reader = await command.ExecuteReaderAsync(ct);

        var rows = new List<RawRow>();
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new RawRow(
                Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture),
                reader.IsDBNull(22) ? null : reader.GetString(22),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.IsDBNull(5) ? null : reader.GetValue(5).ToString(),
                reader.FieldCount > 35 && !reader.IsDBNull(35) ? Convert.ToInt32(reader.GetValue(35), CultureInfo.InvariantCulture) : null,
                reader.FieldCount > 37 && !reader.IsDBNull(37) ? reader.GetString(37) : null));
        }

        return rows;
    }

    private static long? Measured(CollectorContext context, string label)
    {
        foreach (var measurement in context.Measurements)
        {
            if (string.Equals(measurement.Label, label, StringComparison.Ordinal))
            {
                return measurement.Value;
            }
        }

        return null;
    }

    /// <summary>The marker a plan names, or null when it names none. A plan carries the markers of its own statement only.</summary>
    private static string? MarkerIn(string? plan)
        => plan is null ? null : Enumerable.Range(0, 100).Select(Pileup.MarkerFor).FirstOrDefault(m => plan.Contains(m, StringComparison.Ordinal));

    /// <summary>The marker the statement a session runs carries, from the statement text the row itself came back with.</summary>
    private static string OwnMarker(QuerySnapshotsCollector.Row row)
        => MarkerIn(row.QueryText) ?? throw new InvalidOperationException("The row's statement text names no marker.");

    [Fact]
    public async Task TwoSessionsOnTwoStatements_EachRowCarriesTheLivePlanAndTheEstimatedPlanOfItsOwnStatement()
    {
        var connectionString = ConnectionString("pm-9529-live-test");
        Assert.SkipWhen(connectionString is null, SkipMessage);
        var ct = TestContext.Current.CancellationToken;

        await using var pileup = await Pileup.StartAsync(ConnectionString("pm-9529-live-test", admin: true)!, new[] { 1, 2 }, ct);
        var (rows, context) = await ReadUntilQuietAsync(
            () => RunCollectorAsync(connectionString!, new QuerySnapshotPlanCache(), ct), read => read.Rows.Select(r => r.ProgramName), pileup.ProgramName, ct);
        Assert.SkipWhen(rows.Any(r => r.ProgramName != pileup.ProgramName), NotQuiet(rows.Select(r => r.ProgramName), pileup.ProgramName));

        Assert.Equal(2, rows.Count);
        foreach (var row in rows)
        {
            var own = OwnMarker(row);
            Assert.Equal(own, MarkerIn(row.LiveQueryPlan));
            Assert.Equal(own, MarkerIn(row.QueryPlan));

            /* The plan carries the query hash of the request it was read for, which is the row's own. */
            Assert.NotNull(row.QueryHash);
            Assert.Contains("QueryHash=\"" + row.QueryHash + "\"", row.LiveQueryPlan, StringComparison.Ordinal);
        }
        Assert.Equal(2, rows.Select(r => r.QueryHash).Distinct().Count());

        Assert.Equal(new[] { Pileup.MarkerFor(1), Pileup.MarkerFor(2) }, rows.Select(OwnMarker).OrderBy(m => m, StringComparer.Ordinal));
        Assert.Null(Measured(context, QuerySnapshotsCollector.PlansOverCapMeasurement));
        Assert.Null(Measured(context, QuerySnapshotsCollector.LivePlansOverCapMeasurement));
    }

    [Fact]
    public async Task SessionsPastTheCap_CarryNoPlanOfEitherKind_AndNeverAnotherSessionsPlan_AndTheRunCountsThem()
    {
        var connectionString = ConnectionString("pm-9529-live-test");
        Assert.SkipWhen(connectionString is null, SkipMessage);
        var ct = TestContext.Current.CancellationToken;

        var cap = QuerySnapshotsCollector.MaxPlansPerRun;
        var statements = Enumerable.Range(0, cap + 2).ToArray();
        await using var pileup = await Pileup.StartAsync(ConnectionString("pm-9529-live-test", admin: true)!, statements, ct);
        var (rows, context) = await ReadUntilQuietAsync(
            () => RunCollectorAsync(connectionString!, new QuerySnapshotPlanCache(), ct), read => read.Rows.Select(r => r.ProgramName), pileup.ProgramName, ct);
        Assert.SkipWhen(rows.Any(r => r.ProgramName != pileup.ProgramName), NotQuiet(rows.Select(r => r.ProgramName), pileup.ProgramName));

        Assert.Equal(cap + 2, rows.Count);

        /* Twenty rows have each plan, and a row that has one has the plan of its own statement. */
        Assert.Equal(cap, rows.Count(r => r.QueryPlan is not null));
        Assert.Equal(cap, rows.Count(r => r.LiveQueryPlan is not null));
        foreach (var row in rows)
        {
            var own = OwnMarker(row);
            Assert.True(row.QueryPlan is null || MarkerIn(row.QueryPlan) == own, "an estimated plan is its own statement's");
            Assert.True(row.LiveQueryPlan is null || MarkerIn(row.LiveQueryPlan) == own, "a live plan is its own statement's");
        }

        Assert.Equal(2, Measured(context, QuerySnapshotsCollector.PlansOverCapMeasurement));
        Assert.Equal(2, Measured(context, QuerySnapshotsCollector.LivePlansOverCapMeasurement));
        Assert.Null(Measured(context, QuerySnapshotsCollector.PlansSharedMeasurement));
    }

    [Fact]
    public async Task SessionsOnOneStatement_HaveOnePlanRendered_AndEveryRowCarriesIt()
    {
        var connectionString = ConnectionString("pm-9529-live-test");
        Assert.SkipWhen(connectionString is null, SkipMessage);
        var ct = TestContext.Current.CancellationToken;

        /* Five sessions run statement 1, one runs statement 2: two plan keys. */
        await using var pileup = await Pileup.StartAsync(ConnectionString("pm-9529-live-test", admin: true)!, new[] { 1, 1, 1, 1, 1, 2 }, ct);

        var raw = await ReadUntilQuietAsync(() => RunRawCollectorAsync(connectionString!, ct), read => read.Select(r => r.ProgramName), pileup.ProgramName, ct);
        Assert.SkipWhen(raw.Any(r => r.ProgramName != pileup.ProgramName), NotQuiet(raw.Select(r => r.ProgramName), pileup.ProgramName));
        Assert.Equal(6, raw.Count);

        /* The premise, asserted before any plan is counted: the five requests of statement 1 run one cached plan, so they share one plan key, and
           the request of statement 2 has its own. Requests left on more than one plan handle make more than two keys, and the counts below are
           then counts of those keys, which say nothing about the sharing. */
        var statementOne = raw.Where(r => MarkerIn(r.QueryText) == Pileup.MarkerFor(1)).ToList();
        Assert.True(
            statementOne.Count == 5
            && statementOne.Select(r => r.PlanKey ?? string.Empty).Distinct(StringComparer.Ordinal).Count() == 1
            && raw.Select(r => r.PlanKey ?? string.Empty).Distinct(StringComparer.Ordinal).Count() == 2,
            "The premise of this test is not met: the five requests of statement 1 share one plan key and the request of statement 2 has another. Plan keys read: "
            + PlanKeys(raw) + ".");

        Assert.Equal(2, raw.Count(r => r.QueryPlan is not null));
        Assert.Equal(2, raw.Count(r => r.PlanState == 0));
        Assert.Equal(4, raw.Count(r => r.PlanState == 4));
        Assert.All(raw.Where(r => r.PlanState == 4), r => Assert.Null(r.QueryPlan));

        var (rows, context) = await RunCollectorAsync(connectionString!, new QuerySnapshotPlanCache(), ct);
        Assert.Equal(6, rows.Count);
        Assert.All(rows, row => Assert.Equal(OwnMarker(row), MarkerIn(row.QueryPlan)));

        /* The live plan is a reading of one request and is not shared: every row has its own. */
        Assert.All(rows, row => Assert.Equal(OwnMarker(row), MarkerIn(row.LiveQueryPlan)));
        Assert.Equal(4, Measured(context, QuerySnapshotsCollector.PlansSharedMeasurement));
        Assert.Null(Measured(context, QuerySnapshotsCollector.PlansOverCapMeasurement));
    }

    [Fact]
    public async Task ADatabaseInTheExclusionList_LeavesItsRequestsOutOfTheResult()
    {
        var connectionString = ConnectionString("pm-9529-live-test");
        Assert.SkipWhen(connectionString is null, SkipMessage);
        var ct = TestContext.Current.CancellationToken;

        /* The sessions run in master. The exclusion sits inside the ranked request set, so the batch has to run with it. */
        await using var pileup = await Pileup.StartAsync(ConnectionString("pm-9529-live-test", admin: true)!, new[] { 1, 2 }, ct);

        var (excluded, _) = await RunCollectorAsync(connectionString!, new QuerySnapshotPlanCache(), ct, new[] { "master" });
        Assert.DoesNotContain(excluded, r => r.ProgramName == pileup.ProgramName);

        var (kept, _) = await ReadUntilQuietAsync(
            () => RunCollectorAsync(connectionString!, new QuerySnapshotPlanCache(), ct, new[] { "msdb" }), read => read.Rows.Select(r => r.ProgramName), pileup.ProgramName, ct);
        Assert.SkipWhen(kept.Any(r => r.ProgramName != pileup.ProgramName), NotQuiet(kept.Select(r => r.ProgramName), pileup.ProgramName));
        Assert.Equal(2, kept.Count);
        Assert.All(kept, row => Assert.Equal(OwnMarker(row), MarkerIn(row.QueryPlan)));
        Assert.All(kept, row => Assert.Equal(OwnMarker(row), MarkerIn(row.LiveQueryPlan)));
    }

    [Fact]
    public async Task TheDefaultBuilder_GivesEveryRowItsOwnEstimatedAndLivePlan_WithNoCapAndNoSharing()
    {
        var connectionString = ConnectionString("pm-9529-live-test");
        Assert.SkipWhen(connectionString is null, SkipMessage);
        var ct = TestContext.Current.CancellationToken;

        /* More statements than the cap, and three sessions on the first of them. */
        var statements = Enumerable.Range(0, QuerySnapshotsCollector.MaxPlansPerRun + 2).Concat(new[] { 0, 0 }).ToArray();
        await using var pileup = await Pileup.StartAsync(ConnectionString("pm-9529-live-test", admin: true)!, statements, ct);

        var raw = await ReadUntilQuietAsync(
            () => RunRawAsync(connectionString!, QuerySnapshotsCollector.BuildSnapshotQuery(supportsLiveQueryPlan: true, isAzureSqlDatabase: false), ct),
            read => read.Select(r => r.ProgramName), pileup.ProgramName, ct);
        Assert.SkipWhen(raw.Any(r => r.ProgramName != pileup.ProgramName), NotQuiet(raw.Select(r => r.ProgramName), pileup.ProgramName));

        Assert.Equal(statements.Length, raw.Count);
        Assert.All(raw, r => Assert.NotNull(r.QueryPlan));
        Assert.All(raw, r => Assert.NotNull(r.LiveQueryPlan));
        Assert.All(raw, r => Assert.Equal(MarkerIn(r.QueryText), MarkerIn(r.QueryPlan)));
        Assert.All(raw, r => Assert.Equal(MarkerIn(r.QueryText), MarkerIn(r.LiveQueryPlan)));
    }

    /// <summary>The collector's own query as the scheduled path builds it, with a host cache that holds nothing yet, read column by column.</summary>
    private static Task<List<RawRow>> RunRawCollectorAsync(string connectionString, CancellationToken ct)
        => ReadRawAsync(connectionString, QuerySnapshotsCollector.Instance.BuildQuery(MakeContext(new QuerySnapshotPlanCache())), ct);
}
