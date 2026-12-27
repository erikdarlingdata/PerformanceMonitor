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
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #6072: <c>get_cpu_by_database</c>, <c>get_load_by_caller</c> and <c>get_query_pileups</c> over seeded rows, each class method on a scratch database of
/// its own. Seed and read share one data source. Every time is an offset from <see cref="LiveClock.AnchoredEnd"/>, so no wall clock decides what the
/// window holds.
/// </summary>
[Collection("live-postgres")]
public sealed class WhoDroveItLiveTests
{
    private const string ServerName = "darling-who-drove-it-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string DbA = "SalesDb";
    private const string DbB = "ReportDb";
    private const string DbC = "ProcOnlyDb";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>The end of every tool window, and the point each seed is placed before. The tools read the real clock and refuse an <c>as_of</c> after it, so the anchor is one both clocks have passed.</summary>
    private static DateTime End => LiveClock.AnchoredEndNotAfterNow();

    private static string AsOf => End.ToString("o", CultureInfo.InvariantCulture);

    private static async Task RunAsync(Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live who-drove-it tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
        }

        await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var seed = await postgres.OpenConnectionAsync(ct))
        {
            await DarlingMcpTestData.ExecAsync(seed, ct,
                "INSERT INTO servers (server_id, server_name, display_name, is_enabled, created_date, modified_date) VALUES ($1, $2, $2, TRUE, $3, $3)",
                ServerId, ServerName, DarlingMcpTestData.Naive(DateTime.UtcNow));
        }

        await body(postgres, ct);
    }

    private static async Task StatementAsync(
        NpgsqlDataSource postgres, CancellationToken ct, string database, string hash, string planHash, DateTime at, long cpuUs, long executions, string text)
    {
        await using var seed = await postgres.OpenConnectionAsync(ct);
        await DarlingMcpTestData.ExecAsync(seed, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, sql_handle, plan_handle,
                                               query_text, delta_execution_count, delta_worker_time, delta_elapsed_time, sample_interval_seconds)
              VALUES ($1,$2,$3,$4,$5,$6,$7,'0xH','0xP',$8,$9,$10,$11,300)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, database, hash, planHash, text, executions, cpuUs, cpuUs * 2);
    }

    private static async Task ProcedureAsync(NpgsqlDataSource postgres, CancellationToken ct, string database, string name, DateTime at, long cpuUs, long executions)
    {
        await using var seed = await postgres.OpenConnectionAsync(ct);
        await DarlingMcpTestData.ExecAsync(seed, ct,
            @"INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle,
                                                   delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
              VALUES ($1,$2,$3,$4,$5,'dbo',$6,'0xS',$7,$7,$8,300)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, database, name, cpuUs, executions);
    }

    private static async Task SnapshotAsync(
        NpgsqlDataSource postgres, CancellationToken ct, DateTime at, int session, string hash, string login, string host, string program,
        long cpuMs, long elapsedMs, string? waitType = null, int blockedBy = 0, long waitMs = 0, string text = "SELECT 1", string database = DbA)
    {
        await using var seed = await postgres.OpenConnectionAsync(ct);
        await DarlingMcpTestData.ExecAsync(seed, ct,
            @"INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, database_name, elapsed_time_formatted, query_text, status,
                                           blocking_session_id, wait_type, wait_time_ms, cpu_time_ms, total_elapsed_time_ms, login_name, host_name, program_name, query_hash, request_id)
              VALUES ($1,$2,$3,$4,$5,$6,'00 00:00:05.000',$7,'running',$8,$9,$10,$11,$12,$13,$14,$15,$16,0)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, session, database, text, blockedBy, waitType, waitMs, cpuMs, elapsedMs, login, host, program, hash);
    }

    /// <summary>
    /// #10204: one logged run of the query_snapshots collector at <paramref name="at"/>. A collector that wrote the snapshots above logged its run, and a read
    /// that finds nothing from a collector with no logged run answers unavailable, so a test whose empty window stands for a collector that ran seeds it.
    /// </summary>
    private static async Task LogSnapshotRunAsync(NpgsqlDataSource postgres, CancellationToken ct, DateTime at)
    {
        await using var seed = await postgres.OpenConnectionAsync(ct);
        await DarlingMcpTestData.ExecAsync(seed, ct,
            @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
              VALUES ($1,$2,$3,'query_snapshots',$4,12,'SUCCESS',1)",
            CollectionIdGenerator.Next(), ServerId, ServerName, at);
    }

    private static async Task BlockingAsync(NpgsqlDataSource postgres, CancellationToken ct, DateTime at, int blocked, int blocking, long waitMs, string blockerLogin, string database = DbA)
    {
        await using var seed = await postgres.OpenConnectionAsync(ct);
        await DarlingMcpTestData.ExecAsync(seed, ct,
            @"INSERT INTO dmv_blocking_snapshots (collection_id, collection_time, server_id, server_name, monitor_loop, event_time, database_name, blocked_spid, blocked_ecid,
                                                  blocked_last_tran_started, blocking_spid, blocking_ecid, blocking_last_tran_started, wait_time_ms, lock_mode, blocking_status,
                                                  contentious_object, blocked_sql_text, blocking_sql_text, blocked_login_name, blocked_host_name, blocked_client_app,
                                                  blocking_login_name, blocking_host_name, blocking_client_app)
              VALUES ($1,$2,$3,$4,1,$2,$5,$6,0,$2,$7,0,$2,$8,'KEY','sleeping','dbo.Orders','SELECT blocked','UPDATE dbo.Orders SET x = 1',
                      'victim','victimhost','victimapp',$9,'blockerhost','blockerapp')",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, database, blocked, blocking, waitMs, blockerLogin);
    }

    /* ───────────────────────── get_cpu_by_database ───────────────────────── */

    /// <summary>
    /// SalesDb: hash H1 runs under two plans (300 ms + 300 ms), H2 100 ms, so 700 ms. ReportDb: H3, 300 ms. Server total 1,000 ms. The procedure stats hold a
    /// procedure in SalesDb at 650 ms (its statements are already inside the 700), and a procedure-only database ProcOnlyDb.
    /// </summary>
    private static async Task SeedCpuAsync(NpgsqlDataSource postgres, CancellationToken ct)
    {
        var t = End.AddHours(-2);
        await StatementAsync(postgres, ct, DbA, "0xH1", "0xPA", t, 300_000, 3, "SELECT * FROM dbo.Orders WHERE Id = 1");
        await StatementAsync(postgres, ct, DbA, "0xH1", "0xPB", t.AddMinutes(5), 300_000, 2, "SELECT * FROM dbo.Orders WHERE Id = 2");
        await StatementAsync(postgres, ct, DbA, "0xH2", "0xPC", t, 100_000, 1, "SELECT 2");
        await StatementAsync(postgres, ct, DbB, "0xH3", "0xPD", t, 300_000, 4, "SELECT 3");
        await ProcedureAsync(postgres, ct, DbA, "usp_Heavy", t, 650_000, 5);
        await ProcedureAsync(postgres, ct, DbC, "usp_Lonely", t, 900_000, 1);
    }

    [Fact]
    public Task CpuByDatabase_RanksByCpu_WithTheShareOfTheServerTotal_AndTheTopStatementOfEach() => RunAsync(async (postgres, ct) =>
    {
        await SeedCpuAsync(postgres, ct);
        using var doc = JsonDocument.Parse(await DarlingMcpWhoDroveItTools.GetCpuByDatabaseCore(postgres, ServerName, 4, 20, AsOf, ct));
        var root = doc.RootElement;
        var dbs = root.GetProperty("databases").EnumerateArray().ToArray();
        Assert.Equal(new[] { DbA, DbB }, dbs.Select(d => d.GetProperty("database_name").GetString()));
        Assert.Equal(1000.0, root.GetProperty("server_cpu_ms").GetDouble(), 3);
        Assert.Equal(700.0, dbs[0].GetProperty("cpu_ms").GetDouble(), 3);
        Assert.Equal(0.7, dbs[0].GetProperty("share").GetDouble(), 4);
        Assert.Equal(0.3, dbs[1].GetProperty("share").GetDouble(), 4);
        /* The statement that ran under two plans is ONE statement: 600 ms, 6 of the database's 700 ms in share. */
        var top = dbs[0].GetProperty("top_statement");
        Assert.Equal("0xH1", top.GetProperty("query_hash").GetString());
        Assert.Equal(600.0, top.GetProperty("cpu_ms").GetDouble(), 3);
        Assert.Equal(Math.Round(600.0 / 700.0, 4), top.GetProperty("share_of_database").GetDouble(), 4);
        Assert.Equal(5, top.GetProperty("executions").GetInt64());
        Assert.Equal(2, dbs[0].GetProperty("statements").GetInt64());
        Assert.StartsWith("SELECT * FROM dbo.Orders", top.GetProperty("query_text").GetString(), StringComparison.Ordinal);
        Assert.False(root.GetProperty("truncated").GetBoolean());
    });

    /// <summary>#13660: the procedures, the texts and the server's CPU only explain the rows, so their failure leaves the rows.</summary>
    [Fact]
    public Task AFailedSideRead_KeepsTheDatabases_AndSaysWhatIsNotKnown() => RunAsync(async (postgres, ct) =>
    {
        await SeedCpuAsync(postgres, ct);
        await using (var c = await postgres.OpenConnectionAsync(ct))
        {
            await DarlingMcpTestData.ExecAsync(c, ct, "ALTER TABLE collect.procedure_stats RENAME COLUMN object_name TO object_name_gone");
        }

        using (var doc = JsonDocument.Parse(await DarlingMcpWhoDroveItTools.GetCpuByDatabaseCore(postgres, ServerName, 4, 20, AsOf, ct)))
        {
            var first = doc.RootElement.GetProperty("databases")[0];
            Assert.True(doc.RootElement.GetProperty("procedures_read_failed").GetBoolean());
            Assert.False(doc.RootElement.GetProperty("query_text_read_failed").GetBoolean());
            Assert.Equal(700.0, first.GetProperty("cpu_ms").GetDouble(), 3);
            Assert.Equal(JsonValueKind.Null, first.GetProperty("procedure_cpu_ms").ValueKind);
            Assert.NotEqual(JsonValueKind.Null, first.GetProperty("top_statement").GetProperty("query_text").ValueKind);
        }

        await using (var c = await postgres.OpenConnectionAsync(ct))
        {
            await DarlingMcpTestData.ExecAsync(c, ct, "ALTER TABLE collect.query_stats RENAME COLUMN query_text TO query_text_gone");
        }

        using (var doc = JsonDocument.Parse(await DarlingMcpWhoDroveItTools.GetCpuByDatabaseCore(postgres, ServerName, 4, 20, AsOf, ct)))
        {
            var top = doc.RootElement.GetProperty("databases")[0].GetProperty("top_statement");
            Assert.True(doc.RootElement.GetProperty("query_text_read_failed").GetBoolean());
            Assert.Equal(600.0, top.GetProperty("cpu_ms").GetDouble(), 3);
            Assert.Equal(JsonValueKind.Null, top.GetProperty("query_text_truncated").ValueKind);
        }
    });

    [Fact]
    public Task TopQueriesAndProcedures_KeepTheirRows_WhenTheServerCpuCannotBeRead() => RunAsync(async (postgres, ct) =>
    {
        await SeedCpuAsync(postgres, ct);
        await using (var c = await postgres.OpenConnectionAsync(ct))
        {
            await DarlingMcpTestData.ExecAsync(c, ct, "ALTER TABLE cpu_utilization_stats RENAME COLUMN sqlserver_cpu_utilization TO cpu_gone");
        }

        using var queries = JsonDocument.Parse(await DarlingMcpDataTools.GetTopQueriesByCpu(postgres, ServerName, hours_back: 4, as_of: AsOf, cancellationToken: ct));
        using var procedures = JsonDocument.Parse(await DarlingMcpDataTools.GetTopProceduresByCpu(postgres, ServerName, hours_back: 4, as_of: AsOf, cancellationToken: ct));
        Assert.NotEqual(0, queries.RootElement.GetProperty("queries").GetArrayLength());
        Assert.NotEqual(0, procedures.RootElement.GetProperty("procedures").GetArrayLength());
        foreach (var (answer, ranked) in new[] { (queries, 1.0), (procedures, 1.6) })
        {
            var share = answer.RootElement.GetProperty("cpu_attribution");
            Assert.Equal(ranked, share.GetProperty("ranked_cpu_seconds").GetDouble(), 1);
            Assert.Equal(JsonValueKind.Null, share.GetProperty("sql_cpu_seconds_in_window").ValueKind);
            Assert.Equal(JsonValueKind.Null, share.GetProperty("attributed_cpu_ratio").ValueKind);
            Assert.StartsWith(CpuAttribution.NotReadNote, share.GetProperty("note").GetString());
        }
    });

    [Fact]
    public Task CpuByDatabase_DoesNotCountAProcedureStatementTwice_AndRanksByStatementCpuOnly() => RunAsync(async (postgres, ct) =>
    {
        await SeedCpuAsync(postgres, ct);
        using var doc = JsonDocument.Parse(await DarlingMcpWhoDroveItTools.GetCpuByDatabaseCore(postgres, ServerName, 4, 20, AsOf, ct));
        var root = doc.RootElement;
        var dbs = root.GetProperty("databases").EnumerateArray().ToArray();
        /* The server total is the statement CPU alone: adding the procedures' 650 ms (and the other database's 900 ms) would say 2,550. */
        Assert.Equal(1000.0, root.GetProperty("server_cpu_ms").GetDouble(), 3);
        Assert.Equal(1000.0, dbs.Sum(d => d.GetProperty("cpu_ms").GetDouble()), 3);
        /* The procedure figure rides beside the statement figure, never added to it. */
        Assert.Equal(650.0, dbs[0].GetProperty("procedure_cpu_ms").GetDouble(), 3);
        Assert.Equal("dbo.usp_Heavy", dbs[0].GetProperty("top_procedure").GetProperty("name").GetString());
        Assert.Equal(700.0, dbs[0].GetProperty("cpu_ms").GetDouble(), 3);
        Assert.Equal(JsonValueKind.Null, dbs[1].GetProperty("procedure_cpu_ms").ValueKind);
        /* A database only the procedure stats know is not ranked: its work is not in the plan cache's statements. */
        Assert.DoesNotContain(dbs, d => d.GetProperty("database_name").GetString() == DbC);
        Assert.Contains("never added", root.GetProperty("overlap_note").GetString(), StringComparison.Ordinal);
        Assert.Equal("collect.query_stats", root.GetProperty("cpu_source").GetString());
    });

    [Fact]
    public Task CpuByDatabase_ShareIsOfTheServer_NotOfThePage_AndACutPageIsSaid() => RunAsync(async (postgres, ct) =>
    {
        await SeedCpuAsync(postgres, ct);
        using var doc = JsonDocument.Parse(await DarlingMcpWhoDroveItTools.GetCpuByDatabaseCore(postgres, ServerName, 4, 1, AsOf, ct));
        var root = doc.RootElement;
        Assert.True(root.GetProperty("truncated").GetBoolean());
        var only = Assert.Single(root.GetProperty("databases").EnumerateArray());
        Assert.Equal(0.7, only.GetProperty("share").GetDouble(), 4);
        Assert.Equal(1000.0, root.GetProperty("server_cpu_ms").GetDouble(), 3);
    });

    [Fact]
    public Task CpuByDatabase_AnEmptyWindow_SaysWhy_AndABadTopIsRefused() => RunAsync(async (postgres, ct) =>
    {
        await SeedCpuAsync(postgres, ct);
        /* #12948: an empty window is a true zero only when the collector ran through it. */
        await using (var run = await postgres.OpenConnectionAsync(ct))
        {
            await WindowFloorLiveHarness.SeedWatchedAsync(run, ServerName, "query_stats", End.AddHours(-14), End.AddHours(-12), ct);
        }

        using var empty = JsonDocument.Parse(await DarlingMcpWhoDroveItTools.GetCpuByDatabaseCore(postgres, ServerName, 1, 20, End.AddHours(-12).ToString("o", CultureInfo.InvariantCulture), ct));
        Assert.Equal("empty", empty.RootElement.GetProperty("status").GetString());
        Assert.Contains("No statement CPU", empty.RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);
        using var refused = JsonDocument.Parse(await DarlingMcpWhoDroveItTools.GetCpuByDatabaseCore(postgres, ServerName, 4, DarlingMcpWhoDroveItTools.MaxTop + 1, AsOf, ct));
        Assert.Equal("invalid", refused.RootElement.GetProperty("status").GetString());
    });

    /* ───────────────────────── get_load_by_caller ───────────────────────── */

    /// <summary>
    /// (APP01, SSMS, sa): one request (session 51) seen twice, a minute apart, at 3,000 ms CPU, with hash HA (twice), 4 s then 64 s elapsed.
    /// (WEB01, api, svc): session 60 seen twice (one request, 1,000 ms, HB twice) and session 61 once (a second request, 1,000 ms, HC).
    /// (WEB02, api, svc2): one request at 1,000 ms. Total 6,000 ms CPU, 4 requests, 6 samples. Elapsed grows with the capture time, as it does for a live request.
    /// </summary>
    private static async Task SeedCallersAsync(NpgsqlDataSource postgres, CancellationToken ct)
    {
        var t = End.AddMinutes(-30);
        await SnapshotAsync(postgres, ct, t, 51, "0xHA", "sa", "APP01", "SSMS", 3000, 4000, text: "SELECT secret FROM dbo.Payroll WHERE ssn = '123-45-6789'");
        await SnapshotAsync(postgres, ct, t.AddMinutes(1), 51, "0xHA", "sa", "APP01", "SSMS", 3000, 64000, text: "SELECT secret FROM dbo.Payroll WHERE ssn = '123-45-6789'");
        await SnapshotAsync(postgres, ct, t, 60, "0xHB", "svc", "WEB01", "api", 1000, 1500, text: "SELECT 1");
        await SnapshotAsync(postgres, ct, t.AddMinutes(1), 60, "0xHB", "svc", "WEB01", "api", 1000, 61500, text: "SELECT 1");
        await SnapshotAsync(postgres, ct, t.AddMinutes(2), 61, "0xHC", "svc", "WEB01", "api", 1000, 1500, text: "SELECT 3");
        await SnapshotAsync(postgres, ct, t, 70, "0xHD", "svc2", "WEB02", "api", 1000, 1500, text: "SELECT 4");
        /* A WAITFOR shell is not load. */
        await SnapshotAsync(postgres, ct, t, 99, "0xHW", "svc", "WEB01", "api", 5000, 5000, text: "WAITFOR DELAY '00:10:00'");
    }

    [Fact]
    public Task LoadByCaller_GroupsByHostProgramAndLogin_WithTheSharesAndTheTopStatements() => RunAsync(async (postgres, ct) =>
    {
        await SeedCallersAsync(postgres, ct);
        using var doc = JsonDocument.Parse(await DarlingMcpWhoDroveItTools.GetLoadByCallerCore(postgres, ServerName, 1, 20, 2, AsOf, ct));
        var root = doc.RootElement;
        var callers = root.GetProperty("callers").EnumerateArray().ToArray();
        Assert.Equal(new[] { "APP01", "WEB01", "WEB02" }, callers.Select(c => c.GetProperty("host_name").GetString()));
        Assert.Equal(6, root.GetProperty("total_samples").GetInt64());
        Assert.Equal(6000.0, root.GetProperty("total_cpu_ms").GetDouble(), 3);
        Assert.Equal(4, root.GetProperty("total_requests").GetInt64());

        var app = callers[0];
        Assert.Equal("SSMS", app.GetProperty("program_name").GetString());
        Assert.Equal("sa", app.GetProperty("login_name").GetString());
        Assert.Equal(2, app.GetProperty("samples").GetInt64());
        Assert.Equal(2, app.GetProperty("captures").GetInt64());
        Assert.Equal(1, app.GetProperty("requests").GetInt64());
        Assert.Equal(3000.0, app.GetProperty("cpu_ms").GetDouble(), 3);
        Assert.Equal(0.5, app.GetProperty("cpu_share").GetDouble(), 4);
        Assert.Equal(64000.0, app.GetProperty("elapsed_ms").GetDouble(), 3);
        Assert.Equal(Math.Round(2 / 6.0, 4), app.GetProperty("sample_share").GetDouble(), 4);
        Assert.Equal("0xHA", Assert.Single(app.GetProperty("top_statements").EnumerateArray()).GetProperty("query_hash").GetString());

        var web = callers[1];
        Assert.Equal(3, web.GetProperty("samples").GetInt64());
        Assert.Equal(2, web.GetProperty("requests").GetInt64());
        Assert.Equal(2000.0, web.GetProperty("cpu_ms").GetDouble(), 3);
        Assert.Equal(Math.Round(2000 / 6000.0, 4), web.GetProperty("cpu_share").GetDouble(), 4);
        /* Two statements asked, most CPU first: HB has two samples, HC one. The WAITFOR shell is in neither the samples nor the totals. */
        Assert.Equal(new[] { "0xHB", "0xHC" }, web.GetProperty("top_statements").EnumerateArray().Select(s => s.GetProperty("query_hash").GetString()));
        Assert.Equal(Math.Round(1000 / 6000.0, 4), callers[2].GetProperty("cpu_share").GetDouble(), 4);
    });

    /// <summary>#13797: a WAITFOR shell written in lower or mixed case is not load either.</summary>
    [Fact]
    public Task LoadByCaller_LeavesOutWaitforInAnyCase() => RunAsync(async (postgres, ct) =>
    {
        await SeedCallersAsync(postgres, ct);
        var t = End.AddMinutes(-30);
        await SnapshotAsync(postgres, ct, t, 100, "0xHX", "svc", "WEB01", "api", 5000, 5000, text: "waitfor delay '00:10:00'");
        await SnapshotAsync(postgres, ct, t, 101, "0xHY", "svc", "WEB01", "api", 5000, 5000, text: "WaitFor Delay '00:10:00'");

        using var doc = await LoadByCallerAsync(postgres, ct);

        Assert.Equal(6, doc.RootElement.GetProperty("total_samples").GetInt64());
        Assert.Equal(6000.0, doc.RootElement.GetProperty("total_cpu_ms").GetDouble(), 3);
    });

    [Fact]
    public Task LoadByCaller_MasksLoginsAndHostsUnderMetadataOnly_AndKeepsProgramsAndNumbers() => RunAsync(async (postgres, ct) =>
    {
        await SeedCallersAsync(postgres, ct);
        var full = await DarlingMcpWhoDroveItTools.GetLoadByCallerCore(postgres, ServerName, 1, 20, 2, AsOf, ct);
        Assert.Contains("APP01", full, StringComparison.Ordinal);
        Assert.Contains("\"sa\"", full, StringComparison.Ordinal);

        var masked = McpDataDetailMasker.MaskJson(full, McpDataDetail.MetadataOnly);
        Assert.DoesNotContain("APP01", masked, StringComparison.Ordinal);
        Assert.DoesNotContain("WEB01", masked, StringComparison.Ordinal);
        Assert.DoesNotContain("\"sa\"", masked, StringComparison.Ordinal);
        Assert.DoesNotContain("svc2", masked, StringComparison.Ordinal);
        Assert.DoesNotContain("123-45-6789", masked, StringComparison.Ordinal);
        using var doc = JsonDocument.Parse(masked);
        var callers = doc.RootElement.GetProperty("callers").EnumerateArray().ToArray();
        Assert.All(callers, c =>
        {
            Assert.StartsWith("host#", c.GetProperty("host_name").GetString(), StringComparison.Ordinal);
            Assert.StartsWith("login#", c.GetProperty("login_name").GetString(), StringComparison.Ordinal);
        });
        /* One login is one number everywhere; two logins never share one. */
        Assert.Equal(3, callers.Select(c => c.GetProperty("login_name").GetString()).Distinct().Count());
        Assert.Equal(new[] { "SSMS", "api", "api" }, callers.Select(c => c.GetProperty("program_name").GetString()));
        Assert.Equal(3000.0, callers[0].GetProperty("cpu_ms").GetDouble(), 3);
    });

    /// <summary>
    /// #8090 item 3: the sp_server_diagnostics session is not load, as a WAITFOR shell is not. It runs for the life of the instance,
    /// so its cumulative elapsed is days wide at every capture; left in, it takes the whole of <c>total_elapsed_ms</c> and every
    /// application caller's <c>elapsed_share</c> reads near zero.
    /// </summary>
    [Fact]
    public Task LoadByCaller_DropsTheServerDiagnosticsSession_SoApplicationSharesAreOfTheirOwnWork() => RunAsync(async (postgres, ct) =>
    {
        var t = End.AddMinutes(-50);
        foreach (var capture in new[] { t, t.AddMinutes(20), t.AddMinutes(40) })
            await SnapshotAsync(postgres, ct, capture, 999, "0xDIAG", "sa", "NODE1", "SQLAgent", 100, 300_000_000, text: "EXEC sp_server_diagnostics");
        for (var session = 1; session <= 10; session++)
            await SnapshotAsync(postgres, ct, t.AddMinutes(20), session, "0xHA", "svc", "APP01", "api", 100, 60_000, text: "SELECT 1");

        using var doc = JsonDocument.Parse(await DarlingMcpWhoDroveItTools.GetLoadByCallerCore(postgres, ServerName, 1, 20, 2, AsOf, ct));
        var root = doc.RootElement;
        var app = Assert.Single(root.GetProperty("callers").EnumerateArray());
        Assert.Equal("APP01", app.GetProperty("host_name").GetString());
        Assert.Equal(10, root.GetProperty("total_requests").GetInt64());
        Assert.Equal(600_000.0, root.GetProperty("total_elapsed_ms").GetDouble(), 1);
        Assert.Equal(1.0, app.GetProperty("elapsed_share").GetDouble(), 4);
    });

    /// <summary>
    /// #8090 item 3: a request that started before the window counts only the part of its elapsed that lies inside it, the capture
    /// time less the window start, as the sampling note says. Its cumulative figure at the capture is its whole lifetime.
    /// </summary>
    [Fact]
    public Task LoadByCaller_CountsOnlyTheWindowsPart_OfARequestThatStartedBeforeIt() => RunAsync(async (postgres, ct) =>
    {
        /* A one-hour window ending at End. The batch began two hours before its only capture, fifty minutes of which are inside the window. */
        await SnapshotAsync(postgres, ct, End.AddMinutes(-10), 50, "0xHB", "etl", "BATCH01", "etl", 500, 7_200_000, text: "SELECT 2");
        await SnapshotAsync(postgres, ct, End.AddMinutes(-10), 51, "0xHA", "svc", "APP01", "api", 100, 60_000, text: "SELECT 1");

        using var doc = JsonDocument.Parse(await DarlingMcpWhoDroveItTools.GetLoadByCallerCore(postgres, ServerName, 1, 20, 2, AsOf, ct));
        var root = doc.RootElement;
        var callers = root.GetProperty("callers").EnumerateArray().ToArray();
        var batch = Assert.Single(callers, c => c.GetProperty("host_name").GetString() == "BATCH01");
        Assert.Equal(1, batch.GetProperty("requests").GetInt64());
        Assert.Equal(3_000_000.0, batch.GetProperty("elapsed_ms").GetDouble(), 1);
        Assert.Equal(3_060_000.0, root.GetProperty("total_elapsed_ms").GetDouble(), 1);
        Assert.Equal(Math.Round(60_000 / 3_060_000.0, 4), Assert.Single(callers, c => c.GetProperty("host_name").GetString() == "APP01").GetProperty("elapsed_share").GetDouble(), 4);
    });

    [Fact]
    public Task LoadByCaller_AnEmptyWindow_SaysWhy_AndABadStatementCountIsRefused() => RunAsync(async (postgres, ct) =>
    {
        await SeedCallersAsync(postgres, ct);
        await using (var run = await postgres.OpenConnectionAsync(ct))
        {
            await WindowFloorLiveHarness.SeedWatchedAsync(run, ServerName, "query_snapshots", End.AddHours(-14), End.AddHours(-12), ct);
        }

        using var empty = JsonDocument.Parse(await DarlingMcpWhoDroveItTools.GetLoadByCallerCore(postgres, ServerName, 1, 20, 2, End.AddHours(-12).ToString("o", CultureInfo.InvariantCulture), ct));
        Assert.Equal("empty", empty.RootElement.GetProperty("status").GetString());
        Assert.Contains("No active-query snapshots", empty.RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);
        using var refused = JsonDocument.Parse(await DarlingMcpWhoDroveItTools.GetLoadByCallerCore(postgres, ServerName, 1, 20, DarlingMcpWhoDroveItTools.MaxStatements + 1, AsOf, ct));
        Assert.Equal("invalid", refused.RootElement.GetProperty("status").GetString());
    });

    /// <summary>Reads get_load_by_caller for the window and returns its parsed document.</summary>
    private static async Task<JsonDocument> LoadByCallerAsync(NpgsqlDataSource postgres, CancellationToken ct, int top = 20) =>
        JsonDocument.Parse(await DarlingMcpWhoDroveItTools.GetLoadByCallerCore(postgres, ServerName, 1, top, 2, AsOf, ct));

    /// <summary>
    /// Ten captures of one request on session 80: CPU 100, 200 ... 1000 ms, elapsed growing with the capture time. The request started 5.5 s before the
    /// first capture, so the few-millisecond jitter added to each elapsed figure stays inside one second of the start and keeps the captures together.
    /// </summary>
    private static async Task SeedOneRequestAsync(NpgsqlDataSource postgres, CancellationToken ct, DateTime t, int session, string host)
    {
        for (var i = 0; i < 10; i++)
        {
            await SnapshotAsync(postgres, ct, t.AddSeconds(10 * i), session, "0xHL", "svc", host, "api", 100 * (i + 1), 5500 + 10_000 * i + (i % 3));
        }
    }

    [Fact]
    public Task LoadByCaller_ARequestSeenInTenCaptures_CountsOnceAtItsLargestCpu() => RunAsync(async (postgres, ct) =>
    {
        await SeedOneRequestAsync(postgres, ct, End.AddMinutes(-30), 80, "LONG01");
        using var doc = await LoadByCallerAsync(postgres, ct);
        var caller = Assert.Single(doc.RootElement.GetProperty("callers").EnumerateArray());
        Assert.Equal(1, caller.GetProperty("requests").GetInt64());
        Assert.Equal(10, caller.GetProperty("samples").GetInt64());
        Assert.Equal(10, caller.GetProperty("captures").GetInt64());
        Assert.Equal(1000.0, caller.GetProperty("cpu_ms").GetDouble(), 3);
        Assert.Equal(95_500.0, caller.GetProperty("elapsed_ms").GetDouble(), 3);
        Assert.Equal(1000.0, doc.RootElement.GetProperty("total_cpu_ms").GetDouble(), 3);
        var statement = Assert.Single(caller.GetProperty("top_statements").EnumerateArray());
        Assert.Equal(1, statement.GetProperty("requests").GetInt64());
        Assert.Equal(1000.0, statement.GetProperty("cpu_ms").GetDouble(), 3);
    });

    [Fact]
    public Task LoadByCaller_OneLongRequest_RanksBelowFiveShortOnesThatUsedMoreCpu() => RunAsync(async (postgres, ct) =>
    {
        var t = End.AddMinutes(-30);
        await SeedOneRequestAsync(postgres, ct, t, 80, "LONG01");
        for (var i = 0; i < 5; i++)
        {
            await SnapshotAsync(postgres, ct, t.AddSeconds(20 * i), 90 + i, "0xHS", "svc2", "SHORT01", "api", 300, 2500);
        }

        using var doc = await LoadByCallerAsync(postgres, ct);
        var callers = doc.RootElement.GetProperty("callers").EnumerateArray().ToArray();
        Assert.Equal(new[] { "SHORT01", "LONG01" }, callers.Select(c => c.GetProperty("host_name").GetString()));
        Assert.Equal(5, callers[0].GetProperty("requests").GetInt64());
        Assert.Equal(1500.0, callers[0].GetProperty("cpu_ms").GetDouble(), 3);
        Assert.Equal(1, callers[1].GetProperty("requests").GetInt64());
        Assert.Equal(1000.0, callers[1].GetProperty("cpu_ms").GetDouble(), 3);
        Assert.Equal(Math.Round(1500 / 2500.0, 4), callers[0].GetProperty("cpu_share").GetDouble(), 4);
    });

    [Fact]
    public Task LoadByCaller_TwoRequestsOnOneSession_OneAfterTheOther_CountAsTwo() => RunAsync(async (postgres, ct) =>
    {
        var t = End.AddMinutes(-30);
        /* The first request is seen at t and finishes. A minute later the same session starts another: its elapsed time restarts, so its start differs. */
        await SnapshotAsync(postgres, ct, t, 70, "0xHA", "svc", "APP01", "api", 400, 5500);
        await SnapshotAsync(postgres, ct, t.AddMinutes(1), 70, "0xHB", "svc", "APP01", "api", 700, 5500);
        using var doc = await LoadByCallerAsync(postgres, ct);
        var caller = Assert.Single(doc.RootElement.GetProperty("callers").EnumerateArray());
        Assert.Equal(2, caller.GetProperty("requests").GetInt64());
        Assert.Equal(1100.0, caller.GetProperty("cpu_ms").GetDouble(), 3);
        Assert.Equal(11_000.0, caller.GetProperty("elapsed_ms").GetDouble(), 3);
        Assert.Equal(2, doc.RootElement.GetProperty("total_requests").GetInt64());
    });

    [Fact]
    public Task LoadByCaller_WithTopBelowTheCallerCount_EachShareIsOfTheWholeWindow() => RunAsync(async (postgres, ct) =>
    {
        var t = End.AddMinutes(-30);
        await SnapshotAsync(postgres, ct, t, 51, "0xHA", "sa", "APP01", "SSMS", 5000, 5500);
        await SnapshotAsync(postgres, ct, t, 60, "0xHB", "svc", "WEB01", "api", 3000, 5500);
        await SnapshotAsync(postgres, ct, t, 61, "0xHB", "svc", "WEB01", "api", 0, 5500);
        await SnapshotAsync(postgres, ct, t, 70, "0xHD", "svc2", "WEB02", "api", 1500, 5500);
        await SnapshotAsync(postgres, ct, t, 71, "0xHE", "svc3", "WEB03", "api", 500, 5500);
        /* top 2 on a window of four callers: the read fetches one extra group to learn whether it cut, so the page it holds is three callers, 9,500 ms. */
        using var doc = await LoadByCallerAsync(postgres, ct, top: 2);
        var root = doc.RootElement;
        Assert.True(root.GetProperty("truncated").GetBoolean());
        var callers = root.GetProperty("callers").EnumerateArray().ToArray();
        Assert.Equal(new[] { "APP01", "WEB01" }, callers.Select(c => c.GetProperty("host_name").GetString()));
        /* A share of the page would read 0.5263 and 0.3158, a share of the two listed callers 0.625 and 0.375. */
        Assert.Equal(10_000.0, root.GetProperty("total_cpu_ms").GetDouble(), 3);
        Assert.Equal(0.5, callers[0].GetProperty("cpu_share").GetDouble(), 4);
        Assert.Equal(0.3, callers[1].GetProperty("cpu_share").GetDouble(), 4);
        Assert.Equal(5, root.GetProperty("total_samples").GetInt64());
        Assert.Equal(0.2, callers[0].GetProperty("sample_share").GetDouble(), 4);
        Assert.Equal(0.4, callers[1].GetProperty("sample_share").GetDouble(), 4);
        Assert.Equal(0.2, callers[0].GetProperty("elapsed_share").GetDouble(), 4);
        Assert.Equal(0.4, callers[1].GetProperty("elapsed_share").GetDouble(), 4);
    });

    /* ───────────────────────── get_query_pileups ───────────────────────── */

    /// <summary>
    /// T1: five sessions on HP (one session twice, so six rows): three wait on LCK_M_S, two run. T2: four sessions on HP (one fewer than the default).
    /// T3: five sessions, three on HP and two on HQ. T4: six sessions on HR, with no blocking snapshot near it.
    /// Blocking: a snapshot 45 s BEFORE T1 whose head is spid 77, a snapshot 20 s AFTER T1 (the nearer) where 101 and 102 wait on 90 and 90 waits on 91 (head 91, three
    /// behind it), and a snapshot an hour from T1 whose head is spid 99.
    /// </summary>
    private static async Task SeedPileupsAsync(NpgsqlDataSource postgres, CancellationToken ct)
    {
        var t1 = End.AddMinutes(-90);
        var t2 = End.AddMinutes(-80);
        var t3 = End.AddMinutes(-70);
        var t4 = End.AddMinutes(-20);
        for (var s = 1; s <= 5; s++)
        {
            await SnapshotAsync(postgres, ct, t1, 100 + s, "0xHP", "app", "H" + s, "api", 10, 20, waitType: s <= 3 ? "LCK_M_S" : null, blockedBy: s <= 3 ? 90 : 0, waitMs: s <= 3 ? 500 : 0);
        }

        await SnapshotAsync(postgres, ct, t1, 101, "0xHP", "app", "H1", "api", 10, 20, waitType: "LCK_M_S", blockedBy: 90, waitMs: 400);
        for (var s = 1; s <= 4; s++)
        {
            await SnapshotAsync(postgres, ct, t2, 200 + s, "0xHP", "app", "H" + s, "api", 10, 20);
        }

        for (var s = 1; s <= 5; s++)
        {
            await SnapshotAsync(postgres, ct, t3, 300 + s, s <= 3 ? "0xHP" : "0xHQ", "app", "H" + s, "api", 10, 20);
        }

        for (var s = 1; s <= 6; s++)
        {
            await SnapshotAsync(postgres, ct, t4, 400 + s, "0xHR", "app", "H" + s, "api", 10, 20, waitType: "PAGEIOLATCH_SH");
        }

        await BlockingAsync(postgres, ct, t1.AddSeconds(-45), 55, 77, 100, "early-blocker");
        await BlockingAsync(postgres, ct, t1.AddSeconds(20), 101, 90, 900, "head-blocker");
        await BlockingAsync(postgres, ct, t1.AddSeconds(20), 102, 90, 700, "head-blocker");
        await BlockingAsync(postgres, ct, t1.AddSeconds(20), 90, 91, 100, "middle-blocker");
        await BlockingAsync(postgres, ct, t1.AddMinutes(60), 56, 99, 100, "late-blocker");
    }

    [Fact]
    public Task Pileups_ListATimeWithFiveSessionsOnOneHash_AndNotATimeWithFour() => RunAsync(async (postgres, ct) =>
    {
        await SeedPileupsAsync(postgres, ct);
        using var doc = JsonDocument.Parse(await DarlingMcpWhoDroveItTools.GetQueryPileupsCore(postgres, ServerName, 4, 5, 10, AsOf, ct));
        var piles = doc.RootElement.GetProperty("pileups").EnumerateArray().ToArray();
        /* T4 (six sessions) first, then T1 (five distinct sessions among six rows). T2 has four and T3 has three on one hash: not listed. */
        Assert.Equal(new[] { "0xHR", "0xHP" }, piles.Select(p => p.GetProperty("query_hash").GetString()));
        Assert.Equal(new long[] { 6, 5 }, piles.Select(p => p.GetProperty("sessions").GetInt64()));
        var t1 = piles[1];
        Assert.Equal(End.AddMinutes(-90).ToString("yyyy-MM-ddTHH:mm:ss", CultureInfo.InvariantCulture), t1.GetProperty("collection_time").GetString()![..19]);

        /* The waits add up to the sessions: three on LCK_M_S, two with none. */
        var waits = t1.GetProperty("waits").EnumerateArray().ToDictionary(w => w.GetProperty("wait_type").GetString()!, w => w.GetProperty("sessions").GetInt64());
        Assert.Equal(3, waits["LCK_M_S"]);
        Assert.Equal(2, waits["(none)"]);
        Assert.Equal(3, t1.GetProperty("blocked_sessions").GetInt64());

        /* One fewer is the line: a lower threshold lists the time with four sessions, and a higher one drops the five. */
        using var four = JsonDocument.Parse(await DarlingMcpWhoDroveItTools.GetQueryPileupsCore(postgres, ServerName, 4, 4, 10, AsOf, ct));
        Assert.Equal(3, four.RootElement.GetProperty("pileups").GetArrayLength());
        using var six = JsonDocument.Parse(await DarlingMcpWhoDroveItTools.GetQueryPileupsCore(postgres, ServerName, 4, 6, 10, AsOf, ct));
        Assert.Equal(new[] { "0xHR" }, six.RootElement.GetProperty("pileups").EnumerateArray().Select(p => p.GetProperty("query_hash").GetString()));
    });

    /// <summary>
    /// #13661: each database of an Azure SQL Database server numbers its own sessions. The same id in five databases is five sessions, and
    /// a victim's blocker is the session of its own database. On every other engine a blocker can be in another database.
    /// </summary>
    [Theory]
    [InlineData(5)]
    [InlineData(3)]
    public Task ASessionId_IsOneSessionPerDatabase_OnlyOnAzureSqlDatabase(int edition) => RunAsync(async (postgres, ct) =>
    {
        var azure = edition == 5;
        await using (var seed = await postgres.OpenConnectionAsync(ct))
        {
            await DarlingMcpTestData.ExecAsync(seed, ct, "UPDATE servers SET sql_engine_edition = $2 WHERE server_id = $1", ServerId, edition);
        }

        var at = End.AddMinutes(-10);
        foreach (var database in new[] { "d1", "d2", "d3", "d4", "d5" })
        {
            await SnapshotAsync(postgres, ct, at, 51, "0xAZ", "l", "h", "p", 10, 10, database: database);
        }

        /* Session 60 of d2 is the one session 61 of d2 waits for. Session 60 of d1 is an idle WAITFOR that only shares the number. */
        await SnapshotAsync(postgres, ct, at, 60, "0xW", "l", "h", "p", 10, 10, text: "WAITFOR DELAY '00:10:00'", database: "d1");
        await SnapshotAsync(postgres, ct, at, 60, "0xW", "l", "h", "p", 10, 10, text: "WAITFOR DELAY '00:10:00'", database: "d2");
        await SnapshotAsync(postgres, ct, at, 61, "0xV", "l", "h", "p", 10, 10, "LCK_M_X", blockedBy: 60, database: "d2");
        /* Its blocker is in no row of its own database. */
        await SnapshotAsync(postgres, ct, at, 62, "0xV", "l", "h", "p", 10, 10, "LCK_M_X", blockedBy: 60, database: "d3");

        using var piles = JsonDocument.Parse(await DarlingMcpWhoDroveItTools.GetQueryPileupsCore(postgres, ServerName, 4, 5, 10, AsOf, ct));
        var found = piles.RootElement.TryGetProperty("pileups", out var list) ? list.EnumerateArray().Select(p => p.GetProperty("sessions").GetInt64()).ToArray() : [];
        Assert.Equal(azure ? new long[] { 5 } : [], found);

        var heads = azure ? new[] { "d2|60" } : new[] { "d1|60", "d2|60" };
        var page = await DarlingSessionReader.GetActiveQueriesAsync(postgres, ServerId, End.AddHours(-1), End, 100, cancellationToken: ct);
        Assert.Equal(heads, page.Rows.Where(r => r.SessionId == 60).Select(r => r.DatabaseName + "|" + r.SessionId).Order(StringComparer.Ordinal));
        Assert.Equal(!azure, Assert.Single(page.Rows, r => r.SessionId == 62).BlockerInCapture);
        Assert.True(Assert.Single(page.Rows, r => r.SessionId == 61).BlockerInCapture);

        using var callers = JsonDocument.Parse(await DarlingMcpWhoDroveItTools.GetLoadByCallerCore(postgres, ServerName, 4, 10, 2, AsOf, ct));
        Assert.Equal(azure ? 7 : 3, Assert.Single(callers.RootElement.GetProperty("callers").EnumerateArray()).GetProperty("requests").GetInt64());

        using var locks = JsonDocument.Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, 4, wait_type: "LCK_M_X", related: true, as_of: AsOf, cancellationToken: ct));
        var blockers = locks.RootElement.GetProperty("queries").EnumerateArray()
            .Select(q => (q.GetProperty("session_id").GetInt32(), q.GetProperty("blocked_session_count").GetInt32(), q.GetProperty("status").GetString() == "no running request")).Order();
        Assert.Equal(azure ? new[] { (60, 1, false), (60, 1, true) } : new[] { (60, 2, false) }, blockers);

        await using var viewer = new PerformanceMonitor.Darling.Viewer.ViewerDataService(postgres.ConnectionString);
        var (_, grid) = await viewer.GetLatestQuerySnapshotsAsync(ServerId, End.AddHours(-1), End, cancellationToken: ct);
        Assert.Equal(heads, grid.Where(r => r.SessionId == 60).Select(r => r.DatabaseName + "|" + r.SessionId).Order(StringComparer.Ordinal));
    });

    /// <summary>#13667: session 60 waits for 50 in d1, session 50 waits for 70 in d2. On Azure SQL Database those are two chains, and the
    /// longest wait names the head. On every other engine they are one chain under 70.</summary>
    [Theory]
    [InlineData(5, 50, 1, "d1")]
    [InlineData(3, 70, 2, "d2")]
    public Task Pileups_TheHeadBlocker_IsOfItsOwnDatabase_OnlyOnAzureSqlDatabase(int edition, int spid, int behind, string database) => RunAsync(async (postgres, ct) =>
    {
        await using (var seed = await postgres.OpenConnectionAsync(ct))
        {
            await DarlingMcpTestData.ExecAsync(seed, ct, "UPDATE servers SET sql_engine_edition = $2 WHERE server_id = $1", ServerId, edition);
        }

        var at = End.AddMinutes(-10);
        for (var session = 101; session <= 105; session++)
        {
            await SnapshotAsync(postgres, ct, at, session, "0xAZ", "l", "h", "p", 10, 10, database: "d1");
        }

        await BlockingAsync(postgres, ct, at, 60, 50, 9_000, "l", "d1");
        await BlockingAsync(postgres, ct, at, 50, 70, 5_000, "l", "d2");

        using var doc = JsonDocument.Parse(await DarlingMcpWhoDroveItTools.GetQueryPileupsCore(postgres, ServerName, 4, 5, 10, AsOf, ct));
        var head = Assert.Single(doc.RootElement.GetProperty("pileups").EnumerateArray()).GetProperty("head_blocker");
        Assert.Equal((spid, behind, database),
            (head.GetProperty("spid").GetInt32(), head.GetProperty("blocked_sessions").GetInt32(), head.GetProperty("database_name").GetString()));
    });

    [Fact]
    public Task Pileups_TheHeadBlockerComesFromTheNearestBlockingSnapshot_AndSaysHowNear() => RunAsync(async (postgres, ct) =>
    {
        await SeedPileupsAsync(postgres, ct);
        using var doc = JsonDocument.Parse(await DarlingMcpWhoDroveItTools.GetQueryPileupsCore(postgres, ServerName, 4, 5, 10, AsOf, ct));
        var piles = doc.RootElement.GetProperty("pileups").EnumerateArray().ToArray();
        var t1 = piles.Single(p => p.GetProperty("query_hash").GetString() == "0xHP");
        /* The snapshot 20 s after is nearer than the one 45 s before, and the one an hour away is outside the tolerance. */
        Assert.Equal(20.0, t1.GetProperty("blocking_snapshot_offset_seconds").GetDouble(), 1);
        /* In that snapshot 101 and 102 wait on 90 and 90 waits on 91, so 91 is the head of the chain, with three sessions behind it. */
        var head = t1.GetProperty("head_blocker");
        Assert.Equal(91, head.GetProperty("spid").GetInt32());
        Assert.Equal("middle-blocker", head.GetProperty("login_name").GetString());
        Assert.Equal(3, head.GetProperty("blocked_sessions").GetInt32());
        Assert.Equal(End.AddMinutes(-90).AddSeconds(20).ToString("yyyy-MM-ddTHH:mm:ss", CultureInfo.InvariantCulture), t1.GetProperty("blocking_snapshot_time").GetString()![..19]);

        /* A pile-up with no blocking snapshot near it names none, and says so. */
        var t4 = piles.Single(p => p.GetProperty("query_hash").GetString() == "0xHR");
        Assert.Equal(JsonValueKind.Null, t4.GetProperty("head_blocker").ValueKind);
        Assert.Contains("No DMV blocking snapshot within", t4.GetProperty("head_blocker_note").GetString(), StringComparison.Ordinal);
        Assert.Equal(60, doc.RootElement.GetProperty("blocking_tolerance_seconds").GetInt32());
    });

    [Fact]
    public Task Pileups_AnEmptyWindow_SaysWhy_AndAThresholdBelowTwoIsRefused() => RunAsync(async (postgres, ct) =>
    {
        await SeedPileupsAsync(postgres, ct);
        await LogSnapshotRunAsync(postgres, ct, End.AddMinutes(-1));
        using var empty = JsonDocument.Parse(await DarlingMcpWhoDroveItTools.GetQueryPileupsCore(postgres, ServerName, 4, 50, 10, AsOf, ct));
        Assert.Equal("empty", empty.RootElement.GetProperty("status").GetString());
        Assert.Contains("50 or more sessions", empty.RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);
        using var refused = JsonDocument.Parse(await DarlingMcpWhoDroveItTools.GetQueryPileupsCore(postgres, ServerName, 4, 1, 10, AsOf, ct));
        Assert.Equal("invalid", refused.RootElement.GetProperty("status").GetString());
    });

    [Fact]
    public Task Pileups_MaskTheBlockersLoginAndHost_UnderMetadataOnly() => RunAsync(async (postgres, ct) =>
    {
        await SeedPileupsAsync(postgres, ct);
        var full = await DarlingMcpWhoDroveItTools.GetQueryPileupsCore(postgres, ServerName, 4, 5, 10, AsOf, ct);
        Assert.Contains("middle-blocker", full, StringComparison.Ordinal);
        Assert.Contains("blockerhost", full, StringComparison.Ordinal);
        var masked = McpDataDetailMasker.MaskJson(full, McpDataDetail.MetadataOnly);
        Assert.DoesNotContain("middle-blocker", masked, StringComparison.Ordinal);
        Assert.DoesNotContain("blockerhost", masked, StringComparison.Ordinal);
        Assert.DoesNotContain("dbo.Orders SET", masked, StringComparison.Ordinal);
        Assert.Contains("login#", masked, StringComparison.Ordinal);
    });

    /* ───────────────────────── statement text (#11470) ───────────────────────── */

    /// <summary>A straight <c>DISTINCT ON</c> over the joined rows, text columns included: the reference the shipped statement is compared with, row for row.</summary>
    private const string ReferenceStatementTextSql = """
        SELECT DISTINCT ON (q.database_name, q.query_hash)
               COALESCE(q.database_name, '') AS database_name,
               q.query_hash AS query_hash,
               COALESCE(q.query_text, d.query_text) AS query_text
        FROM collect.query_stats AS q
        LEFT JOIN query_text_dim AS d ON d.digest = q.query_text_digest
        WHERE q.server_id = $1
        AND   q.query_hash = ANY($4)
        AND   q.collection_time > $2
        AND   q.collection_time <= $3
        AND   (q.query_text IS NOT NULL OR d.query_text IS NOT NULL)
        ORDER BY q.database_name, q.query_hash, q.collection_time DESC, q.collection_id DESC
        """;

    private static byte[] TextDigest(string label) => SHA256.HashData(Encoding.UTF8.GetBytes(label));

    /// <summary>One raw statement row with the id, text and digest the test names; a null text or digest is a NULL column.</summary>
    private static async Task RawTextRowAsync(
        NpgsqlDataSource postgres, CancellationToken ct, long collectionId, string? database, string hash, DateTime at, string? text, string? digestLabel)
    {
        await using var seed = await postgres.OpenConnectionAsync(ct);
        await DarlingMcpTestData.ExecAsync(seed, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, sql_handle, plan_handle,
                                               query_text, query_text_digest, delta_execution_count, delta_worker_time, delta_elapsed_time, sample_interval_seconds)
              VALUES ($1,$2,$3,$4,$5,$6,'0xPT','0xH','0xP',$7,$8,1,1000,2000,300)",
            collectionId, DarlingMcpTestData.Naive(at), ServerId, ServerName, database, hash, text,
            digestLabel is null ? null : TextDigest(digestLabel));
    }

    private static async Task DimTextAsync(NpgsqlDataSource postgres, CancellationToken ct, string digestLabel, string text)
    {
        await using var seed = await postgres.OpenConnectionAsync(ct);
        await DarlingMcpTestData.ExecAsync(seed, ct,
            "INSERT INTO collect.query_text_dim (digest, query_text, last_seen) VALUES ($1, $2, $3)",
            TextDigest(digestLabel), text, DarlingMcpTestData.Naive(End));
    }

    /// <summary>The rows one statement returns for the window and hashes, as "database|hash|text" in the order the statement returns them.</summary>
    private static async Task<string[]> StatementTextRowsAsync(
        NpgsqlDataSource postgres, CancellationToken ct, string sql, DateTime start, DateTime end, string[] hashes)
    {
        await using var command = postgres.CreateCommand(sql);
        DarlingMcpReadParameters.AddWindow(command, ServerId, start, end);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = hashes });
        var rows = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(reader.GetString(0) + "|" + reader.GetString(1) + "|" + (reader.IsDBNull(2) ? "<null>" : reader.GetString(2)));
        }

        return rows.ToArray();
    }

    /// <summary>
    /// The shipped statement's rows, after checking the reference statement returns exactly the same rows in the same order. The shipped statement is asked
    /// for every (database, hash) pair the raw rows of the hashes hold in any window (the page asks for its own pairs), text-bearing or not.
    /// </summary>
    private static async Task<string[]> ShippedRowsMatchingTheReferenceAsync(
        NpgsqlDataSource postgres, CancellationToken ct, DateTime start, DateTime end, params string[] hashes)
    {
        var pairs = new List<(string Database, string Hash)>();
        await using (var command = postgres.CreateCommand(
            "SELECT DISTINCT COALESCE(database_name, ''), query_hash FROM collect.query_stats WHERE server_id = $1 AND query_hash = ANY($2)"))
        {
            command.Parameters.Add(new NpgsqlParameter { Value = ServerId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = hashes });
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                pairs.Add((reader.GetString(0), reader.GetString(1)));
            }
        }

        var reference = await StatementTextRowsAsync(postgres, ct, ReferenceStatementTextSql, start, end, hashes);
        var shipped = await ShippedRowsAsync(postgres, ct, start, end, pairs.ToArray());
        Assert.Equal(reference, shipped);
        return shipped;
    }

    /// <summary>The rows of the shipped statement for the pairs, as "database|hash|text" in the order it returns them.</summary>
    private static async Task<string[]> ShippedRowsAsync(
        NpgsqlDataSource postgres, CancellationToken ct, DateTime start, DateTime end, (string Database, string Hash)[] pairs)
    {
        await using var command = postgres.CreateCommand(DarlingWhoDroveItReader.StatementTextSql);
        DarlingMcpReadParameters.AddWindow(command, ServerId, start, end);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = pairs.Select(p => p.Hash).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = pairs.Select(p => p.Database).ToArray() });
        var rows = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(reader.GetString(0) + "|" + reader.GetString(1) + "|" + (reader.IsDBNull(2) ? "<null>" : reader.GetString(2)));
        }

        return rows.ToArray();
    }

    [Fact]
    public Task StatementText_TheNewestRawRowsTextWins() => RunAsync(async (postgres, ct) =>
    {
        var t = End.AddHours(-2);
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbA, "0xT1", t.AddMinutes(-20), "SELECT old", null);
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbA, "0xT1", t, "SELECT newest", null);
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbA, "0xT1", t.AddMinutes(-10), "SELECT middle", null);
        var rows = await ShippedRowsMatchingTheReferenceAsync(postgres, ct, End.AddHours(-6), End, "0xT1");
        Assert.Equal(new[] { "SalesDb|0xT1|SELECT newest" }, rows);
        var texts = await DarlingWhoDroveItReader.ReadStatementTextAsync(postgres, ServerId, End.AddHours(-6), End, new[] { (DbA, "0xT1") }, ct);
        Assert.Equal("SELECT newest", texts[(DbA, "0xT1")]);
    });

    [Fact]
    public Task StatementText_ANewestRowWithNoTextAnywhere_LeavesTheOlderRowsText() => RunAsync(async (postgres, ct) =>
    {
        var t = End.AddHours(-2);
        /* The newest row has no inline text and a digest the dimension does not hold: it fails the text test before the pick, so the older row answers. */
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbA, "0xT2", t.AddMinutes(-30), "SELECT older", null);
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbA, "0xT2", t, null, "digest-without-dim");
        /* The same with a NULL digest. */
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbA, "0xT2b", t.AddMinutes(-30), "SELECT older b", null);
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbA, "0xT2b", t, null, null);
        var rows = await ShippedRowsMatchingTheReferenceAsync(postgres, ct, End.AddHours(-6), End, "0xT2", "0xT2b");
        Assert.Equal(new[] { "SalesDb|0xT2|SELECT older", "SalesDb|0xT2b|SELECT older b" }, rows);
    });

    [Fact]
    public Task StatementText_InlineTextWinsOverTheDimensionText_AndTheDimensionAnswersWhenInlineIsAbsent() => RunAsync(async (postgres, ct) =>
    {
        var t = End.AddHours(-2);
        await DimTextAsync(postgres, ct, "dim-both", "SELECT from dim for both");
        await DimTextAsync(postgres, ct, "dim-only", "SELECT from dim only");
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbA, "0xT3", t, "SELECT inline for both", "dim-both");
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbA, "0xT4", t, null, "dim-only");
        var rows = await ShippedRowsMatchingTheReferenceAsync(postgres, ct, End.AddHours(-6), End, "0xT3", "0xT4");
        Assert.Equal(new[] { "SalesDb|0xT3|SELECT inline for both", "SalesDb|0xT4|SELECT from dim only" }, rows);
    });

    [Fact]
    public Task StatementText_OneRowPerDatabase_ForTheSameHash_EvenWhenTimeAndIdAreEqual() => RunAsync(async (postgres, ct) =>
    {
        var t = End.AddHours(-2);
        await RawTextRowAsync(postgres, ct, 5_000_000_000_001L, DbA, "0xT5", t, "SELECT in sales", null);
        await RawTextRowAsync(postgres, ct, 5_000_000_000_001L, DbB, "0xT5", t, "SELECT in report", null);
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbB, "0xT5", t.AddMinutes(-5), "SELECT in report, older", null);
        var rows = await ShippedRowsMatchingTheReferenceAsync(postgres, ct, End.AddHours(-6), End, "0xT5");
        Assert.Equal(new[] { "ReportDb|0xT5|SELECT in report", "SalesDb|0xT5|SELECT in sales" }, rows);
    });

    [Fact]
    public Task StatementText_ANullDatabase_ReturnsAnEmptyDatabaseName() => RunAsync(async (postgres, ct) =>
    {
        var t = End.AddHours(-2);
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), null, "0xT6", t, "SELECT no database", null);
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbA, "0xT6", t, "SELECT with database", null);
        var rows = await ShippedRowsMatchingTheReferenceAsync(postgres, ct, End.AddHours(-6), End, "0xT6");
        Assert.Equal(new[] { "SalesDb|0xT6|SELECT with database", "|0xT6|SELECT no database" }, rows);
        var texts = await DarlingWhoDroveItReader.ReadStatementTextAsync(postgres, ServerId, End.AddHours(-6), End, new[] { ("", "0xT6"), (DbA, "0xT6") }, ct);
        Assert.Equal("SELECT no database", texts[("", "0xT6")]);
    });

    [Fact]
    public Task StatementText_TwoRowsOfOneInstant_TheHigherCollectionIdWins() => RunAsync(async (postgres, ct) =>
    {
        var t = End.AddHours(-2);
        /* The higher id is inserted first, so neither insertion order nor physical order can pick it. */
        await RawTextRowAsync(postgres, ct, 5_000_000_000_202L, DbA, "0xT7", t, "SELECT higher id", null);
        await RawTextRowAsync(postgres, ct, 5_000_000_000_101L, DbA, "0xT7", t, "SELECT lower id", null);
        var rows = await ShippedRowsMatchingTheReferenceAsync(postgres, ct, End.AddHours(-6), End, "0xT7");
        Assert.Equal(new[] { "SalesDb|0xT7|SELECT higher id" }, rows);
    });

    [Fact]
    public Task StatementText_AHashWithNoTextAnywhere_ReturnsNoRow() => RunAsync(async (postgres, ct) =>
    {
        var t = End.AddHours(-2);
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbA, "0xT8", t, null, null);
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbA, "0xT8", t.AddMinutes(-5), null, "digest-without-dim");
        var rows = await ShippedRowsMatchingTheReferenceAsync(postgres, ct, End.AddHours(-6), End, "0xT8");
        Assert.Empty(rows);
        var texts = await DarlingWhoDroveItReader.ReadStatementTextAsync(postgres, ServerId, End.AddHours(-6), End, new[] { (DbA, "0xT8") }, ct);
        Assert.Empty(texts);
    });

    [Fact]
    public Task StatementText_ReadsTheWindowAsAfterItsStart_AndUpToItsEnd() => RunAsync(async (postgres, ct) =>
    {
        var start = End.AddHours(-6);
        /* A row at the start instant is outside (the window opens after it), a row after the end is outside, a row at the end instant is inside. */
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbA, "0xT9", start, "SELECT at start, outside", null);
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbA, "0xT9", start.AddHours(1), "SELECT inside", null);
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbA, "0xT9", End.AddMinutes(1), "SELECT after end, outside", null);
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbA, "0xT10", End.AddHours(-1), "SELECT before the end", null);
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbA, "0xT10", End, "SELECT at end, inside", null);
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbA, "0xT11", start, "SELECT only at start, outside", null);
        var rows = await ShippedRowsMatchingTheReferenceAsync(postgres, ct, start, End, "0xT9", "0xT10", "0xT11");
        Assert.Equal(new[] { "SalesDb|0xT10|SELECT at end, inside", "SalesDb|0xT9|SELECT inside" }, rows);
    });

    [Fact]
    public Task StatementText_ManyRowsPerPairAcrossChunks_SomeWithoutText_PicksTheNewestTextBearingRowOfEachPair() => RunAsync(async (postgres, ct) =>
    {
        var start = End.AddDays(-6);
        /* The store as the service runs it: query_stats a hypertable on 6 hour chunks with the tuning pass's (server, hash, time) index. */
        await using (var tuning = await postgres.OpenConnectionAsync(ct))
        {
            await TimescaleSupport.ConvertToHypertablesAsync(tuning, NullLogger.Instance, ct);
            await DarlingMcpTestData.ExecAsync(tuning, ct, "SELECT set_chunk_time_interval('collect.query_stats', interval '6 hours')");
            await PgTableTuning.ApplyAsync(tuning, NullLogger.Instance, ct);
        }

        await DimTextAsync(postgres, ct, "dim-c2", "SELECT from dim, old chunk");
        /* 0xC1 in SalesDb: rows in an old and a recent chunk. The newest row has no text anywhere and the one before it has inline text, so that one wins. */
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbA, "0xC1", End.AddDays(-5), "SELECT sales, oldest", null);
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbA, "0xC1", End.AddMinutes(-30), null, "digest-without-dim");
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbA, "0xC1", End.AddHours(-3), "SELECT sales, newest with text", null);
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbA, "0xC1", End.AddDays(-4), "SELECT sales, middle", null);
        /* The same hash in ReportDb: a newer row than SalesDb's winner, and two rows of one instant, the higher id winning. */
        await RawTextRowAsync(postgres, ct, 5_000_000_000_302L, DbB, "0xC1", End.AddHours(-1), "SELECT report, higher id", null);
        await RawTextRowAsync(postgres, ct, 5_000_000_000_301L, DbB, "0xC1", End.AddHours(-1), "SELECT report, lower id", null);
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbB, "0xC1", End.AddDays(-5), "SELECT report, old chunk", null);
        /* 0xC2: only the old chunk holds text, in the dimension, and the recent chunk has rows with none. */
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbA, "0xC2", End.AddDays(-5), null, "dim-c2");
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbA, "0xC2", End.AddHours(-2), null, null);
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), DbA, "0xC2", End.AddHours(-1), null, "digest-without-dim");
        /* 0xC3: a NULL database and an empty one share the page's key, and the NULL row wins whatever the times. */
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), null, "0xC3", End.AddDays(-5), "SELECT null database, old", null);
        await RawTextRowAsync(postgres, ct, CollectionIdGenerator.Next(), "", "0xC3", End.AddHours(-1), "SELECT empty database, new", null);

        await using (var connection = await postgres.OpenConnectionAsync(ct))
        {
            await using var count = new NpgsqlCommand(
                "SELECT count(DISTINCT tableoid) FROM collect.query_stats WHERE server_id = $1 AND query_hash IN ('0xC1','0xC2','0xC3')", connection);
            count.Parameters.Add(new NpgsqlParameter { Value = ServerId });
            Assert.True((long)(await count.ExecuteScalarAsync(ct))! >= 2, "the seeded rows must sit in two or more chunks");
        }

        var rows = await ShippedRowsMatchingTheReferenceAsync(postgres, ct, start, End, "0xC1", "0xC2", "0xC3");
        Assert.Equal(new[]
        {
            "|0xC3|SELECT empty database, new",
            "ReportDb|0xC1|SELECT report, higher id",
            "SalesDb|0xC1|SELECT sales, newest with text",
            "SalesDb|0xC2|SELECT from dim, old chunk",
            "|0xC3|SELECT null database, old",
        }, rows);

        /* The page asks for one pair per database, and the reader answers those only. The empty-name pair gets the NULL row. */
        var texts = await DarlingWhoDroveItReader.ReadStatementTextAsync(
            postgres, ServerId, start, End, new[] { (DbA, "0xC1"), (DbB, "0xC1"), ("", "0xC3"), (DbA, "0xC2") }, ct);
        Assert.Equal(4, texts.Count);
        Assert.Equal("SELECT sales, newest with text", texts[(DbA, "0xC1")]);
        Assert.Equal("SELECT report, higher id", texts[(DbB, "0xC1")]);
        Assert.Equal("SELECT null database, old", texts[("", "0xC3")]);
        Assert.Equal("SELECT from dim, old chunk", texts[(DbA, "0xC2")]);
    });
}
