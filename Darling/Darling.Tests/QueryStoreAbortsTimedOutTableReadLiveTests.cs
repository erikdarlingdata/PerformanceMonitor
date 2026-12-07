/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10687: <c>get_query_store_aborts</c> over a window whose failed runs live in <c>query_store_interval_wide</c> only (raw history gone).
/// When the table read times out, raw answers in its place with no row, and the measured-zero probe re-runs the gate and finds the table's
/// rows. The answer must not be a measured zero: the window held failed runs the read never counted. The timeout is forced, not raced:
/// another session holds an ACCESS EXCLUSIVE lock on the wide table while the read runs under a 1 s <c>lock_timeout</c>, and the lock is
/// released at the read scope's first warning (the fallback's), so the probe that follows reads the table.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. The rig works inside its own ScratchPostgres database. */
public sealed class QueryStoreAbortsTimedOutTableReadLiveTests
{
    private const string ServerName = "qsiw-below-floor";
    private const int HoursBack = 168;

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        command.Parameters.AddWithValue("server_id", QueryStoreIntervalWideBelowFloorLiveTests.ServerId);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<JsonElement> AbortsAsync(NpgsqlDataSource postgres, CancellationToken ct)
    {
        using var doc = JsonDocument.Parse(await DarlingMcpQueryStoreAbortsTools.GetQueryStoreAborts(postgres, ServerName, HoursBack, cancellationToken: ct));
        return doc.RootElement.Clone();
    }

    /// <summary>The rig's grid with its raw rows deleted, so only the wide table holds the window.</summary>
    private static async Task<QueryStoreIntervalWideBelowFloorLiveTests.Rig> StartWithoutRawAsync(CancellationToken ct)
    {
        var rig = await QueryStoreIntervalWideBelowFloorLiveTests.StartAsync(timescale: false, ct);
        await ExecAsync(rig.Connection, "DELETE FROM collect.query_store_stats WHERE server_id = @server_id", ct);
        return rig;
    }

    [Fact]
    public async Task ATimedOutTableRead_WithNoRawHistory_IsNotAMeasuredZero()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartWithoutRawAsync(ct);

        /* Non-vacuous: with nothing held, the table serves the window and its failed runs are listed. */
        var served = await AbortsAsync(rig.Postgres, ct);
        Assert.Equal("interval_table", served.GetProperty("history_source").GetString());
        Assert.True(served.GetProperty("queries").GetArrayLength() > 0, served.GetRawText());

        var timed = new NpgsqlConnectionStringBuilder(rig.Scratch.ConnectionString) { Options = "-c lock_timeout=1000" };
        await using var shortTimeout = NpgsqlDataSource.Create(timed.ConnectionString);
        await using var locker = new NpgsqlConnection(rig.Scratch.ConnectionString);
        await locker.OpenAsync(ct);
        var hold = await locker.BeginTransactionAsync(ct);
        await using (var lockCommand = new NpgsqlCommand("LOCK TABLE collect.query_store_interval_wide IN ACCESS EXCLUSIVE MODE", locker, hold))
        {
            await lockCommand.ExecuteNonQueryAsync(ct);
        }

        var release = new ReleaseOnWarning(() => hold.Commit());
        JsonElement answer;
        ReadFallback? fallback;
        try
        {
            using var scope = ReadScope.Open(release);
            answer = await AbortsAsync(shortTimeout, ct);
            fallback = scope.Fallback;
        }
        finally
        {
            release.ReleaseNow();
            await hold.DisposeAsync();
        }

        /* The table path faulted under the held lock and raw answered: the case under test, not a clean raw gate. */
        Assert.True(release.Released, "the read noted no warning, so the held lock never timed it out");
        Assert.NotNull(fallback);
        var text = answer.GetRawText();
        Assert.False(answer.TryGetProperty("queries", out _), text);
        Assert.Equal("unavailable", answer.GetProperty("status").GetString());
        Assert.DoesNotContain("measured zero", answer.GetProperty("message").GetString(), StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task AHealthyTableRead_WithNoFailedRun_IsStillAMeasuredZero()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartWithoutRawAsync(ct);
        await ExecAsync(rig.Connection,
            "DELETE FROM collect.query_store_interval_wide WHERE server_id = @server_id AND execution_type_desc <> 'Regular'", ct);

        var answer = await AbortsAsync(rig.Postgres, ct);
        var text = answer.GetRawText();
        Assert.Equal("empty", answer.GetProperty("status").GetString());
        Assert.Contains("measured zero", answer.GetProperty("message").GetString(), StringComparison.Ordinal);
        Assert.Contains("interval_table", text, StringComparison.Ordinal);
    }

    /// <summary>Runs <c>release</c> once, at the first warning the read scope logs (the table read's fallback), or at <see cref="ReleaseNow"/>.</summary>
    private sealed class ReleaseOnWarning(Action release) : ILogger
    {
        private int _released;

        internal bool Released { get; private set; }

        internal void ReleaseNow()
        {
            if (Interlocked.Exchange(ref _released, 1) == 0)
            {
                release();
            }
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel >= LogLevel.Warning && _released == 0)
            {
                Released = true;
                ReleaseNow();
            }
        }
    }
}
