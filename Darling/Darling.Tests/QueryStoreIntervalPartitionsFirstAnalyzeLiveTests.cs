/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The interval tables' first ANALYZE (#10222), the rollup tables' rule: a parent that holds no inherited statistics is analyzed at the top of the background
/// pass, before any table's arm, VALIDATE or promotion, so one table's VALIDATE never delays another parent's first statistics. The fact runs the public
/// background loop on a scratch store and orders the loop's own step log lines, so no clock, sleep or timing decides it: the loop ends when the last step of its
/// first pass has logged.
/// </summary>
/* #1776 own-store: the test mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */
public sealed class QueryStoreIntervalPartitionsFirstAnalyzeLiveTests
{
    private const string SkipReason = "Set DARLING_TEST_PG to run the interval first-analyze live fact (the test mints its own scratch database).";

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /* Records every line and cancels the loop once the last step of its first pass has been logged: the BRIN summarize of the last table. */
    private sealed class PassEndLogger(CancellationTokenSource stop, string lastTable) : ILogger
    {
        public List<string> Lines { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            var line = formatter(state, exception);
            lock (Lines)
            {
                Lines.Add(line);
            }

            if (line.Contains(lastTable, StringComparison.Ordinal) && line.Contains("BRIN summarize", StringComparison.Ordinal))
            {
                stop.Cancel();
            }
        }
    }

    private static async Task<long> InheritedRowsAsync(NpgsqlConnection connection, QueryStoreIntervalPartitions.IntervalTable table, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT count(*) FROM pg_stats WHERE schemaname = 'collect' AND tablename = $1 AND inherited;", connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = table.Name });
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    [Fact]
    public async Task TheFirstBackgroundPass_AnalyzesEveryIntervalParentWithoutStatistics_BeforeAnyArmValidateOrPromotionStep_AndTheNextCallLeavesThemAlone()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var bodySucceeded = false;
        try
        {
            /* Rows in each legacy table, so an ANALYZE has something to write. The parents have no statistics and no bound until the loop runs. */
            var now = DateTime.UtcNow;
            long query = 1;
            foreach (var table in QueryStoreIntervalPartitions.All)
            {
                for (var minutes = 1; minutes <= 3; minutes++)
                {
                    await QueryStoreIntervalPartitionsLiveTests.InsertAsync(connection, table, DateTime.SpecifyKind(now.AddMinutes(-minutes), DateTimeKind.Unspecified), query++, ct);
                }

                var state = await QueryStoreIntervalPartitions.ReadStateAsync(connection, table, ct);
                Assert.True(state.ParentIsPartitioned);
                Assert.False(state.Promoted);
                Assert.False(state.CheckPresent);
                Assert.Equal(0, await InheritedRowsAsync(connection, table, ct));
            }

            using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
            var logger = new PassEndLogger(stop, QueryStoreIntervalPartitions.All.Last().Name);
            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            await QueryStoreIntervalPartitions.RunDelayedAsync(dataSource, logger, TimeSpan.Zero, [], stop.Token);

            string[] lines;
            lock (logger.Lines)
            {
                lines = [.. logger.Lines];
            }

            /* Every table's first analyze ended Done, and every one of them is logged before the first promotion step of the pass. */
            var firstAnalyzeIndexes = QueryStoreIntervalPartitions.All
                .Select(table => Array.FindIndex(lines, line => line.Contains(table.Parent, StringComparison.Ordinal) && line.Contains("first analyze step ended Done", StringComparison.Ordinal)))
                .ToArray();
            Assert.DoesNotContain(-1, firstAnalyzeIndexes);
            var firstPromotion = Array.FindIndex(lines, line => line.Contains("promotion step ended", StringComparison.Ordinal));
            Assert.True(firstPromotion >= 0, string.Join(Environment.NewLine, lines));
            Assert.All(firstAnalyzeIndexes, index => Assert.True(index < firstPromotion, string.Join(Environment.NewLine, lines)));

            /* Nothing armed, validated or promoted ahead of them: no line that does so precedes the last first analyze. */
            var lastFirstAnalyze = firstAnalyzeIndexes.Max();
            Assert.DoesNotContain(lines.Take(lastFirstAnalyze), line => line.Contains("armed the legacy bound", StringComparison.Ordinal) || line.Contains("validated the legacy bound", StringComparison.Ordinal) || line.Contains("promoted", StringComparison.Ordinal));

            /* Each parent has inherited statistics, and a second call finds them and does nothing. */
            foreach (var table in QueryStoreIntervalPartitions.All)
            {
                Assert.True(await InheritedRowsAsync(connection, table, ct) > 0, table.Parent);
                var again = await QueryStoreIntervalPartitions.AnalyzeIfUnanalyzedAsync(connection, table, now, new QueryStoreIntervalPartitionsLiveTests.ListLogger(), ct);
                Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.NothingToDo, again.Outcome);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
