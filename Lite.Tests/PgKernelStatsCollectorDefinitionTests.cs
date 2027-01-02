/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using Lite.Tests.Helpers;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// Pins that the kcache collector stores milliseconds. PgKernelStatsCollectorRowsLiveTests covers the rows it returns.
/// </summary>
public class PgKernelStatsCollectorDefinitionTests
{
    private static readonly RecordingCollectorDeltaCalculator s_deltas = new();

    private static CollectorContext MakeContext()
        => new()
        {
            ServerId = 42,
            ServerName = "test-server",
            CollectionTime = new DateTime(2026, 8, 25, 12, 0, 0, DateTimeKind.Utc),
            Deltas = s_deltas,
            /* #6143: the host reads the schema the extension was created in; here it was created in public. */
            PgExtensionSchemas = new System.Collections.Generic.Dictionary<string, string> { ["pg_stat_kcache"] = "public" },
            Target = new CollectorTargetInfo
            {
                Engine = CollectorTargetEngine.PostgreSql,
                PostgresMajorVersion = 17,
                PostgresVersionNum = 170000,
            },
        };

    private static string Sql => PgKernelStatsCollector.Instance.BuildQuery(MakeContext()).Text;

    /// <summary>
    /// Seconds in, milliseconds out, and the column names say which. The function reports seconds; storing
    /// them under a name ending in <c>_ms</c> without the conversion would be off by a thousand and look
    /// entirely plausible.
    /// </summary>
    [Fact]
    public void TimesAreConvertedToMilliseconds_AndNamedThatWay()
    {
        foreach (var column in new[] { "exec_user_time_ms", "exec_system_time_ms", "plan_cpu_time_ms" })
        {
            Assert.Contains(column, PgKernelStatsCollector.Instance.PayloadColumns.Select(c => c.Name));
        }

        Assert.Contains("* 1000.0", Sql, StringComparison.Ordinal);
    }
}
