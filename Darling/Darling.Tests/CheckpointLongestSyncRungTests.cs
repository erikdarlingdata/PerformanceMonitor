/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Text.RegularExpressions;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins the Darling rung that stores the hour's longest single checkpoint sync (#4834): two nullable columns,
/// <c>checkpoint_longest_sync_ms</c> (<c>bigint</c>) and <c>checkpoint_longest_sync_at</c> (<c>timestamp</c>, naive UTC),
/// on the <c>checkpointer</c> row of <c>collect.store_metrics</c>. The once-a-minute sampler (#4823) finds the longest
/// single sync in the hour, and until this rung only the Store Checkpointer Pressure alert saw it, in memory; the
/// hourly row is what <c>get_store_metrics</c> reads, so in the hour one long sync fired the alert the tool said there
/// was no pressure. No new table, no new hypertable (<see cref="TimescaleSupport.HypertableCount"/> stays 72), no
/// DEFAULT, no backfill, no passthrough (<c>store_metrics</c> has no <c>v_</c> view), no Lite twin (Lite stores no
/// <c>store_metrics</c>).
///
/// <para><b>The rung's number lives in one place.</b> Every fact below finds the rung by NAME and reads its version
/// off the migration, so renumbering it (another rung landing first) is one edit to the registration, the
/// <c>StorageVersion</c> constant and the viewer's <c>return</c>, and no test text changes.</para>
///
/// <para>The rule the columns exist for - the reading and the pressure judgement - is pinned where the reader lives,
/// in <c>StoreToastAndCheckpointerTests</c>. This file is the RUNG: the ladder, the DDL, and the probe.</para>
/// </summary>
[Trait("Stage", "Guard")]
public sealed class CheckpointLongestSyncRungTests
{
    /// <summary>The rung's registered name - how every test here (and the live schema-drop helper) finds it.</summary>
    public const string RungName = "checkpoint-longest-sync";

    private const string MillisecondsColumn = "checkpoint_longest_sync_ms";
    private const string InstantColumn = "checkpoint_longest_sync_at";

    private static PgMigrations.Migration Rung => PgMigrations.Scripts.Single(m => m.Name == RungName);

    /// <summary>The rung's version, read off the migration registered under <see cref="RungName"/>.</summary>
    public static int RungVersion => Rung.Version;

    /// <summary>
    /// ONE ALTER adding exactly two columns - nullable, no DEFAULT, no backfill, no table, no index, no view, nothing
    /// else - on the store's own plain table only.
    /// </summary>
    [Fact]
    public void TheRungAddsTwoNullableColumnsToStoreMetrics_AndNothingElse()
    {
        var sql = Rung.Sql.Replace("\r\n", "\n", StringComparison.Ordinal);

        Assert.Contains(
            $"ALTER TABLE collect.store_metrics\n    ADD COLUMN IF NOT EXISTS {MillisecondsColumn} bigint,\n    ADD COLUMN IF NOT EXISTS {InstantColumn} timestamp;",
            sql, StringComparison.Ordinal);
        Assert.Single(Regex.Matches(sql, "ALTER TABLE"));
        Assert.Equal(2, Regex.Matches(sql, "ADD COLUMN IF NOT EXISTS").Count);

        var body = Regex.Replace(sql, @"/\*.*?\*/", string.Empty, RegexOptions.Singleline);
        foreach (var absent in new[] { "DEFAULT", "NOT NULL", "UPDATE ", "INSERT ", "DELETE ", "CREATE ", "DROP ", "VIEW" })
        {
            Assert.DoesNotContain(absent, body, StringComparison.Ordinal);
        }

        /* store_metrics has no passthrough, so there is no view to refresh, and it is not a collector table, so it is
           no hypertable: it must stay the plain table the sweep's own retention DELETE assumes. */
        Assert.DoesNotContain("v_store_metrics", PgSchemaGenerator.AllPassthroughViews);
        Assert.DoesNotContain(CollectorCatalog.All, c => c.TargetTable == "store_metrics");
    }
}
