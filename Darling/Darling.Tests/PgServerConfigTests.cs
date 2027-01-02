// Copyright (c) Erik Darling Data. All rights reserved.
// Licensed under the terms in the LICENSE file in the repository root.

using System;
using System.Linq;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// V102 (#2658) — the server's own configuration, from <c>pg_settings</c>.
///
/// <para>The two reads answer questions nothing else in the stack can. "What is this set to" was simply
/// missing on PostgreSQL; "what changed" is worse than missing, because a configuration history that was
/// never recorded cannot be reconstructed from the server afterwards at any price.</para>
/// </summary>
public sealed class PgServerConfigTests
{
    /* ---------------- the rung ---------------- */

    [Fact]
    public void TheRungIsRegisteredAtItsVersion()
    {
        Assert.Equal("pg-server-config", PgMigrations.Scripts.Single(s => s.Version == 102).Name);
    }

    /* ---------------- the collector ---------------- */

    /// <summary>
    /// Core catalog only, so it runs on every PostgreSQL target rather than being Aurora-gated — the same
    /// tier as the wraparound collector.
    /// </summary>
    [Fact]
    public void TheCollectorRunsOnEveryPostgresTarget_AndReadsOnlyPgSettings()
    {
        Assert.True(PgServerConfigCollector.Instance.AppliesTo(
            new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = 14 }));
        Assert.True(PgServerConfigCollector.Instance.AppliesTo(
            new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = 18, IsAurora = true }));

        var sql = PgServerConfigCollector.Instance.BuildQuery(MakeContext()).Text;

        Assert.Contains("FROM pg_catalog.pg_settings", sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// <c>source</c> is what separates the server's configuration from the collector's own session, so the
    /// collector must STORE it — and must not filter on it. Dropping a session-scoped row at collection
    /// time makes the evidence unrecoverable and leaves every later read guessing; the read does the
    /// filtering, where it can be explained.
    /// </summary>
    [Fact]
    public void TheCollectorStoresSourceAndDoesNotFilterOnIt()
    {
        var columns = PgServerConfigCollector.Instance.PayloadColumns.Select(c => c.Name).ToList();

        Assert.Contains("source", columns);
        Assert.Contains("boot_val", columns);
        Assert.Contains("pending_restart", columns);
        Assert.Contains("context", columns);

        var sql = PgServerConfigCollector.Instance.BuildQuery(MakeContext()).Text;

        Assert.DoesNotContain("WHERE s.", sql, StringComparison.Ordinal);
    }

    /* ---------------- the reads ---------------- */

    /// <summary>
    /// The current-config read is anchored on the newest snapshot, never on an hours window that could come up
    /// empty. A configuration has no window — it is the state now — and an hours filter with no fallback would
    /// return NOTHING for a server whose hourly collector last ran just outside it, which reads as "this
    /// server has no configuration" rather than "ask again".
    ///
    /// <para><b>#3974: this is no longer "no bound at all" — it is "a day's bound, with a guaranteed retry at
    /// none".</b> <see cref="DarlingPgServerConfigReader.ConfigSnapshotLowerBounds"/> lets TimescaleDB plan
    /// the day's one or two chunks instead of the whole retained year, and
    /// <see cref="DarlingPgServerConfigReader.GetCurrentConfigPageAsync"/> always falls back to
    /// <see cref="DateTime.MinValue"/> when the day found nothing — so the property this test is named for
    /// (a server whose collector went dark past the bound still answers with its newest snapshot, never
    /// "no configuration") still holds; only the SQL text carries a bound now, alongside the fallback that
    /// makes it a window in name only. <see cref="PgServerConfigToolBoundTests"/> pins the bound and the
    /// fallback loop.</para>
    /// </summary>
    [Fact]
    public void TheCurrentReadAnchorsOnTheNewestSnapshot_NeverComingUpEmptyForADarkServer()
    {
        var sql = DarlingPgServerConfigReader.CurrentConfigSql;

        Assert.Contains("MAX(collection_time)", sql, StringComparison.Ordinal);
        Assert.Contains("collection_time >= $4", sql, StringComparison.Ordinal);
        Assert.Equal(DateTime.MinValue, DarlingPgServerConfigReader.ConfigSnapshotLowerBounds(DateTime.UtcNow)[^1]);
    }

    private static CollectorContext MakeContext() => new()
    {
        ServerId = 42,
        ServerName = "pg-target",
        CollectionTime = new DateTime(2026, 8, 26, 12, 0, 0, DateTimeKind.Utc),
        Deltas = NoDeltas.Instance,
        Target = new CollectorTargetInfo
        {
            Engine = CollectorTargetEngine.PostgreSql,
            PostgresMajorVersion = 17,
        },
        ExcludedDatabases = Array.Empty<string>(),
    };

    private sealed class NoDeltas : ICollectorDeltaCalculator
    {
        public static readonly NoDeltas Instance = new();

        public long CalculateDeltaWithInterval(int serverId, string key, string metric, long current, out int seconds, DateTime? at = null, int i = 0)
        {
            seconds = 60;
            return 0;
        }
    }
}
