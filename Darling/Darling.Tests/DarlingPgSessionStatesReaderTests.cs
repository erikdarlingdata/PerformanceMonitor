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
using System.Text.RegularExpressions;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins the session-states read (#2540): that the ordering puts a proven horizon holder above a merely long transaction, and — the
/// assertion this whole surface exists for — that the causal claim is gated on the horizon age and REFUSED
/// where the age says the session pinned nothing.
/// </summary>
public class DarlingPgSessionStatesReaderTests
{
    private static string Sql => DarlingPgSessionStatesReader.PgSessionStatesSql;

    /// <summary>
    /// The shipped SQL aligns its projection, so a fragment typed with single spaces will not be found in
    /// it. Structure assertions run against this; exact-rendering assertions keep using <see cref="Sql"/>.
    /// </summary>
    private static string Squeezed => Regex.Replace(Sql, @"\s+", " ");

    private static string CountsSql => DarlingPgSessionStatesReader.PgSessionStatesCaptureCountsSql;

    private static string LongRunningSql => DarlingPgSessionStatesReader.CurrentLongRunningSessionsSql;

    // ── #2711 Long-Running Query — the live-state read ──────────────────────────────────────────────

    // ── #3539 — the noise opt-outs SQL Server's read has had all along ───────────────────────────

    /// <summary>
    /// The dump/restore utilities ride the SHARED <c>longRunningQueryExcludeBackups</c> switch (SQL Server's
    /// <c>BackupsFilter</c>), so the filter is in the text exactly when the switch is on, and the four names
    /// are libpq's <c>fallback_application_name</c> for those tools. <c>psql</c> is not in the list — an
    /// operator's ad-hoc statement running long IS a long-running query. The default rendering (the constant
    /// under the pre-#3539 name) is the switch-on shape, because that is the shipped default.
    /// </summary>
    [Fact]
    public void LongRunningSql_DropsDumpAndRestoreUtilities_OnlyWhenTheSharedBackupsSwitchIsOn()
    {
        var on = DarlingPgSessionStatesReader.BuildCurrentLongRunningSessionsSql(excludeBackups: true);
        var off = DarlingPgSessionStatesReader.BuildCurrentLongRunningSessionsSql(excludeBackups: false);

        Assert.Equal(
            "AND   coalesce(s.application_name, '') NOT IN ('pg_dump', 'pg_dumpall', 'pg_restore', 'pg_basebackup')",
            DarlingPgSessionStatesReader.BackupUtilitiesFilter);
        Assert.Contains(DarlingPgSessionStatesReader.BackupUtilitiesFilter, on, StringComparison.Ordinal);
        Assert.DoesNotContain("application_name", off.Replace("s.application_name,", ""), StringComparison.Ordinal);
        Assert.DoesNotContain("'psql'", on, StringComparison.Ordinal);
        Assert.Equal(on, LongRunningSql);

        /* The placeholder never reaches the server, on either setting. */
        Assert.DoesNotContain("{0}", on, StringComparison.Ordinal);
        Assert.DoesNotContain("{0}", off, StringComparison.Ordinal);

        /* And the unconditional filters are in BOTH renderings - the switch governs only the utilities. */
        foreach (var sql in new[] { on, off })
        {
            Assert.Contains("'client backend'", sql, StringComparison.Ordinal);
            Assert.Contains("'VACUUM'", sql, StringComparison.Ordinal);
            Assert.Contains("s.is_idle_in_transaction = false", sql, StringComparison.Ordinal);
        }
    }


    // ── Scoping and parameterisation ─────────────────────────────────────────────────────────────

    // ── The rollup ───────────────────────────────────────────────────────────────────────────────

    /* #11776: the rollup keys on backend_id, NOT on pid (pids are reused: one number can be two backends inside a retention window), and
       a capture is truncated when the collector's pre-limit count exceeds the rows it stored. Both are asserted on rows by
       PgSessionStatesOnePassLiveTests: pid 100 is two backends and reads as two rows, and a capture of four rows stored of ten counted
       marks the backends in it truncated. */

    /// <summary>
    /// Peaks, not averages. The finding is how far this went, and an average over a hundred samples of a
    /// transaction that grew monotonically reports roughly half of what actually happened.
    /// </summary>
    [Theory]
    [InlineData("max(s.state_duration_ms)")]
    [InlineData("max(s.xact_duration_ms)")]
    [InlineData("max(s.horizon_age)")]
    [InlineData("max(s.xmin_age)")]
    [InlineData("max(s.xid_age)")]
    /* backend_duration_ms was collected, stored and given its own V86 column, and the reader never
       selected it - found in review. It is the "captured data that no read reports" category, and the
       repair for that category is an assertion rather than a one-off fix. */
    [InlineData("max(s.backend_duration_ms)")]
    public void ReportsPeaksNotAverages(string fragment)
    {
        Assert.Contains(fragment, Squeezed, StringComparison.Ordinal);
        Assert.DoesNotContain("avg(", Squeezed, StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// horizon_holder_samples is a COUNT and not a flag, because the two ends of it are opposite findings:
    /// every write transaction is momentarily the oldest holder, so one sighting in a hundred is ordinary
    /// traffic while ninety-eight is the reason vacuum reclaims nothing. A boolean cannot separate them.
    /// </summary>
    [Fact]
    public void HorizonHoldingIsCountedAcrossSamplesNotFlagged()
    {
        Assert.Contains(
            "count(*) FILTER (WHERE s.is_horizon_holder)", Squeezed, StringComparison.Ordinal);
        Assert.Contains(
            "count(*) FILTER (WHERE s.is_idle_in_transaction)", Squeezed, StringComparison.Ordinal);
    }

    /// <summary>
    /// Worst-first, not newest-first — the same ordering argument the blocking read makes. A newest-first
    /// read under a row limit would return whatever happened at the end of the window and could omit the
    /// incident entirely. Holders lead because theirs is the only row carrying a proven causal claim.
    /// <para>Verified live against an adversarial fixture where the culprit is named 'zzz-worker' and a
    /// decoy with an EQUAL peak transaction duration is named 'aaa-app': the holder still sorts first.</para>
    /// </summary>
    [Fact]
    public void OrdersHorizonHoldersFirstThenTheLongestTransaction()
    {
        var order = Squeezed[Squeezed.LastIndexOf("ORDER BY", StringComparison.Ordinal)..];

        Assert.Contains("(r.horizon_holder_samples > 0) DESC", order, StringComparison.Ordinal);
        Assert.Contains("r.peak_xact_duration_ms DESC", order, StringComparison.Ordinal);

        Assert.True(
            order.IndexOf("horizon_holder_samples", StringComparison.Ordinal)
            < order.IndexOf("peak_xact_duration_ms", StringComparison.Ordinal),
            "a proven horizon holder must outrank a merely long transaction");
    }

    /* #11776: the backends with no backend id form one group of their own (read as backend 0), and truncation is derived per capture
       from the collector's own pre-limit count against the rows it stored. Both are asserted on rows by
       PgSessionStatesOnePassLiveTests. */

    /// <summary>
    /// EVERY column the collector stores is read back by some read.
    ///
    /// <para><b>An invariant, not a spot fix.</b> Review found <c>backend_duration_ms</c> collected, written
    /// by <c>WritePayload</c> and given its own column in the V86 rung — and never selected by the reader,
    /// so it was written every minute of every day and reachable only by hand-written SQL against the store.
    /// That is the "captured data that no read reports" category, and the repair for a category is an
    /// assertion that closes it rather than one more remembered column.</para>
    ///
    /// <para>Derived from the SHIPPED artifacts on both sides — <c>PayloadColumns</c> and the reader's own
    /// SQL constants — rather than from a list written here, so it cannot keep passing while the two drift
    /// underneath it.</para>
    /// </summary>
    [Fact]
    public void EveryStoredColumn_IsReadBackBySomeRead()
    {
        var unread = PgSessionStatesCollector.Instance.PayloadColumns
            .Select(c => c.Name)
            .Where(name => !Sql.Contains(name, StringComparison.Ordinal)
                           && !CountsSql.Contains(name, StringComparison.Ordinal)
                           /* #12363: the statement-comment tags are read by the tag rollup, the read that matches a comment rule against them. */
                           && !PerformanceMonitor.Darling.Storage.QueryTagRollupSql.PgSessionSamplesSql.Contains(name, StringComparison.Ordinal))
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToList();

        Assert.True(unread.Count == 0,
            "These columns are collected and stored every cycle and no read selects them, so they are "
            + "reachable only by hand-written SQL against the store. Either surface them or stop storing "
            + "them:\n  " + string.Join("\n  ", unread));
    }

    // ── The denominator ──────────────────────────────────────────────────────────────────────────

    // ── The classifier: where the causal claim is made, and refused ──────────────────────────────

    private static DarlingPgSessionStatesReader.PgSessionStateRow Row(
        int sampleCount = 10,
        int horizonHolderSamples = 0,
        int idleInTransactionSamples = 0,
        long peakHorizonAge = -1,
        long peakStateDurationMs = 1_000,
        bool stateWasRedacted = false)
        => new(
            BackendId: 17_874_796_750_069_283,
            Pid: 69_283,
            DatabaseName: "appdb",
            Username: "app_user",
            ApplicationName: "checkout-worker",
            ClientAddr: null,
            BackendType: "client backend",
            LastState: "idle in transaction",
            LastWaitEventType: "Client",
            LastWaitEvent: "ClientRead",
            LastCommandTag: "UPDATE",
            LastQueryId: 111,
            FirstSeenAt: new DateTime(2026, 8, 23, 10, 0, 0, DateTimeKind.Unspecified),
            LastSeenAt: new DateTime(2026, 8, 23, 10, 10, 0, DateTimeKind.Unspecified),
            SampleCount: sampleCount,
            IdleInTransactionSamples: idleInTransactionSamples,
            HorizonHolderSamples: horizonHolderSamples,
            PeakStateDurationMs: peakStateDurationMs,
            PeakIdleInTransactionDurationMs: idleInTransactionSamples > 0 ? peakStateDurationMs : -1,
            PeakXactDurationMs: peakStateDurationMs,
            PeakQueryDurationMs: peakStateDurationMs,
            PeakBackendDurationMs: peakStateDurationMs + 1_000,
            PeakHorizonAge: peakHorizonAge,
            PeakXminAge: -1,
            PeakXidAge: peakHorizonAge,
            StateWasRedacted: stateWasRedacted,
            TotalSessions: 20,
            ActiveSessions: 2,
            IdleInTransactionSessions: 4,
            ReportableSessions: 4,
            CaptureWasTruncated: false);

    /// <summary>
    /// A sustained holder gets the vacuum argument, and gets pointed at the sibling read that should agree
    /// with it. Cross-checking against get_pg_xmin_horizon is what turns a claim into a corroborated one.
    /// </summary>
    [Fact]
    public void ASustainedHolderIsToldItPinsTheHorizon()
    {
        var finding = DarlingMcpPgSessionStatesTools.HorizonFinding(
            Row(sampleCount: 10, horizonHolderSamples: 9, idleInTransactionSamples: 10, peakHorizonAge: 40_000));

        Assert.Contains("PINS THE XMIN HORIZON", finding, StringComparison.Ordinal);
        Assert.Contains("get_pg_xmin_horizon", finding, StringComparison.Ordinal);
        Assert.Equal("Critical", DarlingMcpPgSessionStatesTools.SessionSeverity(
            Row(sampleCount: 10, horizonHolderSamples: 9, idleInTransactionSamples: 10, peakHorizonAge: 40_000)));
    }

    /// <summary>
    /// #8572: the brief-holder sentence counts "1 transaction" for an age of one and "5 transactions" for any other.
    /// </summary>
    [Theory]
    [InlineData(1, "1 transaction,")]
    [InlineData(5, "5 transactions,")]
    public void ABriefHolder_SaysItsAgeInTheRightNumber(long age, string expected)
    {
        var finding = DarlingMcpPgSessionStatesTools.HorizonFinding(
            Row(sampleCount: 10, horizonHolderSamples: 9, idleInTransactionSamples: 10, peakHorizonAge: age));

        Assert.Contains(expected, finding, StringComparison.Ordinal);
    }

    /// <summary>
    /// One sighting in ten is NOT a finding. Every write transaction is briefly the oldest holder — that is
    /// what a transaction is — so a tool that reported every one of them as pinning the horizon would raise
    /// an alarm on ordinary traffic and be ignored within a day.
    /// </summary>
    [Fact]
    public void APassingSightingIsNotCalledASustainedHold()
    {
        var row = Row(sampleCount: 10, horizonHolderSamples: 1, idleInTransactionSamples: 10, peakHorizonAge: 12);
        var finding = DarlingMcpPgSessionStatesTools.HorizonFinding(row);

        Assert.Contains("passing sighting", finding, StringComparison.Ordinal);
        Assert.DoesNotContain("PINS THE XMIN HORIZON", finding, StringComparison.Ordinal);
        Assert.NotEqual("Critical", DarlingMcpPgSessionStatesTools.SessionSeverity(row));
    }

    /// <summary>
    /// #7381: a session seen once is not a sustained holder, and a session whose horizon age never rose above
    /// 0 held nothing back however often it was the oldest. The monitor's own wait sampler stored as exactly
    /// this shape (1 of 1, age 0), and rows like it are still in stores until retention removes them.
    /// </summary>
    [Theory]
    [InlineData(1, 1, 0L)]
    [InlineData(5, 5, 0L)]
    [InlineData(1, 1, 5_000_000L)]
    public void ASingleSightingOrAnAgeOfZeroIsNeverCritical(int sampleCount, int holderSamples, long peakHorizonAge)
    {
        var row = Row(sampleCount: sampleCount, horizonHolderSamples: holderSamples, peakHorizonAge: peakHorizonAge);
        var finding = DarlingMcpPgSessionStatesTools.HorizonFinding(row);

        Assert.Equal("Healthy", DarlingMcpPgSessionStatesTools.SessionSeverity(row));
        Assert.DoesNotContain("PINS THE XMIN HORIZON", finding, StringComparison.Ordinal);
        Assert.DoesNotContain("terminating the backend", finding, StringComparison.Ordinal);
    }

    [Fact]
    public void AnAgeOfZeroIsToldNothingWaitedBehindIt()
    {
        var finding = DarlingMcpPgSessionStatesTools.HorizonFinding(
            Row(sampleCount: 5, horizonHolderSamples: 5, peakHorizonAge: 0));

        Assert.Contains("never rose above 0", finding, StringComparison.Ordinal);
        Assert.DoesNotContain("passing sighting", finding, StringComparison.Ordinal);
    }

    /// <summary>
    /// #7381: a forgotten idle-in-transaction writer on a quiet target is the oldest holder at age 0, and
    /// the severity band says Warning for it. The text must say the same thing in the same row rather than
    /// "VACUUM lost nothing" alone.
    /// </summary>
    [Fact]
    public void AnAgeOfZeroThatIsAlsoLongIdleInTransactionIsToldSoAndAgreesWithSeverity()
    {
        var row = Row(sampleCount: 10, horizonHolderSamples: 10, idleInTransactionSamples: 10,
            peakHorizonAge: 0, peakStateDurationMs: 600_000);
        var finding = DarlingMcpPgSessionStatesTools.HorizonFinding(row);

        Assert.Equal("Warning", DarlingMcpPgSessionStatesTools.SessionSeverity(row));
        Assert.Contains("never rose above 0", finding, StringComparison.Ordinal);
        Assert.Contains("idle inside a transaction", finding, StringComparison.Ordinal);
        Assert.Contains("OTHER axis", finding, StringComparison.Ordinal);
        Assert.DoesNotContain("PINS THE XMIN HORIZON", finding, StringComparison.Ordinal);
    }

    /// <summary>The floor is 2 holder samples, so 2 of 2 with a real age is still Critical.</summary>
    [Fact]
    public void TwoHolderSamplesWithARealAgeAreStillCritical()
    {
        var row = Row(sampleCount: 2, horizonHolderSamples: 2, peakHorizonAge: 40_000);

        Assert.Equal("Critical", DarlingMcpPgSessionStatesTools.SessionSeverity(row));
        Assert.Contains("PINS THE XMIN HORIZON", DarlingMcpPgSessionStatesTools.HorizonFinding(row), StringComparison.Ordinal);
    }

    /// <summary>
    /// <b>The assertion the whole feature turns on.</b> An idle-in-transaction session that pinned nothing
    /// must be told so explicitly, and must NOT be given the vacuum argument.
    /// <para>Measured on live PostgreSQL 16.15: a READ COMMITTED transaction that only read, and one whose
    /// UPDATE matched zero rows, both sat idle in transaction indefinitely with backend_xmin AND backend_xid
    /// NULL. Terminating either reclaims not one dead row. A tool reasoning from the state string and the
    /// clock would recommend exactly that.</para>
    /// </summary>
    [Fact]
    public void IdleInTransactionPinningNothing_IsRefusedTheVacuumArgument()
    {
        var row = Row(
            sampleCount: 10, horizonHolderSamples: 0, idleInTransactionSamples: 10,
            peakHorizonAge: -1, peakStateDurationMs: 600_000);
        var finding = DarlingMcpPgSessionStatesTools.HorizonFinding(row);

        Assert.Contains("pinned NOTHING", finding, StringComparison.Ordinal);
        Assert.DoesNotContain("PINS THE XMIN HORIZON", finding, StringComparison.Ordinal);
        Assert.DoesNotContain("VACUUM cannot reclaim", finding, StringComparison.Ordinal);

        /* And it is not silently dismissed either: a ten-minute idle transaction is still holding a
           connection and its locks, which is a different argument the finding has to make on its own terms
           rather than borrowing the vacuum one. */
        Assert.Contains("forgotten commit", finding, StringComparison.Ordinal);
        Assert.Equal("Warning", DarlingMcpPgSessionStatesTools.SessionSeverity(row));
    }

    /// <summary>
    /// A SHORT idle transaction pinning nothing is not a finding at all. The floor exists so an ordinary
    /// application does not get told it has a problem it does not have.
    /// </summary>
    [Fact]
    public void AShortIdleTransactionPinningNothingIsNotAFinding()
    {
        var row = Row(
            sampleCount: 2, horizonHolderSamples: 0, idleInTransactionSamples: 2,
            peakHorizonAge: -1, peakStateDurationMs: 15_000);

        Assert.Equal("Healthy", DarlingMcpPgSessionStatesTools.SessionSeverity(row));
        Assert.DoesNotContain("forgotten commit",
            DarlingMcpPgSessionStatesTools.HorizonFinding(row), StringComparison.Ordinal);
    }

    /// <summary>
    /// Redaction outranks every other branch, and gets its own severity band rather than being painted
    /// healthy or critical.
    /// <para>If the state columns came back NULL for want of pg_monitor then every input to every other
    /// finding is an artefact of a missing GRANT rather than an observation about the database. Measured:
    /// PostgreSQL does not refuse the read, it returns the row with everything but pid, application_name,
    /// datname, usename, backend_xid and backend_xmin NULL — so backend_xmin and backend_xid stay VISIBLE
    /// and the horizon
    /// still reads as pinned and nothing can say by what. Same treatment estimate_unavailable gets on the
    /// bloat surface, for the same reason.</para>
    /// </summary>
    [Fact]
    public void ARedactedRowIsCalledUnknown_NotHealthyAndNotCritical()
    {
        var row = Row(
            sampleCount: 5, horizonHolderSamples: 5, idleInTransactionSamples: 0,
            peakHorizonAge: 900, stateWasRedacted: true);
        var finding = DarlingMcpPgSessionStatesTools.HorizonFinding(row);

        Assert.Contains("CANNOT SAY", finding, StringComparison.Ordinal);
        Assert.Contains("pg_monitor", finding, StringComparison.Ordinal);
        Assert.DoesNotContain("PINS THE XMIN HORIZON", finding, StringComparison.Ordinal);

        Assert.Equal("Unknown", DarlingMcpPgSessionStatesTools.SessionSeverity(row));
        Assert.NotEqual("Critical", DarlingMcpPgSessionStatesTools.SessionSeverity(row));
        Assert.NotEqual("Healthy", DarlingMcpPgSessionStatesTools.SessionSeverity(row));
    }

    /// <summary>
    /// A duration sentinel of -1 must render as words rather than as a number, in every helper that formats
    /// one. "-1ms" read off a screen is a measurement; "not measured" is not.
    /// </summary>
    [Fact]
    public void TheNotMeasuredSentinelNeverRendersAsANumber()
    {
        Assert.Equal("not measured", DarlingMcpPgSessionStatesTools.FormatDuration(-1));
        Assert.DoesNotContain("-1", DarlingMcpPgSessionStatesTools.FormatDuration(-1), StringComparison.Ordinal);
    }
}
