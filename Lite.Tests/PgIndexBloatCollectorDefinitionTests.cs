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
using System.Threading;
using Lite.Tests.Helpers;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// The statistics-based btree bloat estimate, pinned at the properties that were measured wrong before
/// they were measured right (#3234). This collector replaced a <c>pgstatindex</c> census; the exact
/// function is now an on-request escalation and the rotation cursor, per-index ceiling and cycle byte
/// budget that census needed are all gone.
/// </summary>
public class PgIndexBloatCollectorDefinitionTests
{
    private static readonly RecordingCollectorDeltaCalculator s_deltas = new();

    private static CollectorContext Context()
        => new()
        {
            ServerId = 42,
            ServerName = "pg-target",
            CollectionTime = new DateTime(2026, 8, 25, 12, 0, 0, DateTimeKind.Utc),
            Deltas = s_deltas,
            Target = new CollectorTargetInfo
            {
                Engine = CollectorTargetEngine.PostgreSql,
                PostgresMajorVersion = 17,
            },
            ExcludedDatabases = Array.Empty<string>(),
            State = CollectorContext.NoState,
            CurrentDatabaseName = "app",
        };

    private static CollectorQuery Plan() => PgIndexBloatCollector.Instance.BuildQuery(Context());

    private static string Sql() => Plan().Text;

    /// <summary>
    /// The candidate set stays fenced with <c>OFFSET 0</c>. It no longer guards a function that raises,
    /// but it still decides that the per-attribute <c>pg_stats</c> joins are applied to b-trees only
    /// rather than to every index on the server.
    /// </summary>
    [Fact]
    public void TheCandidateSet_IsFenced()
        => Assert.Contains("OFFSET 0", Sql(), StringComparison.Ordinal);

    /// <summary>Writer-only: <c>reltuples</c> and <c>relpages</c> are maintained by VACUUM and ANALYZE.</summary>
    [Fact]
    public void AppliesTo_PrimariesOnly()
    {
        Assert.True(PgIndexBloatCollector.Instance.AppliesTo(
            new CollectorTargetInfo { IsInRecovery = false }));
        Assert.False(PgIndexBloatCollector.Instance.AppliesTo(
            new CollectorTargetInfo { IsInRecovery = true }));
    }

    /// <summary>
    /// The page arithmetic in the SQL is the arithmetic the C# constants describe. Two copies of one fact,
    /// so this is the pin that stops them drifting: 8,192 minus a 24-byte page header minus the 16-byte
    /// btree special area is what makes a leaf page hold 8,152 usable bytes before fillfactor.
    /// </summary>
    [Fact]
    public void ThePageArithmetic_MatchesPostgresPageLayout()
    {
        var sql = Sql();

        Assert.Equal(24, PgIndexBloatCollector.PageHeaderBytes);
        Assert.Equal(16, PgIndexBloatCollector.BtreeSpecialAreaBytes);
        Assert.Equal(4, PgIndexBloatCollector.LinePointerBytes);
        Assert.Equal(8, PgIndexBloatCollector.IndexTupleHeaderBytes);
        Assert.Equal(90, PgIndexBloatCollector.DefaultBtreeFillfactor);

        /* usable = block_size - page header - btree special area */
        Assert.Matches(
            new Regex(@"a\.bs\s*-\s*24\s*-\s*16"),
            sql);

        /* the line pointer is charged once per tuple, alongside the modelled tuple */
        Assert.Matches(new Regex(@"est_tuple_bytes\s*\+\s*4"), sql);

        /* fillfactor defaults to 90 when the index declares none */
        Assert.Matches(new Regex(@"fillfactor=\(\[0-9\]\+\)'\)::int,\s*90"), sql);
    }

    /// <summary>
    /// The estimate and the reason are complements: both the percentage and the reclaimable byte figure
    /// are NULL under exactly the gate that populates a reason. A suppressed estimate must never be
    /// readable as zero bloat — the same rule <c>estimate_unavailable</c> carries on the table side, where
    /// a footnote under a large red percentage was judged not to be a safeguard (#2542).
    /// </summary>
    [Fact]
    public void TheEstimateIsNull_ExactlyWhenAReasonIsPopulated()
    {
        var sql = Sql();
        var gate = new Regex(@"CASE WHEN f\.index_pages > 0[\s\S]*?END::(double precision|bigint)");
        var gated = gate.Matches(sql);

        /* est_bloat_pct and est_reclaimable_bytes, both gated, and nothing else. */
        Assert.Equal(2, gated.Count);

        foreach (Match match in gated)
        {
            Assert.Contains("NOT f.is_partial", match.Value, StringComparison.Ordinal);
            Assert.Contains("f.est_leaf_pages <= f.index_pages", match.Value, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// The deduplication reason carries the measurement that justifies calling it structural rather than
    /// a bug, because without it the arm reads as an unexplained shrug on roughly half the fleet.
    /// </summary>
    [Fact]
    public void TheDeduplicationReason_CarriesItsMeasurement()
    {
        var sql = Sql();

        Assert.Contains("deduplication", sql, StringComparison.Ordinal);
        Assert.Contains("0.0018", sql, StringComparison.Ordinal);
        Assert.Contains("posting list", sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// Every suppression reason that CAN be remedied says how, and the two that cannot say so plainly.
    /// A reason without a next step is a dead end the operator has to research.
    /// </summary>
    [Fact]
    public void RemediableReasons_NameTheirRemedy()
    {
        var sql = Sql();

        Assert.Contains("An ANALYZE of the parent makes this index estimable", sql, StringComparison.Ordinal);
        Assert.Contains("Grant pg_read_all_data", sql, StringComparison.Ordinal);
        Assert.Contains("Run pgstatindex", sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// Sixty seconds, against a statement measured at 1.7 to 2.1 seconds on a 2,500-index target
    /// including connect and result transfer. The exact census needed 300 and spent 84 percent of it; this
    /// one reads no index pages at all.
    /// </summary>
    [Fact]
    public void ItOverridesTheCommandTimeout()
        => Assert.Equal(60, PgIndexBloatCollector.Instance.CommandTimeoutSecondsOverride);

    /// <summary>
    /// The payload contract: one column per value written, in the same order. The exact-measurement
    /// columns are retained and written NULL so the store's 90 days of pgstatindex history stays readable
    /// and the migration for this change only ADDS columns.
    /// </summary>
    [Fact]
    public void PayloadColumns_MatchTheValuesWritten()
    {
        var columns = PgIndexBloatCollector.Instance.PayloadColumns;

        Assert.Equal(21, columns.Count);

        Assert.Equal(
            new[]
            {
                "database_name", "schema_name", "table_name", "index_name", "index_bytes",
                "tree_level", "internal_pages", "leaf_pages", "empty_pages", "deleted_pages",
                "avg_leaf_density", "leaf_fragmentation",
                "skipped_reason",
                "index_pages", "table_rows", "fillfactor", "est_tuple_bytes", "est_leaf_pages",
                "est_bloat_pct", "est_reclaimable_bytes", "pgstattuple_available",
            },
            columns.Select(c => c.Name).ToArray());

        var writer = new RecordingCollectorRowWriter();

        PgIndexBloatCollector.Instance.WritePayload(
            new PgIndexBloatCollector.Row(
                DatabaseName: "app",
                SchemaName: "public",
                TableName: "t",
                IndexName: "ix",
                IndexBytes: 8192,
                IndexPages: 1,
                TableRows: 10,
                Fillfactor: 90,
                EstTupleBytes: 16,
                EstLeafPages: 1,
                EstBloatPct: 0,
                EstReclaimableBytes: 0,
                SkippedReason: null,
                PgstattupleAvailable: true,
                IndexOid: 42),
            writer,
            Context());

        Assert.Equal(columns.Count, writer.Values.Count);
    }
}
