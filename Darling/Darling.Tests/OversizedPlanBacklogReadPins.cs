/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Reflection;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #3398: the read surface over <c>collect.oversized_plan_backlog</c>, and the four properties of it that
/// are not allowed to erode.
///
/// <para><b>Why these four and not a shape assertion.</b> The table was already in the store and already
/// had two silent fallback readers; what it did not have was any way to see the sweep's verdicts, so the
/// failure this read exists to prevent is a plausible-looking answer rather than a missing one. Each pin
/// below covers one way this read could return numbers that look right and are not: counting "pending"
/// differently from the sweep's own claim, letting the verdict buckets overlap or leave a gap,
/// reporting a CHARACTER count under a byte-shaped name, and losing rows whose server has left the
/// registry. Every one of those reads as a smaller or larger backlog than exists, with nothing to say
/// so.</para>
///
/// <para>The SQL is asserted from the shipped constants rather than from the file text, and then EXECUTED
/// against a live store in <see cref="OversizedPlanBacklogReadLivePostgresTests"/> — the two halves a text
/// pin alone cannot cover are whether the statements parse at all and whether the buckets really partition,
/// and the fixture there carries the <c>expired_at</c> and both-stamps states that no production store has
/// produced yet.</para>
/// </summary>
public sealed class OversizedPlanBacklogReadPins
{
    private const string ToolName = "get_oversized_plan_backlog";



    /// <summary>The statements this read is built from, as one sequence for the pins that hold a
    /// property across all of them.</summary>
    private static string[] AllReadSql =>
    [
        DarlingOversizedPlanBacklogReader.PerServerRollupSql,
        DarlingOversizedPlanBacklogReader.CollectorCensusSql,
        DarlingOversizedPlanBacklogReader.CollectorCensusForServerSql,
        DarlingOversizedPlanBacklogReader.RowsSql,
    ];

    private static MethodInfo ToolMethod =>
        typeof(DarlingMcpOversizedPlanBacklogTools).GetMethod(
            nameof(DarlingMcpOversizedPlanBacklogTools.GetOversizedPlanBacklog),
            BindingFlags.Public | BindingFlags.Static)
        ?? throw new InvalidOperationException("the tool method is gone, so every pin here would pass vacuously");

    /* ---- registration ------------------------------------------------------------------------------- */

    [Fact]
    public void TheToolIsRegisteredOnTheMcpHost_AndOnTheWebReadSurface()
    {
        /* Three separate registrations, and the tool is invisible on one surface per missing one. The MCP
           host is where an agent finds it; the /api/read catalog is what the viewer's own HTTP surface and
           the compose catalog enumerate. DarlingWebEndpointsTests holds the general rule that every
           read-only tool has an endpoint — this names THIS tool, so a failure says which one. */
        Assert.Equal(ToolName, ToolMethod.GetCustomAttribute<McpServerToolAttribute>()?.Name);

        Assert.Contains(typeof(DarlingMcpOversizedPlanBacklogTools), PerformanceMonitor.Darling.Service.Mcp.DarlingMcpToolTypes.All);

        Assert.Contains(ToolName, DarlingWebEndpoints.BuildReadDispatch().Keys);
        Assert.Contains(ToolName, DarlingWebEndpoints.CatalogDescriptors.Keys);
    }

    [Fact]
    public void TheReadTakesNoTimeWindow_AndExactlyTheThreeDeclaredKnobs()
    {
        /* A worklist whose rows are UPDATED in place has no "last 24 hours of it", so an hours_back or an
           as_of would have to invent a time column to apply itself to — and the obvious candidate,
           last_seen_at, is the SIGHTING clock rather than the verdict clock, so a windowed read would hide
           exactly the long-resident plans this table exists to hold. The verdict timestamps carry the time
           axis instead. Asserted over the parameter list rather than the SQL text because the defect
           arrives as a parameter someone adds for symmetry with the neighbouring self-monitoring reads. */
        Assert.Equal(
            new[] { "postgres", "server_name", "include_rows", "limit" },
            ToolMethod.GetParameters()
                .Where(p => p.ParameterType != typeof(CancellationToken))
                .Select(p => p.Name)
                .ToArray());

        /* The sweep-pass count is a read of collection_log, not of the backlog table, so it sits outside AllReadSql's
           column and size pins, but it answers under the same clock rule: its day start is a parameter. */
        foreach (var sql in AllReadSql.Append(DarlingOversizedPlanBacklogReader.SweepPassesLastDaySql))
        {
            Assert.DoesNotContain("now()", sql, StringComparison.Ordinal);
            Assert.DoesNotContain("date_trunc", sql, StringComparison.Ordinal);
            Assert.DoesNotContain("CURRENT_TIMESTAMP", sql, StringComparison.OrdinalIgnoreCase);
        }
    }

    /* ---- the four properties ------------------------------------------------------------------------ */

    [Theory]
    [InlineData(false, false, "pending")]
    [InlineData(true, false, "captured")]
    [InlineData(false, true, "expired")]
    [InlineData(true, true, "captured")]
    public void TheRowVerdict_MatchesTheBucketTheRollupWouldCountItIn(bool captured, bool expired, string expected)
    {
        /* The fourth row is the one that matters. A capture clears any standing expiry, so a row carrying
           both stamps is a row that was retired and then fetched anyway — and the two halves of this read
           have to agree about it or a listed row contradicts the count it contributed to. Content wins in
           VerdictOf, and the rollup's expired bucket excludes a row with content for the same reason, which
           is what makes the three buckets a partition rather than three overlapping filters. */
        var at = new DateTime(2026, 9, 13, 14, 50, 0, DateTimeKind.Unspecified);

        Assert.Equal(
            expected,
            DarlingOversizedPlanBacklogReader.VerdictOf(
                captured ? at : null,
                expired ? at : null,
                captured || expired ? at : null));
    }

    [Fact]
    public void NoReadDerivesASizeFromTheStoredContent()
    {
        /* observed_bytes is the monitored server's DATALENGTH over nvarchar(max) — UTF-16 BYTES, the unit
           MaxCapturedPlanXmlBytes is in. PostgreSQL's length() over the same content is CHARACTERS and
           measured at exactly half of it on production data, so a size taken from the stored column and
           reported under a byte-shaped name puts every reader a factor of two below the cap they are
           checking against. It is also the expensive read on this table: the captured column is TOASTed,
           measured at 525 MB logical against 32 MB of pg_total_relation_size on one production store, so an
           aggregate over its length detoasts all of it to produce a number nobody can use. Presence is read
           from the varlena header and detoasts nothing, which is why has_plan_xml exists and a size does
           not. */
        foreach (var sql in AllReadSql)
        {
            /* The instrument has to be looking at something, or the absence below is vacuous. */
            Assert.Contains("observed_bytes", sql, StringComparison.Ordinal);

            foreach (var forbidden in new[] { "length(", "pg_column_size(", "substring(", "left(" })
            {
                Assert.DoesNotContain(forbidden, sql, StringComparison.OrdinalIgnoreCase);
            }
        }

        /* And the one thing the reads DO take from the content column is a null test. */
        Assert.Contains("b.plan_xml IS NOT NULL", DarlingOversizedPlanBacklogReader.RowsSql, StringComparison.Ordinal);
        Assert.Contains(
            "count(*) FILTER (WHERE b.plan_xml IS NOT NULL)",
            DarlingOversizedPlanBacklogReader.PerServerRollupSql,
            StringComparison.Ordinal);
    }

    /* ---- the cap the whole table is about ----------------------------------------------------------- */


    /* ---- the refusals, exercised rather than read ---------------------------------------------------- */

    [Fact]
    public async Task IncludeRowsWithoutAServerName_IsRefusedRatherThanWidenedToTheFleet()
    {
        /* Both refusals run before the store is touched, so this exercises the real method against a data
           source that would fail to connect — which is also the proof that they run FIRST. A silently
           dropped include_rows would come back as a rollup with no listing and nothing to say why. */
        await using var unusable = UnusableDataSource();

        var refusal = await DarlingMcpOversizedPlanBacklogTools.GetOversizedPlanBacklog(
            unusable, server_name: null, include_rows: true);

        Assert.Equal("precondition", StatusOf(refusal));
        Assert.Contains("server_name", refusal, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(1001)]
    public async Task AnUnusableLimit_IsRefused(int limit)
    {
        await using var unusable = UnusableDataSource();

        var refusal = await DarlingMcpOversizedPlanBacklogTools.GetOversizedPlanBacklog(
            unusable, server_name: null, include_rows: false, limit: limit);

        Assert.Contains("limit", refusal, StringComparison.Ordinal);
        Assert.DoesNotContain("by_collector", refusal, StringComparison.Ordinal);
    }

    /* ---- helpers ----------------------------------------------------------------------------------- */

    /// <summary>
    /// A data source pointed at nothing reachable. Constructing one opens no connection, so a refusal that
    /// runs BEFORE the store is touched returns normally and one that does not fails — which is the
    /// ordering being asserted, not merely the message.
    /// </summary>
    private static NpgsqlDataSource UnusableDataSource() =>
        NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=nobody;Database=nothing;Timeout=1;Pooling=false");

    private static string? StatusOf(string json) =>
        JsonDocument.Parse(json).RootElement.TryGetProperty("status", out var status) ? status.GetString() : null;
}
