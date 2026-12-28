/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// The desktop viewer's Plan Corrections grid says where its data starts (#4966). The read windows on <c>collection_time</c> and
/// shows it, and lists the 200 recommendations seen last, each once (#13802). The notice names the earlier of the coverage start
/// and the earliest row the grid shows, and a full grid names its limit.
/// </summary>
/* The banner's time text reads the process-wide display mode, which these tests set (restored in Dispose); one shared
   collection serializes it with every other class that flips the viewer's time statics. */
[Collection("viewer-time-statics")]
[Trait("Stage", "Guard")]
public sealed class ViewerPlanCorrectionsDataStartTests : IDisposable
{
    private readonly TimeDisplayMode _savedMode = ViewerTimeHelper.CurrentDisplayMode;

    public void Dispose() => ViewerTimeHelper.CurrentDisplayMode = _savedMode;

    private static readonly DateTime RangeStart = new(2026, 9, 1, 0, 0, 0, DateTimeKind.Utc);

    // ── The cap and the probe ──

    [Fact]
    public void TheCap_IsTheLimitOfTheRead()
    {
        Assert.Equal(200, ViewerDataService.PlanCorrectionsRowCap);
        Assert.Contains($"LIMIT {ViewerDataService.PlanCorrectionsRowCap}", ViewerDataService.PlanCorrectionsSql, StringComparison.Ordinal);
        /* Newest first on the column the grid shows, so the cap keeps the newest rows and the oldest returned row names where the grid starts. */
        Assert.Contains("ORDER BY collection_time DESC", ViewerDataService.PlanCorrectionsSql, StringComparison.Ordinal);
    }

    /* The probe takes a collector table only when the catalog's index leads with (server_id, time): the lateral walk reads the
       first index entry per server, and a table without that index would read every row the server holds. */
    [Fact]
    public void TheCatalogIndex_LeadsWithServerAndCollectionTime_SoTheProbeTakesTheTable()
    {
        var schema = CollectorCatalog.All.Single(c => string.Equals(c.TargetTable, "plan_correction", StringComparison.Ordinal));

        Assert.Equal("collection_time", schema.PrefixTimeColumnName);
        Assert.EndsWith("(server_id, collection_time);", PgSchemaGenerator.CreateIndex(schema), StringComparison.Ordinal);
        Assert.True(DataWindowFloor.Source.TryForCollectorTable("plan_correction", out var source));
        Assert.Equal("collection_time", source.TimeColumn);
        Assert.Equal("plan_correction", source.CollectorName);
    }

    // ── The tab: the probe beside the read, the banner from the rows shown ──

    // ── What the banner shows ──

    /* The banner raised for the probe's answer and the rows the grid shows (their collection times), read off the control; null
       when it is hidden. Seeded visible, so a no-op cannot pass as a hidden banner. */
    private static string? BannerFor(DateTime? coverageStartUtc, IEnumerable<DateTime> collectionTimes)
    {
        string? text = null;
        StaTestThread.Run(() =>
        {
            ViewerTimeHelper.CurrentDisplayMode = TimeDisplayMode.UTC;
            var banner = new TextBlock { Visibility = Visibility.Visible, Text = "stale" };
            var rows = collectionTimes.Select(t => new PlanCorrectionRow { CollectionTime = t }).ToList();

            ViewerServerTab.ShowEventDataStartAsync(
                banner, Task.FromResult(coverageStartUtc), "Plan Corrections", RangeStart, rows.Select(r => (DateTime?)r.CollectionTime)).GetAwaiter().GetResult();

            text = banner.Visibility == Visibility.Visible ? banner.Text : null;
        });
        return text;
    }

    private static DateTime At(int days, int hours = 0) => RangeStart.AddDays(days).AddHours(hours);

    /* Rows start inside the range: the first recommendation was collected after the coverage began. The notice reads back the coverage start. */
    [Fact]
    public void RowsThatStartInsideTheRange_RaiseTheNotice_AtTheCoverageStart()
    {
        Assert.Equal("Showing since 2026-09-04 00:00:00", BannerFor(At(3), [At(3, 6), At(5)]));
    }

    /* A quiet start: the store covered the whole range, and the first recommendation was collected 5 hours in. No notice. */
    [Fact]
    public void AQuietStart_RaisesNoNotice()
    {
        Assert.Null(BannerFor(At(-20), [At(0, 5), At(2)]));
    }

    /* A full grid left out recommendations and not hours, so the note names the limit (#13802), after a data-start notice where there
       is one. One row fewer leaves the banner alone. */
    [Fact]
    public void AFullGrid_NamesItsLimit_AndOneRowFewerLeavesTheBanner()
    {
        const int cap = ViewerDataService.PlanCorrectionsRowCap;
        StaTestThread.Run(() =>
        {
            var banner = new TextBlock { Visibility = Visibility.Collapsed };
            Assert.False(PlanCorrectionGridLimit.Show(banner, cap - 1, cap));
            Assert.Equal(Visibility.Collapsed, banner.Visibility);
            Assert.True(PlanCorrectionGridLimit.Show(banner, cap, cap));
            Assert.Equal((Visibility.Visible, PlanCorrectionGridLimit.Text(cap)), (banner.Visibility, banner.Text));

            const string since = "Showing since 2026-09-04 00:00:00";
            banner.Text = since;
            PlanCorrectionGridLimit.Show(banner, cap, cap);
            Assert.StartsWith(since, banner.Text, StringComparison.Ordinal);
            Assert.EndsWith(PlanCorrectionGridLimit.Text(cap), banner.Text, StringComparison.Ordinal);
        });
    }

    /* WPF objects require STA; same shape as ViewerLongQueriesDataStartTests. */
}
