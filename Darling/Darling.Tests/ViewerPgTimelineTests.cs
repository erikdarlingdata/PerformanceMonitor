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
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Media;
using System.Windows.Shapes;

using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>The Viewer's PostgreSQL Timeline tab (#12805): the model's rules and the view filled from fake reads.</summary>
[Collection("application-theme")]
public class ViewerPgTimelineTests
{
    private static readonly DateTime Start = new(2026, 6, 1, 0, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime End = Start.AddDays(1);

    private static PgTimelineModel.Read<T> None<T>(string? status = null) => new([], status);

    private static DarlingPgLogEventReader.PgLogEventRow LogRow(int hour) =>
        new(Start.AddHours(hour), "error", "ERROR", null, null, null, null, null, "m", null, null, 1,
            new(null, null, null, null, null, null, null, null, null, null, null, null, null));

    [Fact]
    public void Model_KeepsEachReadsSentence_AndSaysWhatIsQuietOrCapped()
    {
        var model = PgTimelineModel.Build(new(
            None<DarlingPgTrendReader.PgWaitLoadBucket>("wait load could not be read: boom"),
            None<DarlingPgCpuUtilizationReader.CpuSample>(),
            new([new(Start.AddHours(1), 1, 0, 5, 0, 0, CounterReset: true, 1)]),
            new([new(Start.AddHours(2), 3, 1, 1, false, Restart: true, 1)]),
            new([], Truncated: true),
            new([], Truncated: true),
            new([], Truncated: true),
            new([
                new("app", "table", "public", "orders", null, "altered", null, null, Start.AddHours(5)),
                new("app", "index", "public", "orders_pkey", "public.orders", "size_jump", null, null, Start.AddHours(4)),
            ], Truncated: true),
            new([LogRow(3) with { Family = "lock_wait" }], Truncated: true),
            None<DarlingPgLogEventReader.PgLogEventRow>(),
            None<DarlingPgInstanceEventsReader.PgInstanceEventRow>("Not collected in this window."),
            None<ViewerAlertRow>()), Start, End);

        var strips = model.Strips.ToDictionary(s => s.Key);
        Assert.Equal("wait load could not be read: boom", strips["waits"].Note);
        Assert.Equal("No instance CPU in this window.", strips["cpu"].Note);
        Assert.Null(strips["tps"].Note);

        var rows = model.Rows.ToDictionary(r => r.Key);
        Assert.Equal("None logged in this window.", rows["autovacuum"].Note);
        Assert.Equal("None reported in this window.", rows["deadlocks"].Note);
        Assert.Equal("Not collected in this window.", rows["events"].Note);
        Assert.Equal("newest 50 shown", rows["logs"].CapNote);
        Assert.Contains("Lock wait", Assert.Single(rows["logs"].Marks).Text, StringComparison.Ordinal);
        Assert.Equal(new[] { "Size jump index public.orders_pkey on public.orders", "Altered table public.orders" }, rows["schema"].Marks.Select(m => m.Text));
        Assert.Contains("50", rows["schema"].CapNote);
        Assert.Contains("50", rows["blocking"].CapNote);
        Assert.Contains("25", rows["deadlocks"].CapNote);
        Assert.Contains("100", rows["config"].CapNote);
        Assert.Equal(new[] { "Stats reset or crash restart", "Postmaster restart" }, rows["restarts"].Marks.Select(m => m.Text));
    }

    /// <summary>#13957: only a sampled read is called sampled. A measured or failed one is not.</summary>
    [Fact]
    public void Model_TheWaitStripIsCalledSampled_OnlyWhenASamplerFedIt()
    {
        string Title(bool sampled) => PgTimelineModel.Build(new(
            new([], Sampled: sampled), None<DarlingPgCpuUtilizationReader.CpuSample>(), None<DarlingPgTrendReader.PgServerTrendPoint>(),
            None<DarlingPgWriteStatsReader.PgCheckpointTrendPoint>(), None<DarlingPgBlockingReader.PgBlockingChainRow>(),
            None<DarlingPgDeadlockReader.PgDeadlockRow>(), None<DarlingPgServerConfigReader.PgConfigChangeRow>(),
            None<DarlingPgSchemaChangesReader.PgSchemaChangeRow>(), None<DarlingPgLogEventReader.PgLogEventRow>(),
            None<DarlingPgLogEventReader.PgLogEventRow>(), None<DarlingPgInstanceEventsReader.PgInstanceEventRow>(),
            None<ViewerAlertRow>()), Start, End).Strips[0].Title;

        Assert.Equal("Sampled wait load by class", Title(true));
        Assert.Equal("Wait load by class", Title(false));
    }

    /// <summary>#13296: a class with no wait in a watched bucket reads 0 there, and only a server that made restart points gets a line for them.</summary>
    [Fact]
    public void Model_AQuietBucketReadsZero_AndAStandbyGetsItsRestartPoints()
    {
        DarlingPgTrendReader.PgWaitLoadBucket Load(int hour, double? total, params DarlingPgTrendReader.PgWaitLoadClass[] classes) =>
            new(Start.AddHours(hour), 1, 60, 0, total, [.. classes]);
        PgTimelineModel.Model Build(long restartpoints) => PgTimelineModel.Build(new(
            new([Load(1, 5, new("IO", 1, 4, 4), new("Lock", 1, 1, 1)), Load(2, 4, new DarlingPgTrendReader.PgWaitLoadClass("IO", 1, 4, 4)), Load(3, null)]),
            None<DarlingPgCpuUtilizationReader.CpuSample>(),
            None<DarlingPgTrendReader.PgServerTrendPoint>(),
            new([new(Start.AddHours(1), 0, 0, 1, false, false, 1, restartpoints)]),
            None<DarlingPgBlockingReader.PgBlockingChainRow>(),
            None<DarlingPgDeadlockReader.PgDeadlockRow>(),
            None<DarlingPgServerConfigReader.PgConfigChangeRow>(),
            new([]),
            None<DarlingPgLogEventReader.PgLogEventRow>(),
            None<DarlingPgLogEventReader.PgLogEventRow>(),
            None<DarlingPgInstanceEventsReader.PgInstanceEventRow>(),
            None<ViewerAlertRow>()), Start, End);

        var standby = Build(2).Strips.ToDictionary(s => s.Key);
        Assert.Equal(new[] { 1.0, 0.0 }, standby["waits"].Series.Single(s => s.Label == "Lock").Points.Select(p => p.Value));
        Assert.Equal(2.0, Assert.Single(standby["checkpoints"].Series.Single(s => s.Label == "Restart points").Points).Value);
        Assert.Equal(2, Build(0).Strips.Single(s => s.Key == "checkpoints").Series.Count);
    }

    /// <summary>#13399: a quiet server trend cannot say "none", and a cloud restart is a mark.</summary>
    [Fact]
    public void Model_RestartsClaimNoneOnlyFromAReadThatSeesThem()
    {
        PgTimelineModel.Row Restarts(PgTimelineModel.Read<DarlingPgInstanceEventsReader.PgInstanceEventRow> events) => PgTimelineModel.Build(new(
            None<DarlingPgTrendReader.PgWaitLoadBucket>(), None<DarlingPgCpuUtilizationReader.CpuSample>(),
            new([new(Start.AddHours(1), 1, 0, 5, 0, 0, CounterReset: false, 1)]),
            None<DarlingPgWriteStatsReader.PgCheckpointTrendPoint>("Checkpoints were not read."),
            None<DarlingPgBlockingReader.PgBlockingChainRow>(), None<DarlingPgDeadlockReader.PgDeadlockRow>(),
            None<DarlingPgServerConfigReader.PgConfigChangeRow>(), new([]),
            None<DarlingPgLogEventReader.PgLogEventRow>(), None<DarlingPgLogEventReader.PgLogEventRow>(),
            events, None<ViewerAlertRow>()), Start, End).Rows.Single(r => r.Key == "restarts");

        Assert.Equal("Checkpoints were not read.", Restarts(new([], "Not collected.")).Note);
        Assert.Equal("Checkpoints were not read.", Restarts(new([])).Note);
        Assert.Equal("Checkpoints were not read.", Restarts(new([new(Start.AddHours(3), "db-instance", "db1", "low_storage", "low storage", "m")])).Note);
        Assert.Equal(Start.AddHours(2), Assert.Single(Restarts(new([
            new(Start.AddHours(2), "db-instance", "db1", "failover", "failover", "m"),
            new(Start.AddHours(3), "db-instance", "db1", "low_storage", "low storage", "m")])).Marks).TimeUtc);
    }

    [Fact]
    public void View_DrawsFromFakeReads_AndAFailedReadCostsOnlyItsOwnPlace() => StaTestThread.Run(async () =>
    {
        var view = new PgTimelineView();
        await view.LoadTimelineAsync(new PgTimelineView.Source(
            () => throw new InvalidOperationException("boom"),
            () => Task.FromResult(new PgTimelineModel.Read<DarlingPgCpuUtilizationReader.CpuSample>(
                [new(Start.AddHours(1), 40, null, null, null, null)])),
            () => Task.FromResult(None<DarlingPgTrendReader.PgServerTrendPoint>()),
            () => Task.FromResult(None<DarlingPgWriteStatsReader.PgCheckpointTrendPoint>()),
            () => Task.FromResult(None<DarlingPgBlockingReader.PgBlockingChainRow>()),
            () => Task.FromResult(None<DarlingPgDeadlockReader.PgDeadlockRow>()),
            () => Task.FromResult(None<DarlingPgServerConfigReader.PgConfigChangeRow>()),
            () => Task.FromResult(None<DarlingPgSchemaChangesReader.PgSchemaChangeRow>()),
            () => Task.FromResult(new PgTimelineModel.Read<DarlingPgLogEventReader.PgLogEventRow>([LogRow(2), LogRow(3)])),
            () => Task.FromResult(None<DarlingPgLogEventReader.PgLogEventRow>()),
            () => Task.FromResult(None<DarlingPgInstanceEventsReader.PgInstanceEventRow>()),
            () => Task.FromResult(None<ViewerAlertRow>())), Start, End);

        var all = Descendants(view).ToList();
        var texts = all.OfType<TextBlock>().Select(t => t.Text).ToList();
        Assert.Contains("wait load could not be read: boom", texts);
        Assert.Contains("None logged in this window.", texts);
        Assert.Single(all.OfType<ScottPlot.WPF.WpfPlot>());
        Assert.Equal(2, all.OfType<Canvas>().SelectMany(c => c.Children.OfType<Rectangle>()).Count());
    });

    /// <summary>#13725: a series name is read as text, so it does not take its line's color, which is too pale on a light theme.</summary>
    [Fact]
    public void ASeriesName_IsNotInItsLinesColor_WhichAMarkBesideItHas() => StaTestThread.Run(async () =>
    {
        var view = new PgTimelineView();
        await view.LoadTimelineAsync(new PgTimelineView.Source(
            () => Task.FromResult(new PgTimelineModel.Read<DarlingPgTrendReader.PgWaitLoadBucket>(
                [new(Start.AddHours(1), 1, 60, 0, 30, [new("IO", 1, 20, 20), new("Lock", 1, 10, 10)])])),
            () => Task.FromResult(None<DarlingPgCpuUtilizationReader.CpuSample>()),
            () => Task.FromResult(None<DarlingPgTrendReader.PgServerTrendPoint>()),
            () => Task.FromResult(None<DarlingPgWriteStatsReader.PgCheckpointTrendPoint>()),
            () => Task.FromResult(None<DarlingPgBlockingReader.PgBlockingChainRow>()),
            () => Task.FromResult(None<DarlingPgDeadlockReader.PgDeadlockRow>()),
            () => Task.FromResult(None<DarlingPgServerConfigReader.PgConfigChangeRow>()),
            () => Task.FromResult(None<DarlingPgSchemaChangesReader.PgSchemaChangeRow>()),
            () => Task.FromResult(None<DarlingPgLogEventReader.PgLogEventRow>()),
            () => Task.FromResult(None<DarlingPgLogEventReader.PgLogEventRow>()),
            () => Task.FromResult(None<DarlingPgInstanceEventsReader.PgInstanceEventRow>()),
            () => Task.FromResult(None<ViewerAlertRow>())), Start, End);

        var marks = new List<Color>();
        foreach (var name in new[] { "IO", "Lock" })
        {
            var label = Assert.Single(Descendants(view).OfType<TextBlock>(), t => t.Text == name);
            var row = (Panel)label.Parent;
            var mark = Assert.IsType<Border>(row.Children[row.Children.IndexOf(label) - 1]);
            marks.Add(((SolidColorBrush)mark.Background).Color);
            Assert.NotEqual(marks[^1], (label.Foreground as SolidColorBrush)?.Color);
        }

        Assert.NotEqual(marks[0], marks[1]);
    });

    [Fact]
    public void ADragOnAStrip_BecomesTheRangeUnderIt()
    {
        /* 62 px of gutter on the left and 14 on the right leave 1000 px of plot. */
        var range = PgTimelineView.RangeAt(812, 312, 1076, Start, Start.AddHours(4));
        Assert.Equal((Start.AddHours(1), Start.AddHours(3)), range);
        Assert.Null(PgTimelineView.RangeAt(300, 301, 1076, Start, Start.AddHours(4)));
    }

    private static IEnumerable<DependencyObject> Descendants(DependencyObject root)
    {
        foreach (var child in LogicalTreeHelper.GetChildren(root).OfType<DependencyObject>())
        {
            yield return child;
            foreach (var grandchild in Descendants(child))
            {
                yield return grandchild;
            }
        }
    }
}
