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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;
using ViewerHealthRow = PerformanceMonitor.Darling.Viewer.CollectorHealthRow;

namespace Darling.Tests;

/// <summary>
/// #12027: the Viewer's per-server Collection Health tab marks the four writer-only collectors of a PostgreSQL read replica as not collected, with
/// the replica sentence, whatever they logged inside the window. A writer, and a role no connect has reported, keep their logged band.
/// #12033: the PostgreSQL panels of those collectors read their stored rows whatever the role says (a failover moves it), and say the replica
/// sentence only when a panel has no rows.
/// </summary>
[Collection("viewer-time-statics")]
public sealed class ViewerReplicaGateTests
{
    private static readonly string[] WriterOnly = { "pg_autovacuum_stats", "pg_index_bloat", "pg_index_usage_stats", "pg_table_bloat_stats" };

    private static ViewerHealthRow[] Rows() => WriterOnly.Append("pg_database_stats")
        .Select(n => new ViewerHealthRow { CollectorName = n, TotalRuns = 20, SuccessCount = 20, ErrorCount = 0, LastRunTime = DateTime.UtcNow.AddMinutes(-5) })
        .ToArray();

    private static ViewerHealthRow[] Gate(bool? inRecovery)
    {
        var rows = Rows();
        ViewerServerTab.ApplyEngineGate(
            rows.ToList(), "pg-failover", CollectorEngineCapability.UnknownEngineEdition, MonitoredEngineKind.Postgres, AwsRdsKind.None, null, 0, 17, inRecovery);
        return rows;
    }

    [Fact]
    public void AReplicasWriterOnlyRows_SayNotCollectedWithTheReplicaSentence_AndAWriterOrAnUnreportedRoleKeepsTheLoggedBand()
    {
        var replica = Gate(true);
        foreach (var row in replica.Where(r => WriterOnly.Contains(r.CollectorName)))
        {
            Assert.True(row.EngineGated);
            Assert.Equal("not_collected", row.DisplayStatus);
            Assert.Equal(
                CollectorEngineCapability.NotCollectedMessage("pg-failover", CollectorEngineCapability.UnknownEngineEdition, MonitoredEngineKind.Postgres, row.CollectorName, AwsRdsKind.None, null, 0, 17, true),
                row.EngineNotCollectedMessage);
            Assert.Contains("read replica", row.NoteFormatted, StringComparison.Ordinal);
        }

        Assert.False(replica.Single(r => r.CollectorName == "pg_database_stats").EngineGated);

        foreach (var role in new bool?[] { false, null })
        {
            Assert.All(Gate(role), row => Assert.False(row.EngineGated));
        }
    }

    /// <summary>
    /// #12033: the PostgreSQL Overview grid says a read replica's writer-only collectors are a permanent gap, not "No runs in this window" as a fault.
    /// A writer and a role no connect has reported keep the fault row.
    /// </summary>
    [Fact]
    public void ThePostgresOverviewGrid_ReadsAReplicasWriterOnlyCollectorsAsAPermanentGap_AndAWriterOrAnUnreportedRoleAsAFault()
    {
        var server = new DarlingServer(7, "pg-failover", "pg-failover", true, null, engineKind: MonitoredEngineKind.Postgres, postgresMajorVersion: 17);
        var collectors = ViewerPostgresTabs.PostgresCollectors().Where(c => WriterOnly.Contains(c.Name)).ToList();
        Assert.Equal(WriterOnly.Length, collectors.Count);

        var replica = ViewerDataService.BuildPostgresCollectorHealth(server, collectors, Array.Empty<ViewerDataService.PostgresCollectorLogFacts>(), null, true);
        Assert.All(replica, row =>
        {
            Assert.True(row.IsPermanentGap);
            Assert.False(row.IsFault);
            Assert.Equal(
                CollectorEngineCapability.NotCollectedMessage("pg-failover", CollectorEngineCapability.UnknownEngineEdition, MonitoredEngineKind.Postgres, row.Collector, AwsRdsKind.None, null, 0, 0, true),
                row.Explanation);
        });

        foreach (var role in new bool?[] { false, null })
        {
            var rows = ViewerDataService.BuildPostgresCollectorHealth(server, collectors, Array.Empty<ViewerDataService.PostgresCollectorLogFacts>(), null, role);
            Assert.All(rows, row =>
            {
                Assert.False(row.IsPermanentGap);
                Assert.True(row.IsFault);
            });
        }
    }

    private static readonly DarlingServer PostgresServer =
        new(7, "pg-failover", "pg-failover", true, null, engineKind: MonitoredEngineKind.Postgres, postgresMajorVersion: 17);

    /// <summary>The words the Viewer's panels give a collector the role alone gates off, built by the product's own function.</summary>
    private static string ReplicaSentence(string collector) =>
        CollectorEngineCapability.NotCollectedMessage(
            "pg-failover", CollectorEngineCapability.UnknownEngineEdition, MonitoredEngineKind.Postgres, collector, AwsRdsKind.None, null, 0, 0, true)!;

    private static DarlingPgTableBloatReader.PgTableBloatRow BloatRow() =>
        new("appdb", "public", "widget", DateTime.UtcNow, 1_000_000_000L, 122_070L, 0L, 0L, 1000L, 0L, 0L, DateTime.UtcNow.AddHours(-2), 100d, 100L, 100,
            3_145_728L, 50.00m, false, 8, false, 1_000_000_000L, 3_145_728L, DateTime.UtcNow.AddDays(-1), 2);

    private static DarlingPgIndexUsageReader.PgIndexUsageRow IndexRow() =>
        new("appdb", "public", "widget", "widget_ix", DateTime.UtcNow, 0L, 0L, 0L, 0L, 0L, 5000L, 1_000_000L, 20_000_000L, false, false, true, true, false,
            false, false, false, "btree", 1, "CREATE INDEX widget_ix ON public.widget USING btree (grp)", null, null, DateTime.UtcNow.AddDays(-1), 2, false);

    private sealed record StoragePanels(string TableNote, int TableRows, string IndexNote, int IndexRows);

    /// <summary>
    /// Loads the real Storage tab of a PostgreSQL server whose stored role is <paramref name="inRecovery"/>, with the two reads handing back one stored row
    /// each (or none), and reads what the two panels show. The store behind the data service is a socket path nothing is at, so every read the test does
    /// not seam fails at once.
    /// </summary>
    private static StoragePanels LoadStorage(bool? inRecovery, bool withRows)
    {
        StoragePanels? panels = null;
        StaTestThread.Run(async () =>
        {
            var app = System.Windows.Application.Current ?? new System.Windows.Application { ShutdownMode = System.Windows.ShutdownMode.OnExplicitShutdown };
            System.Windows.ResourceDictionary? added = null;
            if (!app.Resources.Contains("NumericCell"))
            {
                added = new System.Windows.ResourceDictionary
                {
                    Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml"),
                };
                app.Resources.MergedDictionaries.Add(added);
            }

            try
            {
                var tab = new ViewerServerTab(
                    new ViewerDataService("Host=/no-such-socket-dir;Port=5432;Database=darling;Username=darling;Timeout=5"), PostgresServer);
                tab.SlowLoadSink = _ => { };
                tab.PostgresRoleReadOverride = () => Task.FromResult(inRecovery);
                tab.PgStorageReadsOverride = new ViewerServerTab.PgStorageTabReads(
                    (_, _, _) => Task.FromResult(withRows ? new List<DarlingPgTableBloatReader.PgTableBloatRow> { BloatRow() } : new List<DarlingPgTableBloatReader.PgTableBloatRow>()),
                    (_, _, _) => Task.FromResult(withRows ? new List<DarlingPgIndexUsageReader.PgIndexUsageRow> { IndexRow() } : new List<DarlingPgIndexUsageReader.PgIndexUsageRow>()));
                var window = new System.Windows.Window { Content = tab, Width = 1600, Height = 900 };
                StaTestThread.ShowOffScreen(window);
                try
                {
                    await tab.LoadInnerTabAsync(ViewerServerTab.PgStorageInnerTabIndex, new ViewerLoadTimer(0));
                    panels = new StoragePanels((System.Windows.Automation.AutomationProperties.GetHelpText(tab.PgTableBloatNote) is { Length: > 0 } bloat ? bloat : tab.PgTableBloatNote.Text), tab.PgTableBloatGrid.Items.Count, (System.Windows.Automation.AutomationProperties.GetHelpText(tab.PgIndexUsageNote) is { Length: > 0 } usage ? usage : tab.PgIndexUsageNote.Text), tab.PgIndexUsageGrid.Items.Count);
                }
                finally
                {
                    window.Close();
                }
            }
            finally
            {
                if (added is not null)
                {
                    app.Resources.MergedDictionaries.Remove(added);
                }
            }
        });

        Assert.NotNull(panels);
        return panels;
    }

    /// <summary>
    /// #12033: a role flips on a failover, so a role gate never hides stored rows. A replica's Table Bloat and Index Usage panels show the rows stored while
    /// it was a writer and no replica note, and say the replica sentence only when nothing is stored. A writer and a role no connect has reported keep
    /// their own empty sentence.
    /// </summary>
    [Fact]
    public void AReplicasTableBloatAndIndexUsagePanels_ShowStoredRowsWithNoReplicaNote_AndTheReplicaNoteOnlyWhenNothingIsStored()
    {
        var tableReplica = ReplicaSentence("pg_table_bloat_stats");
        var indexReplica = ReplicaSentence("pg_index_usage_stats");

        var stored = LoadStorage(true, withRows: true);
        Assert.Equal(1, stored.TableRows);
        Assert.Equal(1, stored.IndexRows);
        Assert.NotEqual(tableReplica, stored.TableNote);
        Assert.NotEqual(indexReplica, stored.IndexNote);
        Assert.DoesNotContain(tableReplica, stored.TableNote, StringComparison.Ordinal);
        Assert.DoesNotContain(indexReplica, stored.IndexNote, StringComparison.Ordinal);

        var empty = LoadStorage(true, withRows: false);
        Assert.Equal(0, empty.TableRows);
        Assert.Equal(0, empty.IndexRows);
        Assert.Equal(tableReplica, empty.TableNote);
        Assert.Equal(indexReplica, empty.IndexNote);

        foreach (var role in new bool?[] { false, null })
        {
            var other = LoadStorage(role, withRows: false);
            /* #12943: the store here is unreachable, so the note is not the healthy one; it is still not the replica sentence. */
            Assert.NotEqual(tableReplica, other.TableNote);
            Assert.NotEqual(indexReplica, other.IndexNote);
        }
    }

    /// <summary>
    /// #12033: the decision every writer-only panel takes its note from (Table Bloat, Index Usage, Index Bloat, Autovacuum). An engine or version gap
    /// is permanent and always speaks. The replica sentence speaks only when the panel stores no rows, counting the rows an Autovacuum panel lists as
    /// cleared. The Index Bloat panel has no read seam, so this is the test of its note; the Autovacuum panel's note is this decision handed to
    /// <see cref="ViewerServerTab.EmptyNoteParts"/>.
    /// </summary>
    [Fact]
    public void TheWriterOnlyPanelGap_NeverHidesStoredRows_AndAnEngineGapAlwaysSpeaks()
    {
        foreach (var collector in WriterOnly)
        {
            var replica = ReplicaSentence(collector);
            const string Engine = "an engine or version gap";

            Assert.Equal(replica, ViewerServerTab.PanelGap(null, replica, 0));
            Assert.Null(ViewerServerTab.PanelGap(null, replica, 3));
            Assert.Null(ViewerServerTab.PanelGap(null, null, 0));
            Assert.Equal(Engine, ViewerServerTab.PanelGap(Engine, replica, 0));
            Assert.Equal(Engine, ViewerServerTab.PanelGap(Engine, replica, 3));
        }

        /* The Autovacuum panel: current rows, and rows that cleared earlier in the window, are both stored rows. */
        var sentence = ReplicaSentence("pg_autovacuum_stats");
        var withRows = ViewerServerTab.EmptyNoteParts(ViewerServerTab.PanelGap(null, sentence, 2), false, 2, "short", "full");
        Assert.DoesNotContain(sentence, withRows.Text, StringComparison.Ordinal);

        var clearedOnly = ViewerServerTab.EmptyNoteParts(
            ViewerServerTab.PanelGap(null, sentence, 0 + 2), false, 0, "short", "full", ViewerServerTab.ClearedRows.Autovacuum(2));
        Assert.DoesNotContain(sentence, clearedOnly.Text, StringComparison.Ordinal);

        var none = ViewerServerTab.EmptyNoteParts(ViewerServerTab.PanelGap(null, sentence, 0), false, 0, "short", "full");
        Assert.Equal(sentence, none.Text);
    }
}
