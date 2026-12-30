using System;
using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;
namespace Darling.Tests;

/// <summary>
/// #5644 W13: Collection Health said a persistent zero "needs a look" for a trace-flag list with none enabled and for a
/// running-job snapshot with no job running, sources whose zero is the normal answer. They now get their own sentence, and
/// the set that earns it is pinned against the catalog.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class ZeroIsNormalCollectorTests
{
    private static CollectorHealth Zero(string collector, long notes = 0, long errors = 0) => new()
    {
        CollectorName = collector,
        TotalRuns = 400,
        SuccessCount = 400 - errors,
        ErrorCount = errors,
        RowsStored = 0,
        NoteCount = notes,
        LastSuccessTime = DateTime.UtcNow.AddMinutes(-1),
        LastRunTime = DateTime.UtcNow.AddMinutes(-1),
    };

    [Theory]
    [InlineData("trace_flags")]
    [InlineData("running_jobs")]
    public void AZeroFromASourceThatIsEmptyByDefault_IsNotSentToALook(string collector)
    {
        var finding = Zero(collector).OutputFinding;

        Assert.NotNull(finding);
        Assert.Contains("normal answer", finding, StringComparison.Ordinal);
        Assert.Contains("needs no action", finding, StringComparison.Ordinal);
        Assert.DoesNotContain("needs a look", finding, StringComparison.Ordinal);
        /* It is not an event capture, so the event sentence's claim is not made of it. */
        Assert.DoesNotContain("only when an event occurs", finding, StringComparison.Ordinal);
    }

    [Fact]
    public void ASnapshotCollectorNotOnTheList_StillNeedsALook()
    {
        /* The positive control for the test above: the same row shape on a collector whose zero is not a normal answer. */
        var finding = Zero("database_scoped_config").OutputFinding;

        Assert.NotNull(finding);
        Assert.Contains("needs a look", finding, StringComparison.Ordinal);
        Assert.DoesNotContain("normal answer", finding, StringComparison.Ordinal);
    }

    [Fact]
    public void ANoteOrAFault_KeepsItsOwnSentence_OverTheNormalZero()
    {
        var noted = Zero("trace_flags", notes: 3).OutputFinding;
        Assert.NotNull(noted);
        Assert.DoesNotContain("normal answer", noted, StringComparison.Ordinal);
        Assert.Contains("recorded a note", noted, StringComparison.Ordinal);

        var faulted = Zero("running_jobs", errors: 5).OutputFinding;
        Assert.NotNull(faulted);
        Assert.DoesNotContain("normal answer", faulted, StringComparison.Ordinal);
        Assert.Contains("UNABLE to read", faulted, StringComparison.Ordinal);
    }

    [Fact]
    public void TheZeroIsNormalSet_IsReal_AndDisjointFromTheEventSet()
    {
        var catalog = new HashSet<string>(CollectorCatalog.All.Select(c => c.Name), StringComparer.OrdinalIgnoreCase);
        var set = CollectorHealthClassifier.ZeroIsNormalCollectorNamesForPinning;

        Assert.NotEmpty(set);
        foreach (var name in set)
        {
            Assert.Contains(name, catalog);
            Assert.True(CollectorHealthClassifier.IsZeroNormalCollector(name), name);
            /* The event sentence is checked first and says something else, so an overlap would never reach this one. */
            Assert.False(CollectorHealthClassifier.IsEventCollector(name), name);
        }

        /* #12396: the empty-without-feature list is real too, is not on the zero-is-normal list (a stopped-producing read stays judged), and is no event capture. */
        Assert.NotEmpty(CollectorHealthClassifier.EmptyWithoutFeatureCollectorNamesForPinning);
        foreach (var name in CollectorHealthClassifier.EmptyWithoutFeatureCollectorNamesForPinning)
        {
            Assert.Contains(name, catalog);
            Assert.True(CollectorHealthClassifier.IsEmptyWithoutFeatureCollector(name), name);
            Assert.True(CollectorHealthClassifier.IsZeroAnswerNormal(name), name);
            Assert.False(CollectorHealthClassifier.IsZeroNormalCollector(name), name);
            Assert.False(CollectorHealthClassifier.IsEventCollector(name), name);
            Assert.True(CollectorHealthClassifier.CanProduceThenStop(name), name);
        }

        foreach (var described in new[] { "trace_flags", "running_jobs", "pg_subscription_stats" })
        {
            Assert.True(CollectorHealthClassifier.IsZeroNormalCollector(described), described);
        }

        Assert.False(CollectorHealthClassifier.IsZeroNormalCollector("wait_stats"));
        Assert.False(CollectorHealthClassifier.IsZeroNormalCollector(null));
    }

    [Fact]
    public void AQuietPgSlruStatsTarget_LoggingZeroRowRunsBetweenRows_DoesNotReadAsAProducedThenStoppedCollector()
    {
        /* #12302: a cache's row is stored on change, so a quiet target logs about 71 successful zero-row five-minute runs between rows. */
        var now = new DateTime(2026, 9, 18, 12, 0, 0, DateTimeKind.Utc);

        Assert.False(CollectorHealthClassifier.ProducedThenStopped("pg_slru_stats", 71, now.AddHours(-6), now, 5));
        Assert.False(CollectorHealthClassifier.CanProduceThenStop("pg_slru_stats"));
    }

    /// <summary>#13259: a source that has a row only when something happened is quiet after a productive run, not stopped.</summary>
    [Theory]
    [InlineData("pg_schema_changes", 60)]
    [InlineData("pg_patroni_history", 5)]
    [InlineData("pg_cron_job_runs", 5)]
    [InlineData("agent_permission_snapshots", 60)]
    [InlineData("agent_activity", 5)]
    [InlineData("ssrs_execution_log", 15)]
    public void AQuietDayAfterAProductiveRun_IsNotAStop(string collector, int frequencyMinutes)
    {
        var now = new DateTime(2026, 9, 18, 12, 0, 0, DateTimeKind.Utc);

        Assert.False(CollectorHealthClassifier.ProducedThenStopped(collector, 24 * 60 / frequencyMinutes, now.AddDays(-1), now, frequencyMinutes));
    }
}
