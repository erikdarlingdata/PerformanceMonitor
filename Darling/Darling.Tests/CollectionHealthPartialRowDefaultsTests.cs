using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;
using PerformanceMonitor.Darling.Storage;

namespace Darling.Tests;

/// <summary>
/// #5748: a get_collection_health partial row leaves out every key whose value is null, false or 0, so the worst case
/// (every collector needing a look) stays under the default MCP response budget as collectors are added. The identity
/// keys collector, status, partial_detail, total_runs and errors always stay. A missing key therefore means null, false
/// or 0, and full_detail=true returns every field. Darling's twin of Lite's CollectionHealthPartialRowDefaultsTests.
/// </summary>
public class CollectionHealthPartialRowDefaultsTests
{
    private const int ErrorPreview = 500;
    private const int FindingPreview = 200;
    private static readonly string[] IdentityKeys = { "collector", "status", "partial_detail", "total_runs", "errors" };

    private static Dictionary<string, object?> Partial(CollectorHealth row, CollectorRunTimeReading? runTime = null) =>
        DarlingMcpDataTools.PartialCollectionHealthRow(row, runTime, ErrorPreview, FindingPreview);

    [Fact]
    public void APartialRowWithEveryValueAtItsDefaultCarriesOnlyTheIdentityKeys()
    {
        var keys = Partial(new CollectorHealth { CollectorName = "wait_stats" }).Keys;

        Assert.Equal(IdentityKeys.OrderBy(k => k, StringComparer.Ordinal), keys.OrderBy(k => k, StringComparer.Ordinal));

        /* The identity keys stay even at 0, and the serialized row has no null, false or 0 key beyond them. */
        var json = JsonSerializer.Serialize(Partial(new CollectorHealth { CollectorName = "wait_stats" }), McpHelpers.JsonOptions);
        Assert.Contains("\"total_runs\":0", json, StringComparison.Ordinal);
        Assert.Contains("\"errors\":0", json, StringComparison.Ordinal);
        Assert.DoesNotContain("null", json, StringComparison.Ordinal);
        Assert.DoesNotContain("false", json, StringComparison.Ordinal);
    }

    [Fact]
    public void ARowWithAValueSetCarriesThatKey()
    {
        var at = new DateTime(2026, 10, 13, 8, 0, 0, DateTimeKind.Utc);
        var cases = new (string Key, Action<CollectorHealth> Set)[]
        {
            ("session_missing", r => r.SessionMissingCount = 2),
            ("abandoned", r => r.AbandonedCount = 1),
            ("rows_stored", r => r.RowsStored = 439),
            ("last_success", r => r.LastSuccessTime = at),
            ("last_error", r => r.LastError = "Login failed for user 'darling_monitor'."),
            ("last_error_at", r => r.LastErrorTime = at),
            ("last_denied_at", r => r.LastDeniedTime = at),
        };

        foreach (var (key, set) in cases)
        {
            var row = new CollectorHealth { CollectorName = "wait_stats" };
            set(row);
            var partial = Partial(row);
            Assert.True(partial.ContainsKey(key), $"{key} has a value, so the partial row must carry it.");
            foreach (var identity in IdentityKeys)
                Assert.True(partial.ContainsKey(identity), $"{identity} is an identity key and must stay.");
        }
    }

    /// <summary>
    /// A partial row writes its times to the whole second, in the round-trip form with its kind suffix and without the seven
    /// fraction digits: on the worst case, where every collector is a partial row with two or three times, the fractions cost about
    /// 800 B of the response budget and say nothing a health read needs. full_detail=true keeps the full precision.
    /// </summary>
    [Fact]
    public void APartialRowWritesItsTimesToTheWholeSecond()
    {
        var at = new DateTime(2026, 10, 13, 8, 0, 5, DateTimeKind.Utc).AddTicks(1_234_567);
        var local = DateTime.SpecifyKind(at, DateTimeKind.Unspecified);
        var row = Partial(new CollectorHealth { CollectorName = "wait_stats", LastSuccessTime = at, LastErrorTime = local, LastDeniedTime = at });

        Assert.Equal("2026-10-13T08:00:05Z", row["last_success"]);
        Assert.Equal("2026-10-13T08:00:05Z", row["last_error_at"]); /* #11487: a stored (Unspecified) time prints with the Z too */
        Assert.Equal("2026-10-13T08:00:05Z", row["last_denied_at"]);
    }

    [Fact]
    public void ALongErrorCarriesTheTruncatedFlagAndAShortOneDoesNot()
    {
        var shortError = Partial(new CollectorHealth { CollectorName = "wait_stats", LastError = "boom" });
        Assert.False(shortError.ContainsKey("last_error_truncated"));

        var longError = Partial(new CollectorHealth { CollectorName = "wait_stats", LastError = new string('x', 600) });
        Assert.Equal(true, longError["last_error_truncated"]);
    }

    [Fact]
    public void ADenialNotClearedByALaterSuccessCarriesDeniedSinceLastSuccess()
    {
        var at = new DateTime(2026, 10, 13, 8, 0, 0, DateTimeKind.Utc);
        var denied = new CollectorHealth { CollectorName = "wait_stats", PermissionDeniedCount = 1, LastDeniedTime = at };
        Assert.True(denied.DeniedSinceLastSuccess);
        Assert.Equal(true, Partial(denied)["denied_since_last_success"]);

        var cleared = new CollectorHealth { CollectorName = "wait_stats", PermissionDeniedCount = 1, LastDeniedTime = at, LastSuccessTime = at.AddMinutes(5) };
        Assert.False(cleared.DeniedSinceLastSuccess);
        Assert.False(Partial(cleared).ContainsKey("denied_since_last_success"));
    }

    [Fact]
    public void TheRunTimeKeysRideOnlyWithARunTimeAndTheNoteOnlyWhenADayWasSkipped()
    {
        var row = new CollectorHealth { CollectorName = "server_properties" };
        var next = new DateTime(2026, 10, 14, 3, 0, 0, DateTimeKind.Utc);

        Assert.False(Partial(row).ContainsKey("run_at"));

        var onTime = Partial(row, new CollectorRunTimeReading("03:00", next));
        Assert.Equal("03:00", onTime["run_at"]);
        Assert.True(onTime.ContainsKey("next_run_utc"));
        Assert.False(onTime.ContainsKey("run_time_note"));

        var skipped = Partial(row, new CollectorRunTimeReading("03:00", next, "a day was skipped"));
        Assert.Equal("a day was skipped", skipped["run_time_note"]);
    }

    /// <summary>A HEALTHY event collector at rest: fresh successes that stored nothing, every run carrying the same note.
    /// <paramref name="latestRunNote"/> is the newest run's own note, null when that run left none.</summary>
    private static CollectorHealth RestingEventCollector(string? lastNote, long noteCount, string? latestRunNote) => new()
    {
        CollectorName = "pg_instance_events",
        TotalRuns = 12,
        SuccessCount = 12,
        RowsStored = 0,
        LastSuccessTime = DateTime.UtcNow.AddMinutes(-1),
        LastRunTime = DateTime.UtcNow.AddMinutes(-1),
        LastNote = lastNote,
        NoteCount = noteCount,
        LatestRunNote = latestRunNote,
    };

    /// <summary>
    /// #12153: a collector whose newest note says it never asked its source this cycle is HEALTHY with zero rows, and the compact
    /// shape has no note key. Such a row is not compact eligible and its partial row carries the note and how many runs left one.
    /// </summary>
    [Fact]
    public void ADidNotLookNoteKeepsAHealthyEventCollectorOutOfTheCompactShapeAndOnTheRow()
    {
        var quiet = RestingEventCollector(lastNote: null, noteCount: 0, latestRunNote: null);
        Assert.Equal(CollectorHealthClassifier.Healthy, quiet.HealthStatus);
        Assert.True(DarlingMcpDataTools.IsCollectionHealthCompactEligible(quiet), "the fixture's resting collector must compact before a note is added.");

        var row = RestingEventCollector(DarlingCollectorRunner.RdsEventsNotReachedNote, noteCount: 12, latestRunNote: DarlingCollectorRunner.RdsEventsNotReachedNote);
        Assert.Equal(CollectorHealthClassifier.Healthy, row.HealthStatus);
        Assert.False(DarlingMcpDataTools.IsCollectionHealthCompactEligible(row), "a did-not-look note must keep the row out of the compact shape.");

        var partial = Partial(row);
        Assert.Equal(DarlingCollectorRunner.RdsEventsNotReachedNote, partial["last_note"]);
        Assert.Equal(12L, partial["note_count"]);
    }

    /// <summary>
    /// #12153: a resting collector writes a note on most runs (a no-new-events sentence, a counters line). Neither is a did-not-look
    /// note, so the row stays compact and a partial row built from it carries no note key.
    /// </summary>
    [Fact]
    public void ARestNoteLeavesAHealthyEventCollectorCompactAndOffThePartialRow()
    {
        foreach (var note in new[] { DarlingCollectorRunner.RdsEventsEmptyNote, "gated=0 read=0" })
        {
            var row = RestingEventCollector(note, noteCount: 12, latestRunNote: note);
            Assert.Equal(CollectorHealthClassifier.Healthy, row.HealthStatus);
            Assert.True(DarlingMcpDataTools.IsCollectionHealthCompactEligible(row), $"a rest note ('{note}') must not keep a resting collector out of the compact shape.");

            var partial = Partial(row);
            Assert.False(partial.ContainsKey("last_note"));
            Assert.False(partial.ContainsKey("note_count"));
        }
    }

    /// <summary>
    /// #12153: the gate is the newest run's own note. A collector that has started looking again stores rows and leaves no note, so
    /// its newest run's note is null while LastNote still holds the older did-not-look note. It is compact and carries no note key.
    /// </summary>
    [Fact]
    public void ACollectorThatLooksAgainStaysCompactWhileTheOldDidNotLookNoteIsStillItsLastNote()
    {
        var row = RestingEventCollector(DarlingCollectorRunner.RdsEventsNotReachedNote, noteCount: 3, latestRunNote: null);
        row.RowsStored = 40;
        row.RunsWithRows = 5;

        Assert.Equal(CollectorHealthClassifier.Healthy, row.HealthStatus);
        Assert.True(DarlingMcpDataTools.IsCollectionHealthCompactEligible(row), "an old did-not-look note must not keep a collector that looks again out of the compact shape.");

        var partial = Partial(row);
        Assert.False(partial.ContainsKey("last_note"));
        Assert.False(partial.ContainsKey("note_count"));
    }

    /// <summary>
    /// #12153: the finding on a did-not-look partial row says the source was never asked. It fits the preview whole and it is not the
    /// finding the same row gets when its notes are ordinary rest notes. The run count has seven digits, the widest the finding meets.
    /// </summary>
    [Fact]
    public void TheDidNotLookPartialRowHoldsItsWholeFindingAndItDiffersFromTheRestNoteFinding()
    {
        const long Runs = 1_234_567;
        var didNotLookRow = RestingEventCollector(
            DarlingCollectorRunner.RdsEventsNotReachedNote, noteCount: Runs, latestRunNote: DarlingCollectorRunner.RdsEventsNotReachedNote);
        didNotLookRow.TotalRuns = Runs;
        didNotLookRow.SuccessCount = Runs;
        var restRow = RestingEventCollector(
            DarlingCollectorRunner.RdsEventsEmptyNote, noteCount: Runs, latestRunNote: DarlingCollectorRunner.RdsEventsEmptyNote);
        restRow.TotalRuns = Runs;
        restRow.SuccessCount = Runs;

        var didNotLook = Partial(didNotLookRow);
        var rest = Partial(restRow);

        Assert.True(didNotLook.ContainsKey("output_finding"));
        Assert.False(didNotLook.ContainsKey("output_finding_truncated"), "the did-not-look finding must fit the preview whole.");
        Assert.NotEqual(rest["output_finding"], didNotLook["output_finding"]);
    }
}
