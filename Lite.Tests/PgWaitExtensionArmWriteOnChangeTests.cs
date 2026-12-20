/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Lite.Tests.Helpers;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// The extension arm of <see cref="PgWaitSamplingCollector"/> writes a series only when its count moved (#12234).
/// Each test drives the arm with a fixture profile and carries the state the host would have saved between captures.
/// A test names a boundary when it also passes on code that writes every series every capture.
/// </summary>
public sealed class PgWaitExtensionArmWriteOnChangeTests
{
    private static readonly DateTime T0 = new(2026, 9, 18, 12, 0, 0, DateTimeKind.Utc);

    private static CollectorContext MakeContext(bool hasExtension, IReadOnlyDictionary<string, string>? state, DateTime at) =>
        new()
        {
            ServerId = 42,
            ServerName = "test-server",
            CollectionTime = at,
            Deltas = new RecordingCollectorDeltaCalculator(),
            Target = new CollectorTargetInfo
            {
                Engine = CollectorTargetEngine.PostgreSql,
                PostgresMajorVersion = 17,
                PostgresVersionNum = 170000,
                HasPgWaitSamplingExtension = hasExtension,
            },
            State = state ?? new Dictionary<string, string>(),
        };

    private static object[] Series(string type, string evt, long queryId, long count, int backends = 2) =>
        new object[] { type, evt, queryId, count, 10, backends };

    private static readonly object[] Heavy = Series("IO", "DataFileRead", 222, 40, backends: 3);
    private static readonly object[] Light = Series("Lock", "relation", 111, 10, backends: 2);
    private static readonly object[] Third = Series("LWLock", "BufferMapping", 333, 25, backends: 1);

    /// <summary>What the host has stored after a cycle: the state it loaded with the cycle's pending state upserted over it.</summary>
    private static Dictionary<string, string> Stored(IReadOnlyDictionary<string, string>? before, CollectorContext ran)
    {
        var saved = before is null ? new Dictionary<string, string>() : new Dictionary<string, string>(before);
        foreach (var (key, value) in ran.PendingState)
        {
            saved[key] = value;
        }

        return saved;
    }

    private static async Task<(List<PgWaitSamplingCollector.Row> Rows, CollectorContext Context)> ExtensionCycle(
        IReadOnlyDictionary<string, string>? stored, DateTime at, params object[][] profile)
    {
        var context = MakeContext(hasExtension: true, stored, at);
        var rows = await PgWaitSamplingCollector.Instance.ReadAsync(
            new FakeCollectorDataReader(profile), context, CancellationToken.None);
        return (rows, context);
    }

    private static string[] Names(IEnumerable<PgWaitSamplingCollector.Row> rows) =>
        rows.Select(r => $"{r.EventType}/{r.Event}/{r.QueryId}={r.SampleCount}").OrderBy(n => n, StringComparer.Ordinal).ToArray();

    private static string[] Names(params object[][] profile) =>
        profile.Select(p => $"{p[0]}/{p[1]}/{p[2]}={p[3]}").OrderBy(n => n, StringComparer.Ordinal).ToArray();

    private static string Iso(DateTime at) => at.ToString("O", CultureInfo.InvariantCulture);

    /// <summary>
    /// The first capture has no record and no whole-capture time, so it writes the profile and saves both: the counts it wrote
    /// and the time of the whole capture.
    /// </summary>
    [Fact]
    public async Task TheFirstCapture_WritesTheWholeProfile_AndRecordsWhatItWrote()
    {
        var first = await ExtensionCycle(null, T0, Heavy, Light, Third);

        Assert.Equal(Names(Heavy, Light, Third), Names(first.Rows));

        var record = PgWaitSamplingCollector.ParseTally(first.Context.PendingState[PgWaitSamplingCollector.ExtensionWrittenStateKey]);
        Assert.Equal(3, record.Count);
        Assert.Equal(40, record[("IO", "DataFileRead", 222)]);
        Assert.Equal(10, record[("Lock", "relation", 111)]);
        Assert.Equal(25, record[("LWLock", "BufferMapping", 333)]);
        Assert.Equal(Iso(T0), first.Context.PendingState[PgWaitSamplingCollector.ExtensionFullAtStateKey]);
    }

    /// <summary>
    /// A second capture with the same counts writes the heaviest series alone, in the profile's own row shape: the count,
    /// the period and the backends of the profile read, and no sampled_ms.
    /// </summary>
    [Fact]
    public async Task ASecondCaptureWithTheSameCounts_WritesOneRow_TheHeaviestSeries()
    {
        var first = await ExtensionCycle(null, T0, Heavy, Light, Third);
        var stored = Stored(null, first.Context);

        var second = await ExtensionCycle(stored, T0.AddMinutes(5), Heavy, Light, Third);

        var row = Assert.Single(second.Rows);
        Assert.Equal("IO", row.EventType);
        Assert.Equal("DataFileRead", row.Event);
        Assert.Equal(222, row.QueryId);
        Assert.Equal(40, row.SampleCount);
        Assert.Equal(10, row.ProfilePeriodMs);
        Assert.Equal(3, row.BackendCount);
        Assert.Null(row.SampledMs);
        Assert.False(second.Context.PendingState.ContainsKey(PgWaitSamplingCollector.ExtensionFullAtStateKey));
    }

    /// <summary>The heartbeat series is the heaviest, then the lowest type, then event, then query id, so it is the same one every time.</summary>
    [Fact]
    public async Task TheHeartbeatSeriesOfATie_IsTheLowestTypeThenEventThenQueryId()
    {
        object[][] profile =
        [
            Series("Lock", "relation", 5, 30),
            Series("IO", "DataFileWrite", 9, 30),
            Series("IO", "DataFileRead", 9, 30),
            Series("IO", "DataFileRead", 4, 30),
            Series("Lock", "tuple", 1, 5),
        ];
        var first = await ExtensionCycle(null, T0, profile);

        var second = await ExtensionCycle(Stored(null, first.Context), T0.AddMinutes(5), profile);

        var row = Assert.Single(second.Rows);
        Assert.Equal("IO", row.EventType);
        Assert.Equal("DataFileRead", row.Event);
        Assert.Equal(4, row.QueryId);
    }

    /// <summary>A series whose count moved is written and a series that did not is not.</summary>
    [Fact]
    public async Task AMovedSeries_IsWritten_AndAnUnmovedOneIsNot()
    {
        var first = await ExtensionCycle(null, T0, Heavy, Light, Third);
        var stored = Stored(null, first.Context);

        var moved = Series("LWLock", "BufferMapping", 333, 31, backends: 4);
        var second = await ExtensionCycle(stored, T0.AddMinutes(5), Heavy, Light, moved);

        var row = Assert.Single(second.Rows);
        Assert.Equal("LWLock", row.EventType);
        Assert.Equal(31, row.SampleCount);
        Assert.Equal(4, row.BackendCount);

        var record = PgWaitSamplingCollector.ParseTally(second.Context.PendingState[PgWaitSamplingCollector.ExtensionWrittenStateKey]);
        Assert.Equal(31, record[("LWLock", "BufferMapping", 333)]);
        Assert.Equal(3, record.Count);
    }

    /// <summary>A series the record does not hold is written even when its count is a small one.</summary>
    [Fact]
    public async Task ASeriesNotInTheRecord_IsWritten()
    {
        var first = await ExtensionCycle(null, T0, Heavy, Light);
        var stored = Stored(null, first.Context);

        var second = await ExtensionCycle(stored, T0.AddMinutes(5), Heavy, Light, Third);

        var row = Assert.Single(second.Rows);
        Assert.Equal("LWLock", row.EventType);
        Assert.Equal(25, row.SampleCount);
    }

    /// <summary>
    /// A series that is absent from one profile is not remembered, so it is written when it returns, even at the count it had before.
    /// The heavier series is written as the heartbeat in the capture it is alone, which is not a moved series.
    /// </summary>
    [Fact]
    public async Task ASeriesThatLeftTheRecordAndCameBack_IsWrittenAgain_AtTheCountItHadBefore()
    {
        var first = await ExtensionCycle(null, T0, Heavy, Light);
        var stored = Stored(null, first.Context);

        var away = await ExtensionCycle(stored, T0.AddMinutes(5), Heavy);
        Assert.Equal(Names(Heavy), Names(away.Rows));
        stored = Stored(stored, away);

        var back = await ExtensionCycle(stored, T0.AddMinutes(10), Heavy, Light);

        Assert.Equal(Names(Light), Names(back.Rows));
    }

    /// <summary>
    /// The record holds at most the cap. Of a profile past it, the lightest series is outside the record, so it is written at every
    /// capture, and no series that is inside the record is.
    /// </summary>
    [Fact]
    public async Task TheRecordIsCappedAtFiveHundredKeys_AndASeriesOutsideItIsWrittenEachCapture()
    {
        var cap = PgWaitSamplingCollector.SamplerTallyCap;
        var profile = Enumerable.Range(1, cap + 1)
            .Select(i => Series("Lock", "relation", i, 1_000 + i))
            .ToArray();
        var first = await ExtensionCycle(null, T0, profile);
        Assert.Equal(cap + 1, first.Rows.Count);

        var record = PgWaitSamplingCollector.ParseTally(first.Context.PendingState[PgWaitSamplingCollector.ExtensionWrittenStateKey]);
        Assert.Equal(cap, record.Count);
        Assert.False(record.ContainsKey(("Lock", "relation", 1)));

        var second = await ExtensionCycle(Stored(null, first.Context), T0.AddMinutes(5), profile);

        var row = Assert.Single(second.Rows);
        Assert.Equal(1, row.QueryId);
    }

    /// <summary>
    /// The whole profile is written once the hour is up and only then. The capture at the hour moves the recorded time, so the
    /// capture after it is back to moved series alone.
    /// </summary>
    [Fact]
    public async Task TheWholeProfileIsWrittenOnceTheHourIsUp_AndOnlyThen()
    {
        var c1 = await ExtensionCycle(null, T0, Heavy, Light, Third);
        var stored = Stored(null, c1.Context);

        var c2 = await ExtensionCycle(stored, T0.AddMinutes(5), Heavy, Light, Third);
        Assert.Single(c2.Rows);
        stored = Stored(stored, c2);

        var c3 = await ExtensionCycle(stored, T0.AddMinutes(PgWaitSamplingCollector.SamplerFullCaptureMinutes - 1), Heavy, Light, Third);
        Assert.Single(c3.Rows);
        stored = Stored(stored, c3);

        var hour = T0.AddMinutes(PgWaitSamplingCollector.SamplerFullCaptureMinutes);
        var c4 = await ExtensionCycle(stored, hour, Heavy, Light, Third);
        Assert.Equal(Names(Heavy, Light, Third), Names(c4.Rows));
        Assert.Equal(Iso(hour), c4.Context.PendingState[PgWaitSamplingCollector.ExtensionFullAtStateKey]);
        stored = Stored(stored, c4);

        var c5 = await ExtensionCycle(stored, hour.AddMinutes(5), Heavy, Light, Third);
        Assert.Single(c5.Rows);
        Assert.False(c5.Context.PendingState.ContainsKey(PgWaitSamplingCollector.ExtensionFullAtStateKey));
    }

    /// <summary>
    /// A missing, unreadable or later-than-the-capture whole-capture time writes the whole profile inside the hour.
    /// The control line is the same state with a valid time, which writes one row.
    /// </summary>
    [Theory]
    [InlineData("missing")]
    [InlineData("not a time")]
    [InlineData("future")]
    public async Task AMissingUnreadableOrFutureWholeCaptureTime_WritesTheWholeProfile(string variant)
    {
        var first = await ExtensionCycle(null, T0, Heavy, Light, Third);
        var stored = Stored(null, first.Context);
        var at = T0.AddMinutes(5);

        var control = await ExtensionCycle(stored, at, Heavy, Light, Third);
        Assert.Single(control.Rows);

        switch (variant)
        {
            case "missing":
                stored.Remove(PgWaitSamplingCollector.ExtensionFullAtStateKey);
                break;
            case "not a time":
                stored[PgWaitSamplingCollector.ExtensionFullAtStateKey] = "not a time";
                break;
            default:
                stored[PgWaitSamplingCollector.ExtensionFullAtStateKey] = Iso(at.AddMinutes(1));
                break;
        }

        var second = await ExtensionCycle(stored, at, Heavy, Light, Third);

        Assert.Equal(Names(Heavy, Light, Third), Names(second.Rows));
        Assert.Equal(Iso(at), second.Context.PendingState[PgWaitSamplingCollector.ExtensionFullAtStateKey]);
    }

    /// <summary>
    /// A carried instrument that is not the extension arm, or none, writes the whole profile inside the hour: the rows before this
    /// capture came from another arm and are no base for a series left out.
    /// </summary>
    [Theory]
    [InlineData(PgWaitInstrument.ServiceSampled)]
    [InlineData("")]
    public async Task ACarriedInstrumentThatIsNotTheExtensionArm_WritesTheWholeProfile(string carried)
    {
        var first = await ExtensionCycle(null, T0, Heavy, Light, Third);
        var stored = Stored(null, first.Context);
        var at = T0.AddMinutes(5);

        var control = await ExtensionCycle(stored, at, Heavy, Light, Third);
        Assert.Single(control.Rows);

        if (carried.Length == 0)
        {
            stored.Remove(PgWaitSamplingCollector.InstrumentStateKey);
        }
        else
        {
            stored[PgWaitSamplingCollector.InstrumentStateKey] = carried;
        }

        var second = await ExtensionCycle(stored, at, Heavy, Light, Third);

        Assert.Equal(Names(Heavy, Light, Third), Names(second.Rows));
        Assert.Equal(PgWaitInstrument.ExtensionSampled, second.Context.PendingState[PgWaitSamplingCollector.InstrumentStateKey]);
    }

    /// <summary>
    /// One series reading lower than the count recorded for it is a reset of the extension's profile, and a whole capture marks the reset
    /// for every series at once. The control line is a series that rose, which writes that series alone.
    /// </summary>
    [Fact]
    public async Task OneSeriesReadingLowerThanRecorded_WritesTheWholeProfile()
    {
        var first = await ExtensionCycle(null, T0, Heavy, Light, Third);
        var stored = Stored(null, first.Context);
        var at = T0.AddMinutes(5);

        var rose = await ExtensionCycle(stored, at, Heavy, Series("Lock", "relation", 111, 12), Third);
        Assert.Equal(Names(Series("Lock", "relation", 111, 12)), Names(rose.Rows));

        var reset = Series("Lock", "relation", 111, 4);
        var second = await ExtensionCycle(stored, at, Heavy, reset, Third);

        Assert.Equal(Names(Heavy, reset, Third), Names(second.Rows));
        Assert.Equal(Iso(at), second.Context.PendingState[PgWaitSamplingCollector.ExtensionFullAtStateKey]);
        var record = PgWaitSamplingCollector.ParseTally(second.Context.PendingState[PgWaitSamplingCollector.ExtensionWrittenStateKey]);
        Assert.Equal(4, record[("Lock", "relation", 111)]);
    }

    /// <summary>A series that is in the record and gone from the profile is not a reset: it reads no lower than anything.</summary>
    [Fact]
    public async Task ARecordedSeriesAbsentFromTheProfile_IsNotAReset()
    {
        var first = await ExtensionCycle(null, T0, Heavy, Light, Third);
        var stored = Stored(null, first.Context);

        var second = await ExtensionCycle(stored, T0.AddMinutes(5), Heavy, Third);

        Assert.Equal(Names(Heavy), Names(second.Rows));
        Assert.False(second.Context.PendingState.ContainsKey(PgWaitSamplingCollector.ExtensionFullAtStateKey));
    }

    /// <summary>
    /// The host saves the state only once the rows are written, so a failed save leaves the capture before's record in place. The next
    /// capture, read against that older record, writes every series that moved since it: none is skipped.
    /// </summary>
    [Fact]
    public async Task AFailedStateSaveAfterASuccessfulWrite_SkipsNoSeriesOnTheNextCapture()
    {
        var c0 = await ExtensionCycle(null, T0, Series("Lock", "relation", 111, 10), Series("IO", "DataFileRead", 222, 20), Series("LWLock", "BufferMapping", 333, 30));
        var stateAfterC0 = Stored(null, c0.Context);

        var c1 = await ExtensionCycle(stateAfterC0, T0.AddMinutes(5),
            Series("Lock", "relation", 111, 15), Series("IO", "DataFileRead", 222, 20), Series("LWLock", "BufferMapping", 333, 30));
        Assert.Equal(Names(Series("Lock", "relation", 111, 15)), Names(c1.Rows));

        /* The rows of c1 are written and its state is not saved: c2 runs with the state c0 left. */
        var c2 = await ExtensionCycle(stateAfterC0, T0.AddMinutes(10),
            Series("Lock", "relation", 111, 15), Series("IO", "DataFileRead", 222, 25), Series("LWLock", "BufferMapping", 333, 30));

        Assert.Equal(
            Names(Series("Lock", "relation", 111, 15), Series("IO", "DataFileRead", 222, 25)),
            Names(c2.Rows));
    }

    /// <summary>A profile read with no rows writes nothing and clears the record, so every series is written when the profile returns.</summary>
    [Fact]
    public async Task AnEmptyProfile_WritesNothing_AndTheNextCaptureWritesEverySeries()
    {
        var first = await ExtensionCycle(null, T0, Heavy, Light, Third);
        var stored = Stored(null, first.Context);

        var empty = await ExtensionCycle(stored, T0.AddMinutes(5));
        Assert.Empty(empty.Rows);
        Assert.Equal(string.Empty, empty.Context.PendingState[PgWaitSamplingCollector.ExtensionWrittenStateKey]);
        Assert.False(empty.Context.PendingState.ContainsKey(PgWaitSamplingCollector.ExtensionFullAtStateKey));
        stored = Stored(stored, empty);

        var back = await ExtensionCycle(stored, T0.AddMinutes(10), Heavy, Light, Third);

        Assert.Equal(Names(Heavy, Light, Third), Names(back.Rows));
    }

    /// <summary>
    /// The sampler arm clears the extension arm's record every cycle it runs, and the extension arm after it writes the whole profile
    /// inside the hour. The control line is the extension arm right after itself, which writes one row.
    /// </summary>
    [Fact]
    public async Task TheSamplerArmClearsTheRecord_AndTheExtensionArmAfterItWritesTheWholeProfile()
    {
        var first = await ExtensionCycle(null, T0, Heavy, Light, Third);
        var stored = Stored(null, first.Context);

        var control = await ExtensionCycle(stored, T0.AddMinutes(5), Heavy, Light, Third);
        Assert.Single(control.Rows);

        var sampler = MakeContext(hasExtension: false, stored, T0.AddMinutes(5));
        var samplerRows = await PgWaitSamplingCollector.Instance.ReadAsync(
            FakeCollectorDataReader.WithResultSets(new[] { new object[] { "Lock", "relation", 111L, 10 } }), sampler, CancellationToken.None);
        Assert.NotEmpty(samplerRows);
        Assert.Equal(string.Empty, sampler.PendingState[PgWaitSamplingCollector.ExtensionWrittenStateKey]);
        stored = Stored(stored, sampler);
        Assert.Equal(string.Empty, stored[PgWaitSamplingCollector.ExtensionWrittenStateKey]);

        var back = await ExtensionCycle(stored, T0.AddMinutes(10), Heavy, Light, Third);

        Assert.Equal(Names(Heavy, Light, Third), Names(back.Rows));
        stored = Stored(stored, back);

        var after = await ExtensionCycle(stored, T0.AddMinutes(15), Heavy, Light, Third);
        Assert.Single(after.Rows);
    }

    /// <summary>The extension arm does not touch the sampler's full-capture time or its tally, which it clears as before.</summary>
    [Fact]
    public async Task TheExtensionArmWritesNoSamplerFullCaptureTime()
    {
        var first = await ExtensionCycle(null, T0, Heavy, Light);

        Assert.False(first.Context.PendingState.ContainsKey(PgWaitSamplingCollector.SamplerFullAtStateKey));
        Assert.Equal(string.Empty, first.Context.PendingState[PgWaitSamplingCollector.TallyStateKey]);
        Assert.Equal(PgWaitInstrument.ExtensionSampled, first.Context.PendingState[PgWaitSamplingCollector.InstrumentStateKey]);
        Assert.Contains(PgWaitSamplingCollector.ExtensionWrittenStateKey, PgWaitSamplingCollector.Instance.StateKeys);
        Assert.Contains(PgWaitSamplingCollector.ExtensionFullAtStateKey, PgWaitSamplingCollector.Instance.StateKeys);
    }
}
