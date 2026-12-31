/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12188: the parser behind <c>PG_SYNC_STANDBY_MISSING</c> and the statuses of its decision. A setting or sample that is not stored is never read as clear.
/// </summary>
public sealed class SyncStandbyFindingTests
{
    [Theory]
    [InlineData("FIRST 2 (s1, s2, s3)", 2, false)]
    [InlineData("first 1 (s1)", 1, false)]
    [InlineData("ANY 2 (s1, s2, s3)", 2, true)]
    [InlineData("any 1 (s1,s2)", 1, true)]
    [InlineData("2 (s1, s2, s3)", 2, false)]
    [InlineData("s1, s2", 1, false)]
    [InlineData("s1", 1, false)]
    [InlineData("*", 1, false)]
    [InlineData("ANY 2 (*)", 2, true)]
    [InlineData("FIRST 3 (\"a,b\", \"c(d)\", e)", 3, false)]
    [InlineData("  \"My Standby\"  ", 1, false)]
    public void TheDocumentedForms_ParseToTheCountTheyRequire(string setting, int required, bool any)
    {
        var parsed = SyncStandbyFinding.Parse(setting);
        Assert.Equal(SyncStandbyFinding.SettingKind.Required, parsed.Kind);
        Assert.Equal(required, parsed.Required);
        Assert.Equal(any, parsed.Any);
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData(null)]
    public void AnEmptySetting_IsOff(string? setting) =>
        Assert.Equal(SyncStandbyFinding.SettingKind.Off, SyncStandbyFinding.Parse(setting).Kind);

    [Theory]
    [InlineData("FIRST 0 (s1)")]
    [InlineData("ANY 2 ()")]
    [InlineData("FIRST 2 (s1,, s2)")]
    [InlineData("s1,")]
    [InlineData("FIRST 2 (\"s1, s2)")]
    [InlineData("ANY (s1, s2)")]
    public void TextThatIsNoDocumentedForm_IsUnparseable_NotOff(string setting) =>
        Assert.Equal(SyncStandbyFinding.SettingKind.Unparseable, SyncStandbyFinding.Parse(setting).Kind);

    [Fact]
    public void TheDecision_FiresOnlyWhenFewerAreConnectedThanRequired_AndNeverReadsAMissingInputAsClear()
    {
        var fires = SyncStandbyFinding.Decide("FIRST 2 (a, b)", 1);
        Assert.Equal(SyncStandbyFinding.Status.Fires, fires.Status);
        Assert.Equal(1, fires.Missing);
        Assert.Equal(2, SyncStandbyFinding.Decide("FIRST 2 (a, b)", 0).Missing);

        Assert.Equal(SyncStandbyFinding.Status.Clear, SyncStandbyFinding.Decide("ANY 1 (a, b)", 1).Status);
        Assert.Equal(SyncStandbyFinding.Status.Clear, SyncStandbyFinding.Decide("a, b", 2).Status);
        Assert.Equal(SyncStandbyFinding.Status.Fires, SyncStandbyFinding.Decide("*", 0).Status);

        Assert.Equal(SyncStandbyFinding.Status.Off, SyncStandbyFinding.Decide("", 0).Status);
        Assert.Equal(SyncStandbyFinding.Status.Off, SyncStandbyFinding.Decide("", null).Status);
        Assert.Equal(SyncStandbyFinding.Status.SettingNotStored, SyncStandbyFinding.Decide(null, 1).Status);
        Assert.Equal(SyncStandbyFinding.Status.SampleNotStored, SyncStandbyFinding.Decide("FIRST 1 (a)", null).Status);
        Assert.Equal(SyncStandbyFinding.Status.Unparseable, SyncStandbyFinding.Decide("FIRST 0 (a)", 1).Status);

        Assert.Equal(SyncStandbyFinding.Status.SampleRedacted, SyncStandbyFinding.Decide("FIRST 1 (a)", 0, redactedRows: 1, sampleRows: 1).Status);
        Assert.Equal(SyncStandbyFinding.Status.Clear, SyncStandbyFinding.Decide("FIRST 2 (a, b)", 1, redactedRows: 1, sampleRows: 2).Status);
        Assert.Equal(1, SyncStandbyFinding.Decide("FIRST 3 (a, b, c)", 1, redactedRows: 1, sampleRows: 2).Missing);
        Assert.Null(SyncStandbyFinding.ToFact(SyncStandbyFinding.Decide("FIRST 1 (a)", 0, redactedRows: 1, sampleRows: 1), 7));
        Assert.Null(SyncStandbyFinding.ToFact(SyncStandbyFinding.Decide("ANY 1 (a)", 1), 7));
        Assert.Null(SyncStandbyFinding.ToFact(SyncStandbyFinding.Decide("FIRST 1 (a)", null), 7));
        var fact = SyncStandbyFinding.ToFact(fires, 7)!;
        Assert.Equal(1, fact.Value);
        Assert.Equal("FIRST 2 (a, b)", fact.ObjectName);
    }

    [Fact]
    public void TheAdvice_StatesTheTrade_AndTheConflictAdviceAnswersPerKind()
    {
        var sync = PgTargetAdvice.Compose(PgTargetFactKeys.SyncStandbyMissing, Lookup(SyncStandbyFinding.ToFact(SyncStandbyFinding.Decide("FIRST 2 (a, b)", 1), 7)!))!;
        Assert.Contains("1 of 2", sync.Headline);
        Assert.Contains("synchronous_standby_names = ''", sync.Remediation);
        Assert.InRange(sync.Remediation.IndexOf("a failover can lose", StringComparison.Ordinal), 0, sync.Remediation.IndexOf("ALTER SYSTEM SET synchronous_standby_names", StringComparison.Ordinal));
        Assert.Contains("lose transactions", sync.Remediation);

        var snapshot = ConflictAdvice(snapshot: 4, feedback: 0, streamingMs: 30_000);
        Assert.Contains("hot_standby_feedback = on", snapshot.Remediation);
        Assert.Contains("max_standby_streaming_delay", snapshot.Remediation);

        /* With feedback already on, the line is not offered again. */
        var feedbackOn = ConflictAdvice(snapshot: 4, feedback: 1, streamingMs: 30_000);
        Assert.DoesNotContain("hot_standby_feedback = on", feedbackOn.Remediation);

        var bufferpin = ConflictAdvice(bufferpin: 2);
        Assert.Contains("long queries", bufferpin.Remediation, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("hot_standby_feedback = on", bufferpin.Remediation);

        Assert.Contains("deadlock", ConflictAdvice(deadlock: 1).Remediation, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("primary_slot_name", ConflictAdvice(logical: 1).Remediation);

        Assert.NotNull(PgTargetAdvice.Static(PgTargetFactKeys.StandbyConflicts));
        Assert.NotNull(PgTargetAdvice.Static(PgTargetFactKeys.SyncStandbyMissing));
    }

    [Fact]
    public void LockCancelsAlone_AreNotToldToTurnOnHotStandbyFeedback_ButSnapshotCancelsAre()
    {
        var lockOnly = ConflictAdvice(lockCancels: 3, feedback: 0, streamingMs: 30_000);
        Assert.Contains("lock cancel", lockOnly.Remediation);
        Assert.DoesNotContain("hot_standby_feedback", lockOnly.Remediation);

        var both = ConflictAdvice(snapshot: 2, lockCancels: 3, feedback: 0, streamingMs: 30_000);
        Assert.Contains("hot_standby_feedback = on", both.Remediation);
    }

    [Fact]
    public void WhenOnlyOneStandbyDelayIsMinusOne_TheAdviceNamesThatOne_AndBothSaysBoth()
    {
        var streamingForever = ConflictAdvice(snapshot: 2, streamingMs: -1, archiveMs: 30_000).Remediation;
        Assert.Contains("max_standby_streaming_delay is already -1", streamingForever);
        Assert.DoesNotContain("max_standby_archive_delay is already -1", streamingForever);
        Assert.DoesNotContain("max_standby_streaming_delay or max_standby_archive_delay is already -1", streamingForever);
        Assert.Contains("max_standby_archive_delay is 30 s", streamingForever);

        var archiveForever = ConflictAdvice(snapshot: 2, streamingMs: 30_000, archiveMs: -1).Remediation;
        Assert.Contains("max_standby_archive_delay is already -1", archiveForever);
        Assert.DoesNotContain("max_standby_streaming_delay is already -1", archiveForever);

        var both = ConflictAdvice(snapshot: 2, streamingMs: -1, archiveMs: -1).Remediation;
        Assert.Contains("max_standby_streaming_delay and max_standby_archive_delay are both already -1", both);
    }

    [Fact]
    public void WhenSynchronousCommitIsOffOrLocal_TheSyncAdviceSaysCommitsDoNotWait()
    {
        var waits = SyncStandbyFinding.ToFact(SyncStandbyFinding.Decide("FIRST 2 (a, b)", 1), 7)!;
        waits.Metadata[PgTargetAdvice.SyncCommitsWaitKey] = 1;
        var waiting = PgTargetAdvice.Compose(PgTargetFactKeys.SyncStandbyMissing, Lookup(waits))!;
        Assert.Contains("so commits wait", waiting.Headline);

        var local = SyncStandbyFinding.ToFact(SyncStandbyFinding.Decide("FIRST 2 (a, b)", 1), 7)!;
        local.Metadata[PgTargetAdvice.SyncCommitsWaitKey] = 0;
        var advice = PgTargetAdvice.Compose(PgTargetFactKeys.SyncStandbyMissing, Lookup(local))!;
        Assert.Contains("1 of 2", advice.Headline);
        Assert.DoesNotContain("so commits wait", advice.Headline);
        Assert.Contains("commits do not wait", advice.Headline);
        Assert.DoesNotContain("every writing transaction hangs", advice.Investigation);
        Assert.DoesNotContain("waiting commits return", advice.Remediation);
        Assert.Contains("failover can lose commits", advice.Remediation);
    }

    [Theory]
    [InlineData("off", false)]
    [InlineData("local", false)]
    [InlineData("on", true)]
    [InlineData("remote_apply", true)]
    [InlineData("remote_write", true)]
    [InlineData("something else", null)]
    public void SynchronousCommit_ReadsAsWaitingOrNot(string value, bool? waits) => Assert.Equal(waits, SyncStandbyFinding.CommitsWait(value));

    private static AdviceBlock ConflictAdvice(long snapshot = 0, long bufferpin = 0, long deadlock = 0, long logical = 0, double? feedback = null, double? streamingMs = null, long lockCancels = 0, double? archiveMs = null)
    {
        var fact = new Fact { Source = PgTargetSources.ConfigSource, Key = PgTargetFactKeys.StandbyConflicts, ServerId = 7, Value = snapshot + bufferpin + deadlock + logical + lockCancels };
        fact.Metadata[PgTargetAdvice.ConflictLockKey] = lockCancels;
        if (archiveMs is { } archive) fact.Metadata[PgTargetAdvice.MaxStandbyArchiveDelayMsKey] = archive;
        fact.Metadata[PgTargetAdvice.ConflictSnapshotKey] = snapshot;
        fact.Metadata[PgTargetAdvice.ConflictBufferpinKey] = bufferpin;
        fact.Metadata[PgTargetAdvice.ConflictDeadlockKey] = deadlock;
        fact.Metadata[PgTargetAdvice.ConflictLogicalSlotKey] = logical;
        fact.Metadata[PgTargetAdvice.ConflictWindowHoursKey] = 4;
        if (feedback is { } f) fact.Metadata[PgTargetAdvice.HotStandbyFeedbackKey] = f;
        if (streamingMs is { } s) fact.Metadata[PgTargetAdvice.MaxStandbyStreamingDelayMsKey] = s;
        return PgTargetAdvice.Compose(PgTargetFactKeys.StandbyConflicts, Lookup(fact))!;
    }

    private static Dictionary<string, Fact> Lookup(Fact fact) => new(StringComparer.Ordinal) { [fact.Key] = fact };
}

/// <summary>
/// #12188 through the collector against a real store: planted <c>pg_standby_stats</c> samples for the conflicts fact, and a planted settings snapshot and
/// <c>pg_replication_stats</c> sample for the synchronous standby fact.
/// </summary>
/* #1776 own-store: each test mints its own scratch database through ScratchPostgres. */
public sealed class PgStandbyConflictsSyncStandbyLiveTests
{
    private sealed record Rig(NpgsqlConnection Connection, NpgsqlDataSource Source, int ServerId, string Name, DateTime End, DateTime NaiveEnd);

    private static async Task WithRigAsync(string serverName, Func<Rig, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the standby conflict live tests.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);

            var serverId = ServerIdHelper.GetDeterministicHashCode(serverName);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, serverId, serverName, MonitoredEngineKind.Postgres, 17, ct);

            var end = DateTime.UtcNow.AddMinutes(-1);
            end = new DateTime(end.Year, end.Month, end.Day, end.Hour, end.Minute, 0, DateTimeKind.Utc);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(new Rig(connection, source, serverId, serverName, end, DateTime.SpecifyKind(end, DateTimeKind.Unspecified)), ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    private static async Task<List<Fact>> CollectAsync(Rig rig, CancellationToken ct)
    {
        var collector = new PgTargetFactCollector(rig.Source);
        return await collector.CollectFactsAsync(new AnalysisContext
        {
            ServerId = rig.ServerId, ServerName = rig.Name, TimeRangeStart = rig.End.AddHours(-4), TimeRangeEnd = rig.End, ServerUtcOffset = TimeSpan.Zero,
        });
    }

    private static async Task ExecAsync(NpgsqlConnection connection, CancellationToken ct, string sql, params object[] args)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var arg in args) command.Parameters.AddWithValue(arg);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static Task StandbySampleAsync(Rig rig, CancellationToken ct, int minutesAgo, long snapshot, long bufferpin = 0) =>
        ExecAsync(rig.Connection, ct,
            "INSERT INTO pg_standby_stats (collection_id, collection_time, server_id, server_name, receiver_status, replay_pause_state, replay_lag_bytes, replay_lag_seconds, "
            + "confl_tablespace, confl_lock, confl_snapshot, confl_bufferpin, confl_deadlock, confl_logicalslot, apply_delay_seconds) "
            + "VALUES ($1, $2, $3, $4, 'streaming', 'not paused', 0, 0, 0, 0, $5, $6, 0, NULL, 0)",
            CollectionIdGenerator.Next(), rig.NaiveEnd.AddMinutes(-minutesAgo), rig.ServerId, rig.Name, snapshot, bufferpin);

    private static Task SettingAsync(Rig rig, CancellationToken ct, string setting, string value, int minutesAgo = 30) =>
        ExecAsync(rig.Connection, ct,
            "INSERT INTO pg_server_config (collection_id, collection_time, server_id, server_name, name, setting, unit, category, context, vartype, source, boot_val, reset_val, sourcefile, sourceline, pending_restart, short_desc) "
            + "VALUES ($1, $2, $3, $4, $5, $6, NULL, 'Replication', 'sighup', 'string', 'configuration file', $6, $6, NULL, 0, false, NULL)",
            CollectionIdGenerator.Next(), rig.NaiveEnd.AddMinutes(-minutesAgo), rig.ServerId, rig.Name, setting, value);

    private static Task ReplicaAsync(Rig rig, CancellationToken ct, int minutesAgo, string name, string? syncState) =>
        ExecAsync(rig.Connection, ct,
            "INSERT INTO pg_replication_stats (collection_id, collection_time, server_id, server_name, application_name, client_addr, state, sync_state, sync_priority, sent_bytes_behind, write_bytes_behind, flush_bytes_behind, replay_bytes_behind, write_lag_ms, flush_lag_ms, replay_lag_ms, backend_start) "
            + "VALUES ($1, $2, $3, $4, $5, '10.0.0.2', 'streaming', $6, 1, 0, 0, 0, 0, 1.0, 1.0, 1.0, $2)",
            CollectionIdGenerator.Next(), rig.NaiveEnd.AddMinutes(-minutesAgo), rig.ServerId, rig.Name, name, (object?)syncState ?? DBNull.Value);

    private static Task RunLoggedAsync(Rig rig, CancellationToken ct, int minutesAgo, int secondsLate = 0) =>
        ExecAsync(rig.Connection, ct,
            "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected) "
            + "VALUES ($1, $2, $3, 'pg_replication_stats', $4, 5, 'SUCCESS', 0)",
            CollectionIdGenerator.Next(), rig.ServerId, rig.Name, rig.NaiveEnd.AddMinutes(-minutesAgo).AddSeconds(secondsLate));

    [Fact]
    public Task TheConflictFact_FiresOnTheWindowsCancels_LeavesOutTheStepAcrossAReset_AndSaysNothingWithNone() =>
        WithRigAsync("darling-pg-standby-conflicts", async (rig, ct) =>
        {
            /* Cumulative snapshot cancels 10, 20, then a reset to 2, then 5. The steps are +10, a fall that is left out, and +3, so 13 and not 5 or -5. Buffer pins 1 then 4. */
            await StandbySampleAsync(rig, ct, 40, snapshot: 10, bufferpin: 1);
            await StandbySampleAsync(rig, ct, 30, snapshot: 20, bufferpin: 1);
            await StandbySampleAsync(rig, ct, 20, snapshot: 2, bufferpin: 4);
            await StandbySampleAsync(rig, ct, 10, snapshot: 5, bufferpin: 4);
            await SettingAsync(rig, ct, "hot_standby_feedback", "off");
            await SettingAsync(rig, ct, "max_standby_streaming_delay", "30000");

            var fact = Assert.Single(await CollectAsync(rig, ct), f => f.Key == PgTargetFactKeys.StandbyConflicts);
            Assert.Equal(16, fact.Value);
            Assert.Equal(13, fact.Metadata[PgTargetAdvice.ConflictSnapshotKey]);
            Assert.Equal(3, fact.Metadata[PgTargetAdvice.ConflictBufferpinKey]);
            Assert.Equal(0, fact.Metadata[PgTargetAdvice.HotStandbyFeedbackKey]);
            Assert.Equal(30_000, fact.Metadata[PgTargetAdvice.MaxStandbyStreamingDelayMsKey]);
            Assert.False(fact.Metadata.ContainsKey(PgTargetAdvice.MaxStandbyArchiveDelayMsKey));
        });

    [Fact]
    public Task AResetInTheWindowAlone_AndASteadyCounter_GiveNoConflictFact() =>
        WithRigAsync("darling-pg-standby-no-conflicts", async (rig, ct) =>
        {
            /* The only step is a fall (a reset): nothing was cancelled that the data can show. */
            await StandbySampleAsync(rig, ct, 30, snapshot: 50);
            await StandbySampleAsync(rig, ct, 20, snapshot: 3);
            await StandbySampleAsync(rig, ct, 10, snapshot: 3);
            Assert.DoesNotContain(await CollectAsync(rig, ct), f => f.Key == PgTargetFactKeys.StandbyConflicts);
        });

    [Fact]
    public Task TheSyncFact_FiresWhenFewerAreConnectedThanTheSettingRequires() =>
        WithRigAsync("darling-pg-sync-standby-fires", async (rig, ct) =>
        {
            await SettingAsync(rig, ct, "synchronous_standby_names", "FIRST 2 (s1, s2)");
            await ReplicaAsync(rig, ct, 2, "s1", "sync");
            await ReplicaAsync(rig, ct, 2, "other", "async");

            var fact = Assert.Single(await CollectAsync(rig, ct), f => f.Key == PgTargetFactKeys.SyncStandbyMissing);
            Assert.Equal(1, fact.Value);
            Assert.Equal(2, fact.Metadata[PgTargetAdvice.SyncRequiredKey]);
            Assert.Equal(1, fact.Metadata[PgTargetAdvice.SyncConnectedKey]);
            Assert.Equal("FIRST 2 (s1, s2)", fact.ObjectName);
        });

    [Fact]
    public Task TheSyncFact_ASampleWhoseSyncStatesAreRedacted_SaysNothing_AndAMixedSampleCountsTheRedactedRowsAsUnknown() =>
        WithRigAsync("darling-pg-sync-standby-redacted", async (rig, ct) =>
        {
            /* A login without pg_read_all_stats sees sync_state as NULL (#12188). A healthy standby behind it must not read as missing. */
            await SettingAsync(rig, ct, "synchronous_standby_names", "FIRST 1 (s1)");
            await ReplicaAsync(rig, ct, 2, "s1", null);
            Assert.DoesNotContain(await CollectAsync(rig, ct), f => f.Key == PgTargetFactKeys.SyncStandbyMissing);

            /* Every row redacted says nothing even when more are required than rows exist. */
            await SettingAsync(rig, ct, "synchronous_standby_names", "FIRST 3 (s1, s2, s3)", minutesAgo: 20);
            Assert.DoesNotContain(await CollectAsync(rig, ct), f => f.Key == PgTargetFactKeys.SyncStandbyMissing);

            /* Mixed: one readable sync row and one redacted row can make up 2, so no fact. */
            await SettingAsync(rig, ct, "synchronous_standby_names", "FIRST 2 (s1, s2)", minutesAgo: 10);
            await ReplicaAsync(rig, ct, 2, "s2", "sync");
            Assert.DoesNotContain(await CollectAsync(rig, ct), f => f.Key == PgTargetFactKeys.SyncStandbyMissing);

            /* Mixed, 3 required: one sync and one redacted cannot make up 3, so it fires with the redacted row counted as possibly connected. */
            await SettingAsync(rig, ct, "synchronous_standby_names", "FIRST 3 (s1, s2, s3)", minutesAgo: 5);
            var fact = Assert.Single(await CollectAsync(rig, ct), f => f.Key == PgTargetFactKeys.SyncStandbyMissing);
            Assert.Equal(1, fact.Value);
            Assert.Equal(2, fact.Metadata[PgTargetAdvice.SyncConnectedKey]);
        });

    [Fact]
    public Task TheSyncFact_IsClearWhenAQuorumIsConnected_AndAbsentWhenTheSettingIsEmpty() =>
        WithRigAsync("darling-pg-sync-standby-clear", async (rig, ct) =>
        {
            await SettingAsync(rig, ct, "synchronous_standby_names", "ANY 1 (s1, s2)");
            await ReplicaAsync(rig, ct, 2, "s1", "quorum");
            Assert.DoesNotContain(await CollectAsync(rig, ct), f => f.Key == PgTargetFactKeys.SyncStandbyMissing);
        });

    [Fact]
    public Task TheSyncFact_AnEmptySettingIsOff_ASettingWithNoSampleIsUnknown_AndALoggedRunWithNoRowsMeansNoneConnected() =>
        WithRigAsync("darling-pg-sync-standby-unknown", async (rig, ct) =>
        {
            /* No setting stored at all: no fact, and the decision's status says so (SettingNotStored). */
            Assert.DoesNotContain(await CollectAsync(rig, ct), f => f.Key == PgTargetFactKeys.SyncStandbyMissing);

            /* A named standby and no sample and no run: the connected count is unknown, so no fact. */
            await SettingAsync(rig, ct, "synchronous_standby_names", "s1");
            Assert.DoesNotContain(await CollectAsync(rig, ct), f => f.Key == PgTargetFactKeys.SyncStandbyMissing);

            /* A sample from 10 minutes ago with the standby connected, then a later run that stored no rows: the standby left, and the older sample must not decide. */
            await ReplicaAsync(rig, ct, 10, "s1", "sync");
            Assert.DoesNotContain(await CollectAsync(rig, ct), f => f.Key == PgTargetFactKeys.SyncStandbyMissing);
            await RunLoggedAsync(rig, ct, 2);
            var fact = Assert.Single(await CollectAsync(rig, ct), f => f.Key == PgTargetFactKeys.SyncStandbyMissing);
            Assert.Equal(1, fact.Value);
            Assert.Equal(0, fact.Metadata[PgTargetAdvice.SyncConnectedKey]);
        });

    [Fact]
    public Task TheSyncFact_ASampleStampedBeforeItsRunsLogRow_ReadsAsConnected_NotMissing() =>
        WithRigAsync("darling-pg-sync-standby-run-after-sample", async (rig, ct) =>
        {
            /* The runner stamps a sample's rows at the run's start and collection_log at its end, so a healthy primary's log row is always a little later than its rows. */
            await SettingAsync(rig, ct, "synchronous_standby_names", "FIRST 1 (s1)");
            await ReplicaAsync(rig, ct, 2, "s1", "sync");
            await RunLoggedAsync(rig, ct, 2, secondsLate: 4);
            Assert.DoesNotContain(await CollectAsync(rig, ct), f => f.Key == PgTargetFactKeys.SyncStandbyMissing);
        });

    [Fact]
    public Task TheSyncFact_AStandbyWithACopiedSetting_DoesNotFire() =>
        WithRigAsync("darling-pg-sync-standby-in-recovery", async (rig, ct) =>
        {
            await SettingAsync(rig, ct, "synchronous_standby_names", "FIRST 1 (s1)");
            await RunLoggedAsync(rig, ct, 2);
            Assert.Single(await CollectAsync(rig, ct), f => f.Key == PgTargetFactKeys.SyncStandbyMissing);

            /* The registry's stored role wins. */
            await ExecAsync(rig.Connection, ct, "UPDATE servers SET is_in_recovery = TRUE WHERE server_id = $1", rig.ServerId);
            Assert.DoesNotContain(await CollectAsync(rig, ct), f => f.Key == PgTargetFactKeys.SyncStandbyMissing);

            /* A promoted standby: the role says primary even with older standby samples in the window. */
            await StandbySampleAsync(rig, ct, 20, snapshot: 0);
            await ExecAsync(rig.Connection, ct, "UPDATE servers SET is_in_recovery = FALSE WHERE server_id = $1", rig.ServerId);
            Assert.Single(await CollectAsync(rig, ct), f => f.Key == PgTargetFactKeys.SyncStandbyMissing);

            /* No role reported yet: a standby sample in the window is the sign. */
            await ExecAsync(rig.Connection, ct, "UPDATE servers SET is_in_recovery = NULL WHERE server_id = $1", rig.ServerId);
            Assert.DoesNotContain(await CollectAsync(rig, ct), f => f.Key == PgTargetFactKeys.SyncStandbyMissing);
        });

    [Fact]
    public Task TheSyncFact_CarriesWhetherCommitsWait_FromTheSynchronousCommitSetting() =>
        WithRigAsync("darling-pg-sync-standby-commit-mode", async (rig, ct) =>
        {
            await SettingAsync(rig, ct, "synchronous_standby_names", "FIRST 2 (s1, s2)");
            await ReplicaAsync(rig, ct, 2, "s1", "sync");

            /* No synchronous_commit in the snapshot: the key is left out. */
            var unread = Assert.Single(await CollectAsync(rig, ct), f => f.Key == PgTargetFactKeys.SyncStandbyMissing);
            Assert.False(unread.Metadata.ContainsKey(PgTargetAdvice.SyncCommitsWaitKey));

            await SettingAsync(rig, ct, "synchronous_commit", "local");
            var local = Assert.Single(await CollectAsync(rig, ct), f => f.Key == PgTargetFactKeys.SyncStandbyMissing);
            Assert.Equal(0, local.Metadata[PgTargetAdvice.SyncCommitsWaitKey]);
        });

    [Fact]
    public Task TheSyncFact_ASettingsSnapshotOlderThanADay_IsFoundByTheUnboundedPass() =>
        WithRigAsync("darling-pg-sync-standby-old-snapshot", async (rig, ct) =>
        {
            /* The bounded pass finds no snapshot, and only then does the unbounded pass run. */
            await SettingAsync(rig, ct, "synchronous_standby_names", "FIRST 2 (s1, s2)", minutesAgo: 3 * 24 * 60);
            await ReplicaAsync(rig, ct, 2, "s1", "sync");
            var fact = Assert.Single(await CollectAsync(rig, ct), f => f.Key == PgTargetFactKeys.SyncStandbyMissing);
            Assert.Equal(1, fact.Value);
        });
}
