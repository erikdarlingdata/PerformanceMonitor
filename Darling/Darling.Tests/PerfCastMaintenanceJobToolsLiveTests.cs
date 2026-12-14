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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/// <summary>#10527: who may call the PerfCast maintenance job tools. The two writes are served only with writes on and are
/// never offered to an agent, even when an agent action list names them. The list is a read, served with writes off.</summary>
public sealed class PerfCastMaintenanceJobToolPolicyTests
{
    [Theory]
    [InlineData("set_maintenance_job")]
    [InlineData("remove_maintenance_job")]
    public void TheWrites_AreServedOnlyWithWritesOn_AndNeverToAnAgent(string tool)
    {
        Assert.True(DarlingMcpWritePolicy.IsWrite(tool));
        Assert.False(DarlingMcpWritePolicy.Effective.Off.Offers(tool, DarlingMcpWritePolicy.AgentActionTools));
        Assert.True(new DarlingMcpWritePolicy.Effective(Writes: true, ServerAdmin: false).Offers(tool, DarlingMcpWritePolicy.AgentActionTools));

        /* An agent investigation is never offered it, and an agent action list that names it changes nothing. */
        var investigations = new DarlingMcpWritePolicy.Effective(Writes: false, ServerAdmin: false, Investigations: true);
        Assert.False(investigations.Offers(tool, DarlingMcpWritePolicy.AgentActionTools));
        Assert.False(investigations.Offers(tool, new HashSet<string>(StringComparer.Ordinal) { tool }));
        Assert.False(DarlingMcpWritePolicy.IsAgentAction(tool, new HashSet<string>(StringComparer.Ordinal) { tool }));
    }

    [Fact]
    public void TheList_IsARead_ServedWithWritesOff()
    {
        Assert.False(DarlingMcpWritePolicy.IsWrite("get_maintenance_jobs"));
        Assert.True(DarlingMcpWritePolicy.Effective.Off.Offers("get_maintenance_jobs", DarlingMcpWritePolicy.AgentActionTools));
    }
}

/* #1776 own-store: each test mints its own scratch database, so nothing here shares rows with another test. */
/// <summary>#10527 over a real store: the V339 table through <c>get_maintenance_jobs</c>, <c>set_maintenance_job</c> and
/// <c>remove_maintenance_job</c>. A tag set over MCP reaches the maintenance window projection. The writes record the caller's
/// token identity. Hostile job names are stored as typed, a name that differs only by case or by surrounding spaces is the same
/// row, and a server's tags go with the server. One server five hours behind UTC runs a job daily at 01:00 local that grows with
/// data. The as-of instant is fixed, so nothing reads the clock.</summary>
public sealed class PerfCastMaintenanceJobToolsLiveTests
{
    private const string ServerName = "darling-perfcast-tag-a";
    private const string OtherServerName = "darling-perfcast-tag-b";
    private const string IndexJob = "Nightly index work";
    private const int OffsetMinutes = -300;
    private const long IdBase = 105271000;
    private const string Caller = "claude-desktop 1.2.3";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static readonly int OtherServerId = ServerIdHelper.GetDeterministicHashCode(OtherServerName);
    private static readonly DateTime AsOf = new(2026, 11, 30, 12, 0, 0, DateTimeKind.Utc);
    private static long _nextId;

    [Fact]
    public async Task ATagSetOverMcp_ReachesTheProjection_AndSetAgainUpdates_AndRemoveUndoes()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            /* No tag yet: the list says so and projects nothing. */
            Assert.Equal("empty", Status(await DarlingMcpPerfCastMaintenanceTools.GetMaintenanceJobsAsync(postgres, ServerName, AsOf, ct)));

            /* The name is trimmed and matched to job history without case. */
            var set = Parse(await AsCaller("named token ops", () =>
                DarlingMcpPerfCastMaintenanceTools.SetMaintenanceJobAsync(postgres, ServerName, "  nightly INDEX work ", "index_maintenance", "06:00", AsOf, null, ct)));
            Assert.Equal("set", set.GetProperty("status").GetString());
            var job = set.GetProperty("job");
            var id = job.GetProperty("id").GetInt64();
            Assert.Equal("nightly INDEX work", job.GetProperty("job_name").GetString());
            Assert.Equal("index_maintenance", job.GetProperty("kind").GetString());
            Assert.Equal("06:00", job.GetProperty("must_finish_by").GetString());
            Assert.True(set.GetProperty("ran_in_last_7_days").GetBoolean());
            Assert.Equal(JsonValueKind.Null, set.GetProperty("previous").ValueKind);
            Assert.Equal("remove_maintenance_job", set.GetProperty("undo").GetProperty("tool").GetString());
            Assert.Equal("nightly INDEX work", set.GetProperty("undo").GetProperty("arguments").GetProperty("job_name").GetString());

            /* The stored tag reaches the engine: the reader projects every tag the server has, with the tag's kind and
               finish time. Duration is 6000 s plus 4 s per MB, 10000 s at today's 1000 MB, inside 01:00 to 06:00 until 3x
               data. */
            var (tags, result) = await DarlingPerfCastMaintenanceReader.ProjectTaggedAsync(postgres, ServerId, AsOf, 90, 1m, 30, ct);
            Assert.Equal(id, Assert.Single(tags).Id);
            var projected = Assert.Single(result.Jobs);
            Assert.Equal("nightly INDEX work", projected.JobName);
            Assert.Equal(MaintenanceJobKind.IndexMaintenance, projected.Kind);
            Assert.Equal(new TimeOnly(6, 0), projected.MustFinishBy);
            Assert.Equal(14, projected.FittedRuns);
            Assert.Equal(MaintenanceProjectionStatus.CrossesWindow, projected.Status);
            Assert.Equal(3.00m, projected.CrossingGrowth);

            /* The list carries the same projection beside the tag. */
            var list = Parse(await DarlingMcpPerfCastMaintenanceTools.GetMaintenanceJobsAsync(postgres, ServerName, AsOf, ct));
            Assert.Equal(1, list.GetProperty("count").GetInt32());
            Assert.True(list.GetProperty("untested").GetBoolean());
            Assert.Contains(MaintenanceWindowProjection.UntestedAssumption, list.GetProperty("assumptions").EnumerateArray().Select(a => a.GetString()));
            var listed = Assert.Single(list.GetProperty("jobs").EnumerateArray());
            Assert.Equal(id, listed.GetProperty("job").GetProperty("id").GetInt64());
            var projection = listed.GetProperty("projection");
            Assert.Equal("crosses_window", projection.GetProperty("status").GetString());
            Assert.Equal(3.00m, projection.GetProperty("crossing_growth").GetDecimal());
            Assert.Equal(projected.Summary, projection.GetProperty("summary").GetString());

            /* The other server has no tag of its own. */
            Assert.Equal("empty", Status(await DarlingMcpPerfCastMaintenanceTools.GetMaintenanceJobsAsync(postgres, OtherServerName, AsOf, ct)));

            /* The same tag again changes nothing. Another case, kind and time is the same row: the undo puts the old tag back. */
            Assert.Equal("unchanged", Status(await AsCaller("named token ops", () =>
                DarlingMcpPerfCastMaintenanceTools.SetMaintenanceJobAsync(postgres, ServerName, "nightly INDEX work", "index_maintenance", "06:00", AsOf, null, ct))));
            var updated = Parse(await AsCaller("named token ops", () =>
                DarlingMcpPerfCastMaintenanceTools.SetMaintenanceJobAsync(postgres, ServerName, IndexJob, "other", "07:30", AsOf, null, ct)));
            Assert.Equal("updated", updated.GetProperty("status").GetString());
            Assert.Equal(id, updated.GetProperty("job").GetProperty("id").GetInt64());
            Assert.Equal(IndexJob, updated.GetProperty("job").GetProperty("job_name").GetString());
            Assert.Equal("other", updated.GetProperty("job").GetProperty("kind").GetString());
            Assert.Equal("index_maintenance", updated.GetProperty("previous").GetProperty("kind").GetString());
            Assert.Equal("06:00", updated.GetProperty("previous").GetProperty("must_finish_by").GetString());
            var undo = updated.GetProperty("undo");
            Assert.Equal("set_maintenance_job", undo.GetProperty("tool").GetString());
            Assert.Equal("nightly INDEX work", undo.GetProperty("arguments").GetProperty("job_name").GetString());
            Assert.Equal("index_maintenance", undo.GetProperty("arguments").GetProperty("kind").GetString());
            Assert.Equal("06:00", undo.GetProperty("arguments").GetProperty("must_finish_by").GetString());

            /* A name with no run in the last 7 days is stored, and the answer says it found no run. */
            var unseen = Parse(await AsCaller("named token ops", () =>
                DarlingMcpPerfCastMaintenanceTools.SetMaintenanceJobAsync(postgres, ServerName, "Weekly integrity check", "integrity_check", "05:00", AsOf, null, ct)));
            Assert.Equal("set", unseen.GetProperty("status").GetString());
            Assert.False(unseen.GetProperty("ran_in_last_7_days").GetBoolean());

            /* Remove matches without case, answers the undo, and a second remove changes nothing. */
            var removed = Parse(await DarlingMcpPerfCastMaintenanceTools.RemoveMaintenanceJobAsync(postgres, ServerName, " NIGHTLY index WORK", null, ct));
            Assert.Equal("removed", removed.GetProperty("status").GetString());
            Assert.Equal(id, removed.GetProperty("removed").GetProperty("id").GetInt64());
            var back = removed.GetProperty("undo");
            Assert.Equal("set_maintenance_job", back.GetProperty("tool").GetString());
            Assert.Equal(IndexJob, back.GetProperty("arguments").GetProperty("job_name").GetString());
            Assert.Equal("other", back.GetProperty("arguments").GetProperty("kind").GetString());
            Assert.Equal("07:30", back.GetProperty("arguments").GetProperty("must_finish_by").GetString());
            Assert.Equal("unchanged", Status(await DarlingMcpPerfCastMaintenanceTools.RemoveMaintenanceJobAsync(postgres, ServerName, IndexJob, null, ct)));
            var left = Assert.Single(await PerfCastMaintenanceJobStore.ReadAsync(postgres, ServerId, 30, ct));
            Assert.Equal("Weekly integrity check", left.JobName);

            /* Refusals change nothing. */
            Assert.Equal("invalid", Status(await DarlingMcpPerfCastMaintenanceTools.SetMaintenanceJobAsync(postgres, ServerName, IndexJob, "reindex", "06:00", AsOf, null, ct)));
            Assert.Equal("invalid", Status(await DarlingMcpPerfCastMaintenanceTools.SetMaintenanceJobAsync(postgres, ServerName, IndexJob, "other", "6am", AsOf, null, ct)));
            Assert.Equal("invalid", Status(await DarlingMcpPerfCastMaintenanceTools.SetMaintenanceJobAsync(postgres, ServerName, IndexJob, "other", "24:00", AsOf, null, ct)));
            Assert.Equal("invalid", Status(await DarlingMcpPerfCastMaintenanceTools.SetMaintenanceJobAsync(postgres, ServerName, "   ", "other", "06:00", AsOf, null, ct)));
            Assert.Single(await PerfCastMaintenanceJobStore.ReadAsync(postgres, ServerId, 30, ct));
        });
    }

    [Fact]
    public async Task TheWritesRecordTheCallersToken_NotAnythingTheCallerTypes()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            var set = Parse(await AsCaller("named token ops", () =>
                DarlingMcpPerfCastMaintenanceTools.SetMaintenanceJobAsync(postgres, ServerName, IndexJob, "index_maintenance", "06:00", AsOf, null, ct)));
            Assert.Equal("mcp:named token ops, client says: " + Caller, set.GetProperty("job").GetProperty("created_by").GetString());
            Assert.Equal("mcp:named token ops, client says: " + Caller, set.GetProperty("job").GetProperty("modified_by").GetString());

            /* Another token changes the tag: it is the one who modified it, and the one who created it stays. */
            var changed = Parse(await AsCaller("named token oncall", () =>
                DarlingMcpPerfCastMaintenanceTools.SetMaintenanceJobAsync(postgres, ServerName, IndexJob, "index_maintenance", "05:00", AsOf, null, ct)));
            Assert.Equal("updated", changed.GetProperty("status").GetString());
            var row = Assert.Single(await PerfCastMaintenanceJobStore.ReadAsync(postgres, ServerId, 30, ct));
            Assert.Equal("mcp:named token ops, client says: " + Caller, row.CreatedBy);
            Assert.Equal("mcp:named token oncall, client says: " + Caller, row.ModifiedBy);
        });
    }

    /// <summary>Each name is stored and listed exactly as typed, less the spaces around it, and the table is untouched by
    /// the SQL text in one of them.</summary>
    [Fact]
    public async Task HostileJobNames_AreStoredAsTyped_AndOnlyCaseOrSurroundingSpacesMatchARow()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            var names = new[]
            {
                "O'Brien's \"weekly\" job",
                "x'); DROP TABLE config.perfcast_maintenance_jobs; --",
                "Sauvegarde complète 夜間 ✓",
                new string('j', PerfCastMaintenanceJobStore.MaxJobNameLength),
                "50% [done] _a_ \\ path",
            };
            foreach (var name in names)
            {
                Assert.Equal("set", Status(await AsCaller("named token ops", () =>
                    DarlingMcpPerfCastMaintenanceTools.SetMaintenanceJobAsync(postgres, ServerName, name, "other", "04:00", AsOf, null, ct))));
            }

            var list = Parse(await DarlingMcpPerfCastMaintenanceTools.GetMaintenanceJobsAsync(postgres, ServerName, AsOf, ct));
            var listed = list.GetProperty("jobs").EnumerateArray().Select(j => j.GetProperty("job").GetProperty("job_name").GetString()).ToHashSet(StringComparer.Ordinal);
            Assert.True(listed.SetEquals(names));
            /* Each tag gets its own projection: none of these names has a run. */
            Assert.All(list.GetProperty("jobs").EnumerateArray(), j => Assert.Equal("too_few_runs", j.GetProperty("projection").GetProperty("status").GetString()));

            /* A name that differs only by case, or by spaces around it, is the same row. The LIKE characters in a name match
               only themselves. */
            Assert.Equal("updated", Status(await AsCaller("named token ops", () =>
                DarlingMcpPerfCastMaintenanceTools.SetMaintenanceJobAsync(postgres, ServerName, "  O'BRIEN'S \"WEEKLY\" JOB  ", "backup", "04:00", AsOf, null, ct))));
            Assert.Equal("set", Status(await AsCaller("named token ops", () =>
                DarlingMcpPerfCastMaintenanceTools.SetMaintenanceJobAsync(postgres, ServerName, "50x [done] _a_ \\ path", "other", "04:00", AsOf, null, ct))));
            Assert.Equal("unchanged", Status(await DarlingMcpPerfCastMaintenanceTools.RemoveMaintenanceJobAsync(postgres, ServerName, "50_ [done] %", null, ct)));
            var rows = await PerfCastMaintenanceJobStore.ReadAsync(postgres, ServerId, 30, ct);
            Assert.Equal(names.Length + 1, rows.Count);
            var renamed = Assert.Single(rows, r => r.JobName == "O'BRIEN'S \"WEEKLY\" JOB");
            Assert.Equal(MaintenanceJobKind.Backup, renamed.Kind);

            /* Too long, a control character, or a NUL is refused before the store is asked, and nothing changes. */
            foreach (var bad in new[] { new string('j', PerfCastMaintenanceJobStore.MaxJobNameLength + 1), "bad\tname", "bad\u0000name", "bad\u001bname" })
            {
                Assert.Equal("invalid", Status(await DarlingMcpPerfCastMaintenanceTools.SetMaintenanceJobAsync(postgres, ServerName, bad, "other", "04:00", AsOf, null, ct)));
            }
            Assert.Equal(names.Length + 1, (await PerfCastMaintenanceJobStore.ReadAsync(postgres, ServerId, 30, ct)).Count);
        });
    }

    /// <summary>The recent-run check after a committed write reads only the clock snapshots and the job's runs, not the sizes,
    /// the unread databases, the job history probe or the server-wide backup job scan the projection reads.</summary>
    [Fact]
    public async Task TheRecentRunCheck_ReadsOnlyTheClocksAndTheJobsRuns()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            var sent = new System.Collections.Concurrent.ConcurrentQueue<string>();
            DarlingPerfCastMaintenanceReader.CommandSeam.Value = (sql, _) =>
            {
                sent.Enqueue(sql);
                return Task.CompletedTask;
            };
            try
            {
                var set = Parse(await AsCaller("named token ops", () =>
                    DarlingMcpPerfCastMaintenanceTools.SetMaintenanceJobAsync(postgres, ServerName, IndexJob, "index_maintenance", "06:00", AsOf, null, ct)));
                Assert.Equal("set", set.GetProperty("status").GetString());
                Assert.True(set.GetProperty("ran_in_last_7_days").GetBoolean());
            }
            finally
            {
                DarlingPerfCastMaintenanceReader.CommandSeam.Value = null;
            }

            Assert.Equal(new[] { DarlingPerfCastMaintenanceReader.ClockSnapshotsSql, DarlingPerfCastMaintenanceReader.RunsSql }, sent.ToArray());
        });
    }

    /// <summary>A recent-run check that fails after the tag is written answers the saved tag, with no run answer and a note,
    /// never a tool error for a committed write. The hook throws on the check's first read, so nothing waits on a clock.</summary>
    [Fact]
    public async Task ARecentRunCheckThatFails_AfterTheWrite_AnswersTheSavedTag_WithANote()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            DarlingPerfCastMaintenanceReader.CommandSeam.Value = (_, _) => throw new TimeoutException("The recent-run check read timed out.");
            JsonElement set;
            try
            {
                set = Parse(await AsCaller("named token ops", () =>
                    DarlingMcpPerfCastMaintenanceTools.SetMaintenanceJobAsync(postgres, ServerName, IndexJob, "index_maintenance", "06:00", AsOf, null, ct)));
            }
            finally
            {
                DarlingPerfCastMaintenanceReader.CommandSeam.Value = null;
            }

            Assert.Equal("set", set.GetProperty("status").GetString());
            Assert.Equal(IndexJob, set.GetProperty("job").GetProperty("job_name").GetString());
            Assert.Equal(JsonValueKind.Null, set.GetProperty("ran_in_last_7_days").ValueKind);
            Assert.Contains(DarlingMcpPerfCastMaintenanceTools.RanCheckFailedNote, set.GetProperty("message").GetString());
            Assert.Equal("remove_maintenance_job", set.GetProperty("undo").GetProperty("tool").GetString());

            /* The row is in the table. */
            var row = Assert.Single(await PerfCastMaintenanceJobStore.ReadAsync(postgres, ServerId, 30, ct));
            Assert.Equal(IndexJob, row.JobName);
            Assert.Equal(MaintenanceJobKind.IndexMaintenance, row.Kind);
            Assert.Equal(new TimeOnly(6, 0), row.MustFinishBy);
        });
    }

    /// <summary>#10632: a recent-run check canceled after the tag is written answers the saved tag with no run answer and
    /// the note, never a tool failure for a committed write. The hook throws on the check's first read.</summary>
    [Fact]
    public async Task ARecentRunCheckCanceled_AfterTheWrite_AnswersTheSavedTag_WithANote()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            DarlingPerfCastMaintenanceReader.CommandSeam.Value = (_, _) => throw new OperationCanceledException("The recent-run check's deadline passed.");
            JsonElement set;
            try
            {
                set = Parse(await AsCaller("named token ops", () =>
                    DarlingMcpPerfCastMaintenanceTools.SetMaintenanceJobAsync(postgres, ServerName, IndexJob, "index_maintenance", "06:00", AsOf, null, ct)));
            }
            finally
            {
                DarlingPerfCastMaintenanceReader.CommandSeam.Value = null;
            }

            Assert.Equal("set", set.GetProperty("status").GetString());
            Assert.Equal(JsonValueKind.Null, set.GetProperty("ran_in_last_7_days").ValueKind);
            Assert.Contains(DarlingMcpPerfCastMaintenanceTools.RanCheckFailedNote, set.GetProperty("message").GetString());
            Assert.Equal(IndexJob, Assert.Single(await PerfCastMaintenanceJobStore.ReadAsync(postgres, ServerId, 30, ct)).JobName);
        });
    }

    /// <summary>#10632: another session holds an uncommitted change of the tag to backup at 04:00. A set to other at 07:30
    /// waits on that row, and once the change commits, previous and the undo are the change it replaced, not the tag as it
    /// read before the change. The change commits only once a session of the scratch store is seen waiting on a lock.</summary>
    [Fact]
    public async Task ASetRacingAChange_AnswersTheRowItReplaced()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            await PerfCastMaintenanceJobStore.SetAsync(postgres, ServerId, IndexJob, MaintenanceJobKind.IndexMaintenance, new TimeOnly(6, 0), "test", 30, ct);
            var json = await RaceAsync(postgres, ct,
                "UPDATE config.perfcast_maintenance_jobs SET job_kind = 'backup', must_finish_by = '04:00' WHERE server_id = $1",
                () => DarlingMcpPerfCastMaintenanceTools.SetMaintenanceJobAsync(postgres, ServerName, IndexJob, "other", "07:30", AsOf, null, ct));

            var updated = Parse(json);
            Assert.Equal("updated", updated.GetProperty("status").GetString());
            Assert.Equal("backup", updated.GetProperty("previous").GetProperty("kind").GetString());
            Assert.Equal("04:00", updated.GetProperty("previous").GetProperty("must_finish_by").GetString());
            var undo = updated.GetProperty("undo").GetProperty("arguments");
            Assert.Equal("backup", undo.GetProperty("kind").GetString());
            Assert.Equal("04:00", undo.GetProperty("must_finish_by").GetString());
            var row = Assert.Single(await PerfCastMaintenanceJobStore.ReadAsync(postgres, ServerId, 30, ct));
            Assert.Equal(MaintenanceJobKind.Other, row.Kind);
        });
    }

    /// <summary>#10632: another session holds an uncommitted insert of the tag. A set of the same name waits on it, and once
    /// it commits, the set answers updated with that tag as previous and an undo that sets it back, not set with an undo
    /// that removes the other session's tag.</summary>
    [Fact]
    public async Task ASetRacingAnInsert_AnswersUpdated_WithTheInsertedTagAsPrevious()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            var json = await RaceAsync(postgres, ct,
                "INSERT INTO config.perfcast_maintenance_jobs (server_id, job_name, job_kind, must_finish_by, created_by, modified_by) VALUES ($1, 'Nightly index work', 'backup', '04:00', 'other', 'other')",
                () => DarlingMcpPerfCastMaintenanceTools.SetMaintenanceJobAsync(postgres, ServerName, IndexJob, "other", "07:30", AsOf, null, ct));

            var updated = Parse(json);
            Assert.Equal("updated", updated.GetProperty("status").GetString());
            Assert.Equal("backup", updated.GetProperty("previous").GetProperty("kind").GetString());
            Assert.Equal("set_maintenance_job", updated.GetProperty("undo").GetProperty("tool").GetString());
            Assert.Equal("04:00", updated.GetProperty("undo").GetProperty("arguments").GetProperty("must_finish_by").GetString());
        });
    }

    /// <summary>#10632: a remove racing a change answers the row it removed: the undo sets back the committed change.</summary>
    [Fact]
    public async Task ARemoveRacingAChange_AnswersTheRowItRemoved()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            await PerfCastMaintenanceJobStore.SetAsync(postgres, ServerId, IndexJob, MaintenanceJobKind.IndexMaintenance, new TimeOnly(6, 0), "test", 30, ct);
            var json = await RaceAsync(postgres, ct,
                "UPDATE config.perfcast_maintenance_jobs SET job_kind = 'backup', must_finish_by = '04:00' WHERE server_id = $1",
                () => DarlingMcpPerfCastMaintenanceTools.RemoveMaintenanceJobAsync(postgres, ServerName, IndexJob, null, ct));

            var removed = Parse(json);
            Assert.Equal("removed", removed.GetProperty("status").GetString());
            Assert.Equal("backup", removed.GetProperty("removed").GetProperty("kind").GetString());
            var undo = removed.GetProperty("undo").GetProperty("arguments");
            Assert.Equal("backup", undo.GetProperty("kind").GetString());
            Assert.Equal("04:00", undo.GetProperty("must_finish_by").GetString());
            Assert.Empty(await PerfCastMaintenanceJobStore.ReadAsync(postgres, ServerId, 30, ct));
        });
    }

    /// <summary>#10632: the other server has no job history. Registered with its engine not yet known, as a SQL Server target
    /// is before its first connect, it has none collected yet. Recorded as a PostgreSQL target, it has none to collect.</summary>
    [Fact]
    public async Task AServerWithNoJobHistory_HasNoneYet_UnlessItsEngineHasNone()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            await PerfCastMaintenanceJobStore.SetAsync(postgres, OtherServerId, IndexJob, MaintenanceJobKind.IndexMaintenance, new TimeOnly(6, 0), "test", 30, ct);

            var fresh = Assumptions(await DarlingMcpPerfCastMaintenanceTools.GetMaintenanceJobsAsync(postgres, OtherServerName, AsOf, ct));
            Assert.DoesNotContain(MaintenanceWindowProjection.JobHistoryNotCollectedAssumption, fresh);
            Assert.Contains(fresh, a => a.StartsWith("No Agent job history is collected for this server yet", StringComparison.Ordinal));
            Assert.DoesNotContain(fresh, a => a.StartsWith(NoneFoundPrefix, StringComparison.Ordinal));

            /* #10632: a failed run, and a successful one after the as-of instant, are no successful run by then, so the
               server still has none collected yet. */
            await LogJobHistoryRunAsync(postgres, ct, DateTime.SpecifyKind(AsOf, DateTimeKind.Unspecified).AddHours(-2), "ERROR");
            await LogJobHistoryRunAsync(postgres, ct, DateTime.SpecifyKind(AsOf, DateTimeKind.Unspecified).AddHours(1), "SUCCESS");
            var notYetRun = Assumptions(await DarlingMcpPerfCastMaintenanceTools.GetMaintenanceJobsAsync(postgres, OtherServerName, AsOf, ct));
            Assert.Contains(notYetRun, a => a.StartsWith("No Agent job history is collected for this server yet", StringComparison.Ordinal));
            Assert.DoesNotContain(notYetRun, a => a.StartsWith(NoneFoundPrefix, StringComparison.Ordinal));

            /* A successful run that stored no row (no Agent jobs, a stopped Agent, or Express with none) gets the sentence
               that promises no later history. */
            await LogJobHistoryRunAsync(postgres, ct, DateTime.SpecifyKind(AsOf, DateTimeKind.Unspecified).AddHours(-1), "SUCCESS");
            var ranEmpty = Assumptions(await DarlingMcpPerfCastMaintenanceTools.GetMaintenanceJobsAsync(postgres, OtherServerName, AsOf, ct));
            Assert.Contains(ranEmpty, a => a.StartsWith(NoneFoundPrefix, StringComparison.Ordinal));
            Assert.DoesNotContain(ranEmpty, a => a.StartsWith("No Agent job history is collected for this server yet", StringComparison.Ordinal));
            Assert.DoesNotContain(MaintenanceWindowProjection.JobHistoryNotCollectedAssumption, ranEmpty);

            await using (var command = postgres.CreateCommand("UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1"))
            {
                command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = OtherServerId });
                Assert.Equal(1, await command.ExecuteNonQueryAsync(ct));
            }

            var postgresTarget = Assumptions(await DarlingMcpPerfCastMaintenanceTools.GetMaintenanceJobsAsync(postgres, OtherServerName, AsOf, ct));
            Assert.Contains(MaintenanceWindowProjection.JobHistoryNotCollectedAssumption, postgresTarget);
            Assert.DoesNotContain(postgresTarget, a => a.StartsWith("No Agent job history is collected for this server yet", StringComparison.Ordinal));
            Assert.DoesNotContain(postgresTarget, a => a.StartsWith(NoneFoundPrefix, StringComparison.Ordinal));
        });
    }

    /// <summary>#10750: an untagged server whose engine has no Agent job history answers not_collected with the engine's reason,
    /// never empty with a hint to tag a job it cannot have.</summary>
    [Theory]
    [InlineData("UPDATE servers SET sql_engine_edition = 5 WHERE server_id = $1", "Azure SQL Database")]
    [InlineData("UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", "PostgreSQL")]
    public async Task AnUntaggedServer_WhoseEngineHasNoAgentJobHistory_AnswersNotCollected(string engine, string named)
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            await AlterServerAsync(postgres, ct, engine);

            var root = Parse(await DarlingMcpPerfCastMaintenanceTools.GetMaintenanceJobsAsync(postgres, ServerName, AsOf, ct));
            Assert.Equal("not_collected", root.GetProperty("status").GetString());
            var message = root.GetProperty("message").GetString();
            Assert.Contains(named, message, StringComparison.Ordinal);
            Assert.EndsWith(DarlingMcpHeadroomMaintenance.NotProjectedSentence, message, StringComparison.Ordinal);
            Assert.DoesNotContain("set_maintenance_job", message, StringComparison.Ordinal);
        });
    }

    /// <summary>#10750: an untagged Azure SQL Database whose registry read fails makes no claim, so the list keeps its empty
    /// answer. The hook throws before the read is sent.</summary>
    [Fact]
    public async Task AnUntaggedServer_WhoseEngineReadFails_AnswersEmpty()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            await AlterServerAsync(postgres, ct, "UPDATE servers SET sql_engine_edition = 5 WHERE server_id = $1");
            string json;
            DarlingEngineCapability.ReasonsReadSeam.Value = static (_, _) => throw new InvalidOperationException("The registry read failed.");
            try
            {
                json = await DarlingMcpPerfCastMaintenanceTools.GetMaintenanceJobsAsync(postgres, ServerName, AsOf, ct);
            }
            finally
            {
                DarlingEngineCapability.ReasonsReadSeam.Value = null;
            }

            Assert.Equal("empty", Status(json));
        });
    }

    /// <summary>#10750: a set on an engine with no Agent job history answers invalid with the engine's reason and writes no
    /// row, since the tag could never be projected.</summary>
    [Fact]
    public async Task ASetOnAnAzureSqlDatabase_IsInvalid_AndWritesNothing()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            await AlterServerAsync(postgres, ct, "UPDATE servers SET sql_engine_edition = 5 WHERE server_id = $1");

            var root = Parse(await AsCaller("named token ops", () =>
                DarlingMcpPerfCastMaintenanceTools.SetMaintenanceJobAsync(postgres, ServerName, IndexJob, "index_maintenance", "06:00", AsOf, null, ct)));
            Assert.Equal("invalid", root.GetProperty("status").GetString());
            var message = root.GetProperty("message").GetString();
            Assert.Contains(CollectorEngineCapability.DescribeEngineEdition(5), message, StringComparison.Ordinal);
            Assert.EndsWith(DarlingMcpPerfCastMaintenanceTools.NotTaggedSentence, message, StringComparison.Ordinal);
            Assert.Equal(0L, await TagRowsAsync(postgres, ct));
        });
    }

    /// <summary>#10750: a Managed Instance and a SQL Server have SQL Agent, so a set on either is saved.</summary>
    [Theory]
    [InlineData(8)]
    [InlineData(3)]
    public async Task ASetOnAnEngineWithAgentJobHistory_IsSaved(int engineEdition)
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            await AlterServerAsync(postgres, ct, "UPDATE servers SET sql_engine_edition = " + engineEdition.ToString(System.Globalization.CultureInfo.InvariantCulture) + " WHERE server_id = $1");

            var set = Parse(await AsCaller("named token ops", () =>
                DarlingMcpPerfCastMaintenanceTools.SetMaintenanceJobAsync(postgres, ServerName, IndexJob, "index_maintenance", "06:00", AsOf, null, ct)));
            Assert.Equal("set", set.GetProperty("status").GetString());
            Assert.True(set.GetProperty("ran_in_last_7_days").GetBoolean());
            Assert.Equal(1L, await TagRowsAsync(postgres, ct));
        });
    }

    /// <summary>#10750: a set whose registry read fails makes no engine claim, so the tag is saved as today. The hook throws
    /// before the read is sent.</summary>
    [Fact]
    public async Task ASetWhoseEngineReadFails_SavesTheTag()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            await AlterServerAsync(postgres, ct, "UPDATE servers SET sql_engine_edition = 5 WHERE server_id = $1");
            string json;
            DarlingEngineCapability.ReasonsReadSeam.Value = static (_, _) => throw new InvalidOperationException("The registry read failed.");
            try
            {
                json = await AsCaller("named token ops", () =>
                    DarlingMcpPerfCastMaintenanceTools.SetMaintenanceJobAsync(postgres, ServerName, IndexJob, "index_maintenance", "06:00", AsOf, null, ct));
            }
            finally
            {
                DarlingEngineCapability.ReasonsReadSeam.Value = null;
            }

            Assert.Equal("set", Status(json));
            Assert.Equal(1L, await TagRowsAsync(postgres, ct));
        });
    }

    private static async Task AlterServerAsync(NpgsqlDataSource postgres, CancellationToken ct, string sql)
    {
        await using var command = postgres.CreateCommand(sql);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        Assert.Equal(1, await command.ExecuteNonQueryAsync(ct));
    }

    /// <summary>The server's rows in <c>config.perfcast_maintenance_jobs</c>, counted in the table itself.</summary>
    private static async Task<long> TagRowsAsync(NpgsqlDataSource postgres, CancellationToken ct)
    {
        await using var command = postgres.CreateCommand("SELECT count(*) FROM config.perfcast_maintenance_jobs WHERE server_id = $1");
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>The start of the sentence a server gets when the job history collector ran on it and stored no row.</summary>
    private const string NoneFoundPrefix = "The job history collector runs on this server but stored no Agent job history";

    private static async Task LogJobHistoryRunAsync(NpgsqlDataSource postgres, CancellationToken ct, DateTime at, string status)
    {
        await using var command = postgres.CreateCommand(
            "INSERT INTO collection_log (log_id, collection_time, server_id, server_name, collector_name, status, duration_ms, rows_collected, error_message) VALUES ($1, $2, $3, $4, 'job_history', $5, 100, 0, NULL)");
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(OtherServerId);
        command.Parameters.AddWithValue(OtherServerName);
        command.Parameters.AddWithValue(status);
        Assert.Equal(1, await command.ExecuteNonQueryAsync(ct));
    }

    /// <summary>#10632: on a C collation store two tags that differ only by a capital outside ASCII are two rows, and each
    /// is its own job to the projection and the list: three sized runs each are too few, never one six-run fit, and the
    /// second row has its own projection.</summary>
    [Fact]
    public async Task TwoTagsThatDifferByANonAsciiCapital_OnACCollationStore_AreTwoJobs()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            const string upper = "Sauvegarde COMPLÈTE";
            const string lower = "Sauvegarde complète";
            foreach (var tag in new[] { upper, lower })
            {
                Assert.Equal("set", Status(await AsCaller("named token ops", () =>
                    DarlingMcpPerfCastMaintenanceTools.SetMaintenanceJobAsync(postgres, ServerName, tag, "backup", "06:00", AsOf, null, ct))));
            }

            /* Three runs each, on days whose totals spread past the 5% a fit needs when the six are pooled. */
            await SeedJobRunsAsync(postgres, ct, upper, -13, -9, -5);
            await SeedJobRunsAsync(postgres, ct, lower, -12, -8, -4);

            var (tags, result) = await DarlingPerfCastMaintenanceReader.ProjectTaggedAsync(postgres, ServerId, AsOf, 90, 1m, 30, ct);
            Assert.Equal(2, tags.Count);
            foreach (var name in new[] { upper, lower })
            {
                var job = Assert.Single(result.Jobs, j => j.JobName == name);
                Assert.Equal(3, job.FittedRuns);
                Assert.Equal(MaintenanceProjectionStatus.TooFewRuns, job.Status);
            }

            var listed = Parse(await DarlingMcpPerfCastMaintenanceTools.GetMaintenanceJobsAsync(postgres, ServerName, AsOf, ct))
                .GetProperty("jobs").EnumerateArray().ToList();
            Assert.Equal(2, listed.Count);
            foreach (var row in listed)
            {
                var projection = row.GetProperty("projection");
                Assert.Equal(JsonValueKind.Object, projection.ValueKind);
                Assert.Equal("too_few_runs", projection.GetProperty("status").GetString());
            }
        }, cCollation: true);
    }

    /// <summary>#10632: a direct caller that passes two tags differing only in ASCII case gets each run once per tag, as its
    /// own job, never each run twice in one fit.</summary>
    [Fact]
    public async Task TwoTagsThatDifferOnlyInAsciiCase_DoNotCountARunTwice()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            var tags = new[]
            {
                new MaintenanceJobTag(IndexJob, MaintenanceJobKind.IndexMaintenance, new TimeOnly(6, 0)),
                new MaintenanceJobTag(IndexJob.ToUpperInvariant(), MaintenanceJobKind.IndexMaintenance, new TimeOnly(6, 0)),
            };
            var result = await DarlingPerfCastMaintenanceReader.ProjectAsync(postgres, ServerId, tags, AsOf, 90, 1m, 30, ct);
            Assert.Equal(2, result.Jobs.Count);
            Assert.All(result.Jobs, j => Assert.Equal(14, j.FittedRuns));
        });
    }

    /// <summary>One successful outcome row of <paramref name="job"/> at 02:00 local on each of <paramref name="days"/>, with
    /// a duration that grows with that day's total.</summary>
    private static async Task SeedJobRunsAsync(NpgsqlDataSource postgres, CancellationToken ct, string job, params int[] days)
    {
        foreach (var d in days)
        {
            var start = LocalDay(d).AddHours(2);
            await using var command = postgres.CreateCommand(
                @"INSERT INTO job_history (job_history_id, collection_time, server_id, server_name, instance_id,
                                           job_id, job_name, job_enabled, category_name, step_id, step_name, run_status,
                                           run_status_desc, run_datetime, run_duration_seconds, retries_attempted, message)
                  VALUES ($1, $2, $3, $4, $5, $6, $7, true, 'Database Maintenance', 0, '(Job outcome)', 1, 'Succeeded', $8, $9, 0, 'The job succeeded.')");
            command.Parameters.AddWithValue(IdBase + Interlocked.Increment(ref _nextId));
            command.Parameters.AddWithValue(DateTime.SpecifyKind(AsOf, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(ServerName);
            command.Parameters.AddWithValue((long)(start - LocalDay(-30)).TotalHours * 10 + 1);
            command.Parameters.AddWithValue("job-" + job);
            command.Parameters.AddWithValue(job);
            command.Parameters.AddWithValue(start);
            command.Parameters.AddWithValue(3000L + 100L * (d + 14));
            Assert.Equal(1, await command.ExecuteNonQueryAsync(ct));
        }
    }

    private static List<string> Assumptions(string json) =>
        Parse(json).GetProperty("assumptions").EnumerateArray().Select(a => a.GetString()!).ToList();

    /// <summary>Runs <paramref name="change"/> uncommitted in another session, starts <paramref name="call"/>, waits until a
    /// session of the scratch store waits on a lock (or the call ends first), then commits the change and returns the
    /// call's answer.</summary>
    private static async Task<string> RaceAsync(NpgsqlDataSource postgres, CancellationToken ct, string change, Func<Task<string>> call)
    {
        await using var other = await postgres.OpenConnectionAsync(ct);
        await using var transaction = await other.BeginTransactionAsync(ct);
        await using (var command = new NpgsqlCommand(change, other, transaction))
        {
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
            Assert.Equal(1, await command.ExecuteNonQueryAsync(ct));
        }

        var running = AsCaller("named token ops", call);
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(ct);
        deadline.CancelAfter(TimeSpan.FromSeconds(60));
        await using (var probe = await postgres.OpenConnectionAsync(ct))
        {
            while (!running.IsCompleted)
            {
                await using var waiting = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'", probe);
                if (Convert.ToInt64(await waiting.ExecuteScalarAsync(deadline.Token), System.Globalization.CultureInfo.InvariantCulture) > 0) break;
                await Task.Delay(20, deadline.Token);
            }
        }

        await transaction.CommitAsync(ct);
        return await running;
    }

    [Fact]
    public async Task AServersTags_GoWithTheServer()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            await PerfCastMaintenanceJobStore.SetAsync(postgres, ServerId, IndexJob, MaintenanceJobKind.IndexMaintenance, new TimeOnly(6, 0), "test", 30, ct);
            await PerfCastMaintenanceJobStore.SetAsync(postgres, OtherServerId, IndexJob, MaintenanceJobKind.IndexMaintenance, new TimeOnly(6, 0), "test", 30, ct);
            await PerfCastMaintenanceJobStore.SetAsync(postgres, OtherServerId, "Nightly full backup", MaintenanceJobKind.Backup, new TimeOnly(4, 0), "test", 30, ct);

            await using (var command = postgres.CreateCommand("DELETE FROM config.config_monitored_servers WHERE server_id = $1"))
            {
                command.Parameters.AddWithValue(OtherServerId);
                await command.ExecuteNonQueryAsync(ct);
            }

            Assert.Empty(await PerfCastMaintenanceJobStore.ReadAsync(postgres, OtherServerId, 30, ct));
            Assert.Equal(ServerId, Assert.Single(await PerfCastMaintenanceJobStore.ReadAsync(postgres, ServerId, 30, ct)).ServerId);
        });
    }

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement;

    private static string? Status(string json) => Parse(json).GetProperty("status").GetString();

    /// <summary>Runs a tool call as the tool filter does: the caller's token identity and client name are set for the call.</summary>
    private static async Task<string> AsCaller(string token, Func<Task<string>> call)
    {
        try
        {
            ReadCaller.SetAmbientMcpCaller(Caller);
            ReadCaller.SetAmbientMcpToken(token);
            return await call();
        }
        finally
        {
            ReadCaller.SetAmbientMcpCaller(null);
            ReadCaller.SetAmbientMcpToken(null);
        }
    }

    private static async Task WithStoreAsync(Func<NpgsqlDataSource, CancellationToken, Task> body, bool cCollation = false)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live PerfCast maintenance job tool tests.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, cCollation: cCollation);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await SeedAsync(connection, ct);
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(postgres, ct);
    }

    private static DateTime LocalDay(int day) => DateTime.SpecifyKind(AsOf.Date.AddDays(day), DateTimeKind.Unspecified);

    private static async Task SeedAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await DarlingMcpTestData.RegisterServerAsync(c, ServerId, ServerName, ct);
        await DarlingMcpTestData.RegisterServerAsync(c, OtherServerId, OtherServerName, ct);
        /* A tag references the control plane's server row, so it goes when the server is removed. */
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ($1, $2, 'h1'), ($3, $4, 'h2')", ServerId, ServerName, OtherServerId, OtherServerName);
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, utc_offset_minutes) VALUES ($1, $2, $3, $4, $5)",
            CollectionIdGenerator.Next(), LocalDay(-30), ServerId, ServerName, OffsetMinutes);

        /* A size total at 03:00 UTC each day, 1000 MB plus 10 MB a day, and the job at 01:00 local (06:00 UTC) each day,
           6000 s plus 4 s per MB of that day's total. */
        for (var d = -13; d <= 0; d++)
        {
            var mb = 1000m + 10m * d;
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc, used_size_mb, total_size_mb) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                CollectionIdGenerator.Next(), LocalDay(d).AddHours(3), ServerId, ServerName, "SalesDb", 1, "file1", "ROWS", mb, mb);
            var start = LocalDay(d).AddHours(1);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO job_history (job_history_id, collection_time, server_id, server_name, instance_id,
                                           job_id, job_name, job_enabled, category_name, step_id, step_name, run_status,
                                           run_status_desc, run_datetime, run_duration_seconds, retries_attempted, message)
                  VALUES ($1, $2, $3, $4, $5, $6, $7, true, 'Database Maintenance', 0, '(Job outcome)', 1, 'Succeeded', $8, $9, 0, 'The job succeeded.')",
                IdBase + Interlocked.Increment(ref _nextId), DateTime.SpecifyKind(AsOf, DateTimeKind.Unspecified), ServerId, ServerName,
                (long)(start - LocalDay(-30)).TotalHours * 10, "job-" + IndexJob, IndexJob, start, 6000L + 4L * (long)mb);
        }
    }
}
