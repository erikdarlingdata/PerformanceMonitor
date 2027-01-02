/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Investigations;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Windows;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// Lite's agent-note approve screen store (#5903) on a throwaway DuckDB, the twin of Darling's
/// <c>InvestigationNoteDecisionLiveTests</c> store fact: a pending note is absent from the next brief, approving it puts it
/// in, rejecting it keeps it out and keeps the row with its verdict, who decided and when are stamped, a decided note cannot
/// be decided again, and every decision writes its journal row.
/// </summary>
[Collection(global::Lite.Tests.StoreLockRendezvousCollection.Name)]
public sealed class DuckDbInvestigationNoteStoreTests : IDisposable
{
    private static readonly DateTime T0 = new(2026, 10, 15, 12, 0, 0, DateTimeKind.Utc);

    private readonly string _tempDir;
    private readonly DuckDbInitializer _db;
    private readonly DuckDbInvestigationStore _store;
    private DateTime _now = T0;

    public DuckDbInvestigationNoteStoreTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "DuckDbInvestigationNoteStoreTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _db = new DuckDbInitializer(Path.Combine(_tempDir, "lite.duckdb"));
        _db.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        _store = new DuckDbInvestigationStore(_db, () => _now, DuckDbInvestigationStoreTests.TestLockBudget);
    }

    public void Dispose()
    {
        _db.Dispose();
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
        catch (UnauthorizedAccessException) { /* best-effort cleanup */ }
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static InvestigationAlert Alert(DateTime at, string family) =>
        new(1, 7, "srv-7", family, "Blocking", at, new[] { "7:" + family }, null, 20, 100, LeaseMinutes: 15, ExpiryMinutes: 240);

    /// <summary>Opens a request of <paramref name="family"/>, has agent-a report it and propose <paramref name="note"/>, and
    /// returns the request id. The moved clock keeps proposals in the order they were made.</summary>
    private async Task<Guid> ProposeAsync(string family, string note, DateTime at, ServerConnection? server = null)
    {
        _now = at;
        var alert = Alert(at, family);
        if (server is not null)
        {
            alert = alert with { ServerId = RemoteCollectorService.GetServerId(server), ServerName = server.DisplayNameWithIntent };
        }

        var id = (await _store.OpenOrJoinAsync(alert, Ct)).RequestId!.Value;
        var claim = await _store.ClaimAsync(id, "agent-a", Ct);
        Assert.Equal(InvestigationSubmitOutcome.Reported, await _store.SubmitAsync(
            new InvestigationReportSubmission(id, claim.ClaimId!.Value, "agent-a", 1, "real", "a long blocking chain", true,
                "summary", "[{\"tool\":\"get_blocking\"}]") with { ProposedNote = note }, Ct));
        return id;
    }

    private static readonly ServerConnection[] Servers =
    [
        new() { Id = "a", ServerName = "sql-a.example.com", DisplayName = "Sales Reporting" },
        new() { Id = "b", ServerName = "sql-b.example.com", DisplayName = "Sales Reporting" },
        new() { Id = "c", ServerName = "sql-c.example.com", DisplayName = "Billing" },
    ];

    private static SharedServerNames Labels() => ServerConnection.SharedNames(Servers, s => s.DisplayNameWithIntent);

    /// <summary>#14157: the investigations list and the head of one request tell two servers with one name apart.</summary>
    [Fact]
    public async Task InvestigationsOfServersThatShareAName_ShowTheAddress()
    {
        var ids = new[]
        {
            await ProposeAsync("blocking", "note a", T0, Servers[0]),
            await ProposeAsync("resources", "note b", T0.AddMinutes(1), Servers[1]),
            await ProposeAsync("jobs", "note c", T0.AddMinutes(2), Servers[2]),
        };
        var reader = new InvestigationPanelReader(_store, () => _now, Labels);

        var listed = (await reader.ListAsync(null, null, Ct)).Requests.ToDictionary(r => r.RequestId, r => r.ServerName);
        Assert.Contains("sql-a.example.com", listed[ids[0]]);
        Assert.Contains("sql-b.example.com", listed[ids[1]]);
        Assert.Equal("Billing", listed[ids[2]]);

        foreach (var id in ids)
        {
            Assert.Equal(listed[id], (await reader.ReadDetailAsync(id, Ct))!.ServerName);
        }
    }

    /// <summary>#14157: the pending notes tell two servers with one name apart.</summary>
    [Fact]
    public async Task PendingNotesOfServersThatShareAName_ShowTheAddress()
    {
        await ProposeAsync("blocking", "note a", T0, Servers[0]);
        await ProposeAsync("resources", "note b", T0.AddMinutes(1), Servers[1]);
        await ProposeAsync("jobs", "note c", T0.AddMinutes(2), Servers[2]);

        var shown = (await PendingNotesPage.ReadAsync(_store, Ct)).Notes
            .Select(note => new PendingNoteRow(note, Labels())).ToDictionary(r => r.NoteText, r => r.ServerDisplay);

        Assert.Contains("sql-a.example.com", shown["note a"]);
        Assert.Contains("sql-b.example.com", shown["note b"]);
        Assert.Equal("Billing", shown["note c"]);
    }

    private string? Scalar(string sql)
    {
        using var connection = _db.CreateConnection();
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        var value = command.ExecuteScalar();
        return value is null or DBNull ? null : Convert.ToString(value, CultureInfo.InvariantCulture);
    }

    [Fact]
    public async Task APendingNote_IsAbsentFromTheBriefRead_UntilApproved_AndARejectedNoteStaysStoredButOut()
    {
        var approvedRequest = await ProposeAsync("blocking", "approve me: the nightly load blocks for a minute", T0.AddMinutes(-60));
        var rejectedRequest = await ProposeAsync("resources", "reject me: a wrong guess", T0.AddMinutes(-30));
        _now = T0;
        var reader = new DuckDbInvestigationBriefSourceReader(_db, () => T0);

        /* Both wait, oldest first, with the request's server, family and metric and the agent that proposed them. */
        var pending = await _store.ListPendingNotesAsync(200, Ct);
        Assert.Equal(2, pending.Count);
        Assert.Equal("approve me: the nightly load blocks for a minute", pending[0].NoteText);
        Assert.Equal("srv-7", pending[0].ServerName);
        Assert.Equal(7, pending[0].ServerId);
        Assert.Equal("blocking", pending[0].Family);
        Assert.Equal("Blocking", pending[0].MetricName);
        Assert.Equal("agent:agent-a", pending[0].Author);
        Assert.Equal(approvedRequest, pending[0].SourceRequestId);
        Assert.Equal(rejectedRequest, pending[1].SourceRequestId);
        Assert.Equal(T0.AddMinutes(-60), pending[0].ProposedAtUtc);

        /* The composer's approved read does not carry a pending note. */
        var next = (await _store.OpenOrJoinAsync(Alert(T0, "jobs"), Ct)).RequestId!.Value;
        Assert.Empty((await reader.ReadAsync(next, Ct))!.Notes);

        /* Approve: the note joins the brief read, stamped with the approver, and leaves the pending list. */
        Assert.True(await _store.ApproveNoteAsync(pending[0].NoteId, "person:tester", Ct));
        var carried = Assert.Single((await reader.ReadAsync(next, Ct))!.Notes);
        Assert.Equal("approve me: the nightly load blocks for a minute", carried.Text);
        Assert.Equal("person:tester", carried.DecidedBy);
        Assert.Equal("approved|person:tester|2026-10-15 12:00:00", Scalar($@"
SELECT concat_ws('|', state, decided_by, strftime(decided_at, '%Y-%m-%d %H:%M:%S'))
FROM investigation_notes WHERE note_id = {pending[0].NoteId}"));
        Assert.Equal("1", Scalar($@"
SELECT count(*) FROM investigation_journal
WHERE event = 'note_approved' AND actor = 'person:tester' AND request_id = '{approvedRequest}' AND server_id = 7"));
        Assert.Equal(pending[1].NoteId, Assert.Single(await _store.ListPendingNotesAsync(200, Ct)).NoteId);

        /* Reject: the note stays out of the brief read and stays stored, with its verdict, who and when. */
        _now = T0.AddMinutes(5);
        Assert.True(await _store.RejectNoteAsync(pending[1].NoteId, "person:tester", Ct));
        var notes = (await reader.ReadAsync(next, Ct))!.Notes;
        Assert.Single(notes);
        Assert.DoesNotContain(notes, n => n.Text.StartsWith("reject me", StringComparison.Ordinal));
        Assert.Empty(await _store.ListPendingNotesAsync(200, Ct));
        Assert.Equal("rejected|person:tester|reject me: a wrong guess|2026-10-15 12:05:00", Scalar($@"
SELECT concat_ws('|', state, decided_by, note_text, strftime(decided_at, '%Y-%m-%d %H:%M:%S'))
FROM investigation_notes WHERE note_id = {pending[1].NoteId}"));
        Assert.Equal("1", Scalar($@"
SELECT count(*) FROM investigation_journal
WHERE event = 'note_rejected' AND actor = 'person:tester' AND request_id = '{rejectedRequest}'"));

        /* A decided note cannot be decided again either way, and an unknown id changes nothing. */
        Assert.False(await _store.ApproveNoteAsync(pending[1].NoteId, "person:other", Ct));
        Assert.False(await _store.RejectNoteAsync(pending[0].NoteId, "person:other", Ct));
        Assert.False(await _store.ApproveNoteAsync(long.MaxValue, "person:other", Ct));
        Assert.Equal("approved|person:tester,rejected|person:tester", Scalar(
            "SELECT string_agg(state || '|' || decided_by, ',' ORDER BY note_id) FROM investigation_notes"));
        Assert.Equal("2", Scalar("SELECT count(*) FROM investigation_journal WHERE event IN ('note_approved', 'note_rejected')"));
    }

    /* #7217: the pending read takes the store read lock with no token, and that wait has no limit while an archival, compaction
       or archive reset holds the write lock. The Agent Notes window runs its read on the dispatcher, so the read must leave
       the calling thread before it waits. Here a writer holds the write lock on its own thread and the window's read seam is
       called from a pool thread of its own (it needs no dispatcher), the way Loaded and Refresh call it: the call must hand back a task at once (it must
       not block the caller), the task must not finish while the lock is held, and it must list the note once the lock frees. */
    [Fact]
    public async Task TheWindowsRead_DoesNotBlockItsCaller_WhileTheWriteLockIsHeld_AndListsTheNoteOnceItIsFree()
    {
        await ProposeAsync("blocking", "a note to show", T0);

        using var held = new ManualResetEventSlim(false);
        using var release = new ManualResetEventSlim(false);
        using var returned = new ManualResetEventSlim(false);
        /* The write lock is process-wide, and the classes running alongside take it while they build their own databases. A budgeted
           writer polls for it with no queue position for all but the last second of its budget (#7256), and the writers those classes
           park on the lock win every handoff, so the writer here parks for its whole budget instead: it holds the lock as soon as the
           current holder releases, and its budget is the only bound on the wait (#8142). */
        _db.WriteLockParkTail = DuckDbInvestigationStoreTests.TestLockBudget;
        var writer = Task.Factory.StartNew(() =>
        {
            using var writeLock = _db.AcquireWriteLock(DuckDbInvestigationStoreTests.TestLockBudget);
            held.Set();
            release.Wait(TimeSpan.FromMinutes(1));
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

        Task<PendingNotesPage>? read = null;
        var caller = Task.CompletedTask;
        try
        {
            Assert.True(held.Wait(TimeSpan.FromSeconds(30), Ct));
            caller = Task.Factory.StartNew(() =>
            {
                read = InvestigationNotesWindow.ReadPageOffDispatcherAsync(_store);
                returned.Set();
            }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
            Assert.True(returned.Wait(TimeSpan.FromSeconds(10), Ct), "the read blocked its calling thread on the write lock");
            Assert.False(read!.IsCompleted);

            release.Set();
            await writer;
            var page = await read.WaitAsync(TimeSpan.FromSeconds(30), Ct);
            Assert.Equal("a note to show", Assert.Single(page.Notes).NoteText);
        }
        finally
        {
            release.Set();
            await writer;
            await caller.WaitAsync(TimeSpan.FromSeconds(30), CancellationToken.None);
        }
    }

    /* #5903 (round 2): the window reads one more than it lists, so a queue of exactly 200 is not called cut and 201 lists 200
       with the sentence the web Admin page shows. The window binds PendingNotesPage, the seam below the WPF surface. */
    [Fact]
    public async Task ThePendingPage_ListsTwoHundred_AndSaysSoOnlyWhenMoreWait()
    {
        PlantPending(200);
        var exact = await PendingNotesPage.ReadAsync(_store, Ct);
        Assert.Equal(200, exact.Notes.Count);
        Assert.Null(exact.CutNotice);

        PlantPending(1, firstId: 201);
        var cut = await PendingNotesPage.ReadAsync(_store, Ct);
        Assert.Equal(200, cut.Notes.Count);
        Assert.Equal(1, cut.Notes[0].NoteId);
        Assert.Equal(200, cut.Notes[^1].NoteId);
        Assert.Equal("This list shows the oldest 200 pending notes and more are waiting. Approve or reject some and the next ones appear.", cut.CutNotice);
    }

    /// <summary>Plants <paramref name="count"/> pending notes straight into the table, one minute apart from the clock.</summary>
    private void PlantPending(int count, long firstId = 1)
    {
        using var connection = _db.CreateConnection();
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = $@"
INSERT INTO investigation_notes (note_id, note_text, author, state, created_at, expires_at)
SELECT {firstId} + g - 1, 'planted ' || ({firstId} + g - 1), 'agent-a', 'pending',
       TIMESTAMP '2026-10-15 00:00:00' + to_minutes(CAST({firstId} + g - 1 AS BIGINT)), TIMESTAMP '2027-01-01 00:00:00'
FROM generate_series(1, {count}) AS t(g)";
        command.ExecuteNonQuery();
    }

    [Fact]
    public async Task TheLimit_IsClamped_AndABlankDecider_Throws()
    {
        await ProposeAsync("blocking", "one", T0.AddMinutes(-10));
        await ProposeAsync("resources", "two", T0.AddMinutes(-5));
        Assert.Single(await _store.ListPendingNotesAsync(1, Ct));
        Assert.Single(await _store.ListPendingNotesAsync(0, Ct));
        var note = (await _store.ListPendingNotesAsync(10, Ct)).First();
        await Assert.ThrowsAsync<ArgumentException>(() => _store.ApproveNoteAsync(note.NoteId, " ", Ct));
        Assert.Equal(2, (await _store.ListPendingNotesAsync(10, Ct)).Count);
    }

    /* #5903 round 1: a note is born with a 90-day expires_at and the brief read drops one past it, so approving an expired
       pending note would do nothing. The list leaves it out and shows the expiry of the ones it does list. */
    [Fact]
    public async Task AnExpiredPendingNote_IsNotListed_AndAListedNoteShowsItsExpiry()
    {
        await ProposeAsync("blocking", "stale: proposed 100 days ago", T0.AddDays(-100));
        await ProposeAsync("resources", "edge: expires a minute from now", T0.AddDays(-90).AddMinutes(1));
        await ProposeAsync("jobs", "fresh", T0.AddMinutes(-5));
        _now = T0;

        var pending = await _store.ListPendingNotesAsync(200, Ct);
        Assert.Equal(new[] { "edge: expires a minute from now", "fresh" }, pending.Select(n => n.NoteText).ToArray());
        Assert.Equal(T0.AddMinutes(1), pending[0].ExpiresAtUtc);
        Assert.Equal(DateTimeKind.Utc, pending[0].ExpiresAtUtc.Kind);
        Assert.Equal(T0.AddMinutes(-5).AddDays(90), pending[1].ExpiresAtUtc);

        /* The same clock decides the edge: a minute on, the edge note is expired and gone from the list. */
        _now = T0.AddMinutes(1);
        Assert.Equal("fresh", Assert.Single(await _store.ListPendingNotesAsync(200, Ct)).NoteText);
    }

    /// <summary>#14654: an approval of an expired note changes nothing, and a rejection of it works.</summary>
    [Fact]
    public async Task AnExpiredNote_CannotBeApproved_AndCanBeRejected()
    {
        await ProposeAsync("blocking", "stale", T0);
        var noteId = Assert.Single(await _store.ListPendingNotesAsync(200, Ct)).NoteId;
        string? StoredState() => Scalar($"""
SELECT concat_ws('|', state, decided_by, (SELECT count(*) FROM investigation_journal WHERE event IN ('note_approved', 'note_rejected')))
FROM investigation_notes WHERE note_id = {noteId}
""");

        _now = T0.AddDays(90);
        Assert.False(await _store.ApproveNoteAsync(noteId, "person:tester", Ct));
        Assert.Equal("pending|0", StoredState());
        Assert.True(await _store.RejectNoteAsync(noteId, "person:tester", Ct));
        Assert.Equal("rejected|person:tester|1", StoredState());
    }

    /* #5903 round 1: one decided_by rule (1 to 128 characters once trimmed) for every surface. */
    [Fact]
    public async Task ADecidedByOutsideOneTo128Characters_IsRefused_AndNothingChanges()
    {
        await ProposeAsync("blocking", "one", T0.AddMinutes(-10));
        _now = T0;
        var note = Assert.Single(await _store.ListPendingNotesAsync(10, Ct));
        await Assert.ThrowsAsync<ArgumentException>(() => _store.ApproveNoteAsync(note.NoteId, new string('x', 129), Ct));
        await Assert.ThrowsAsync<ArgumentException>(() => _store.RejectNoteAsync(note.NoteId, "", Ct));
        Assert.Equal("0", Scalar("SELECT count(*) FROM investigation_journal WHERE event IN ('note_approved', 'note_rejected')"));

        Assert.True(await _store.ApproveNoteAsync(note.NoteId, "  " + new string('x', 128) + "  ", Ct));
        Assert.Equal(new string('x', 128), Scalar($"SELECT decided_by FROM investigation_notes WHERE note_id = {note.NoteId}"));
    }
}
