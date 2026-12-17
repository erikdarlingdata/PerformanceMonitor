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
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Text.Json;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Who stops the managed PostgreSQL after the service process that started it died without a stop (#12009).
///
/// <para>The service stops the postmaster at shutdown only when it started it. When the service process is killed or
/// crashes the postmaster keeps running, the next start finds it and used to adopt it for good: no later stop ended it,
/// so an upgrade could not replace the folder and an uninstall could not remove the store. Now a start records the
/// postmaster it made, and a later start that finds that same postmaster still running, with the process that started it
/// gone, owns its stop.</para>
///
/// <para>The record is a small file beside the data directory (with <c>pg.log</c> and the credential files), never inside
/// it: the store upgrade and the folder checks read the data directory's contents. It holds two process identities, each a
/// process id and the process's creation time, because Windows reuses process ids and an id alone can name an unrelated
/// process. The OS creation time is used, not <c>postmaster.pid</c>'s own start line: that file is left behind stale by a
/// crash, so it would still read the same for an unrelated postgres that was given the dead postmaster's id.</para>
///
/// <para>The owner identity is what keeps a second service process (a console run beside the running service, say) from
/// stopping a server whose starter is still alive: the postmaster is only taken over when the process that recorded it is
/// gone. Any doubt (no record, an unreadable one, another postmaster, a starter that is still running or cannot be read)
/// is the earlier behaviour: use the server, never stop it.</para>
/// </summary>
internal static class DarlingPostmasterOwnership
{
    /// <summary>The record, beside the data directory.</summary>
    public const string RecordFileName = "pg-postmaster-owner.json";

    private const int FormatVersion = 1;

    /// <summary>A process as the OS names it: its id and the UTC ticks of its creation time.</summary>
    internal readonly record struct ProcessIdentity(int ProcessId, long StartUtcTicks);

    internal enum ProbeKind
    {
        /// <summary>No process has that id.</summary>
        Absent,

        /// <summary>A process has that id and its creation time was read.</summary>
        Present,

        /// <summary>A process has that id and its creation time could not be read.</summary>
        Unreadable,
    }

    /// <summary>What is running now under a process id.</summary>
    internal readonly record struct ProcessProbe(ProbeKind Kind, long StartUtcTicks)
    {
        public static ProcessProbe Absent => new(ProbeKind.Absent, 0);
    }

    internal enum RecordKind
    {
        Missing,
        Unreadable,
        Present,
    }

    /// <summary>What reading the record gave. <see cref="Postmaster"/> and <see cref="Owner"/> are set only when Present.</summary>
    internal readonly record struct RecordRead(RecordKind Kind, ProcessIdentity Postmaster, ProcessIdentity Owner)
    {
        public static RecordRead Missing => new(RecordKind.Missing, default, default);

        public static RecordRead Unreadable => new(RecordKind.Unreadable, default, default);
    }

    internal enum Verdict
    {
        /// <summary>The postmaster is the recorded one and the process that started it is gone: this service stops it.</summary>
        Owned,

        /// <summary>No record: today's behaviour, the server is used and never stopped.</summary>
        NoRecord,

        /// <summary>A record that could not be read or understood.</summary>
        UnreadableRecord,

        /// <summary>The running postmaster is not the recorded one (another process id or creation time, or it cannot be read).</summary>
        NotTheRecordedPostmaster,

        /// <summary>The process that recorded it is still running, or cannot be told apart from one that is.</summary>
        StarterStillRunning,
    }

    /// <summary>
    /// The decision, from the facts only. <paramref name="livePostmasterPid"/> is the process id on the data directory's
    /// <c>postmaster.pid</c> when that process is a live postgres (null otherwise), <paramref name="livePostmaster"/> what the OS
    /// says about that id now, and <paramref name="starterNow"/> what the OS says about the recorded starter's id now. A
    /// starter whose creation time cannot be read counts as running: the case for taking a server over needs proof that its
    /// starter is gone.
    /// </summary>
    internal static Verdict Decide(RecordRead record, int? livePostmasterPid, ProcessProbe livePostmaster, ProcessProbe starterNow)
    {
        switch (record.Kind)
        {
            case RecordKind.Missing:
                return Verdict.NoRecord;
            case RecordKind.Unreadable:
                return Verdict.UnreadableRecord;
        }

        if (livePostmasterPid is null
            || livePostmasterPid.Value != record.Postmaster.ProcessId
            || livePostmaster.Kind != ProbeKind.Present
            || livePostmaster.StartUtcTicks != record.Postmaster.StartUtcTicks)
        {
            return Verdict.NotTheRecordedPostmaster;
        }

        var starterGone = starterNow.Kind == ProbeKind.Absent
            || (starterNow.Kind == ProbeKind.Present && starterNow.StartUtcTicks != record.Owner.StartUtcTicks);
        return starterGone ? Verdict.Owned : Verdict.StarterStillRunning;
    }

    /// <summary>One plain log line for the verdict. Only <see cref="Verdict.Owned"/> ends with the service stopping the server.</summary>
    internal static string Describe(Verdict verdict, string dataDirectory) => verdict switch
    {
        Verdict.Owned =>
            $"Managed Postgres is already running for {dataDirectory}: it is the one an earlier run of this service started and the process that started it is gone, so this service owns it and will stop it at shutdown",
        Verdict.NoRecord =>
            $"Managed Postgres is already running for {dataDirectory}: no record of this service starting it, so it is used and will not be stopped at shutdown",
        Verdict.UnreadableRecord =>
            $"Managed Postgres is already running for {dataDirectory}: the record of which server this service started cannot be read, so it is used and will not be stopped at shutdown",
        Verdict.NotTheRecordedPostmaster =>
            $"Managed Postgres is already running for {dataDirectory}: it is not the server this service recorded starting, so it is used and will not be stopped at shutdown",
        _ =>
            $"Managed Postgres is already running for {dataDirectory}: the process that started it is still running, so it is used and will not be stopped at shutdown",
    };

    internal static string RecordPathFor(string dataDirectory)
    {
        var parent = Path.GetDirectoryName(Path.TrimEndingDirectorySeparator(Path.GetFullPath(dataDirectory)));
        return Path.Combine(parent ?? dataDirectory, RecordFileName);
    }

    /// <summary>The identity of the running process with this id, or its absence. Never throws.</summary>
    internal static ProcessProbe Probe(int processId)
    {
        try
        {
            using var process = Process.GetProcessById(processId);
            try
            {
                return new ProcessProbe(ProbeKind.Present, process.StartTime.ToUniversalTime().Ticks);
            }
            catch (Exception ex) when (ex is Win32Exception or InvalidOperationException or NotSupportedException)
            {
                /* Exited between the lookup and the read, or access was refused. An exit shows on the next look as
                   Absent; a refusal is Unreadable. */
                try
                {
                    return process.HasExited ? ProcessProbe.Absent : new ProcessProbe(ProbeKind.Unreadable, 0);
                }
                catch (Exception inner) when (inner is Win32Exception or InvalidOperationException or NotSupportedException)
                {
                    return new ProcessProbe(ProbeKind.Unreadable, 0);
                }
            }
        }
        catch (ArgumentException)
        {
            return ProcessProbe.Absent;
        }
    }

    /// <summary>This process's own identity.</summary>
    internal static ProcessIdentity CurrentProcess()
    {
        using var self = Process.GetCurrentProcess();
        return new ProcessIdentity(self.Id, self.StartTime.ToUniversalTime().Ticks);
    }

    internal static RecordRead ReadRecord(string recordPath)
    {
        string text;
        try
        {
            if (!File.Exists(recordPath))
            {
                return RecordRead.Missing;
            }

            text = File.ReadAllText(recordPath);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return RecordRead.Unreadable;
        }

        try
        {
            using var document = JsonDocument.Parse(text);
            var root = document.RootElement;
            if (root.ValueKind != JsonValueKind.Object
                || root.GetProperty("version").GetInt32() != FormatVersion)
            {
                return RecordRead.Unreadable;
            }

            var postmaster = new ProcessIdentity(
                root.GetProperty("postmasterPid").GetInt32(),
                ParseTicks(root.GetProperty("postmasterStartUtc").GetString()));
            var owner = new ProcessIdentity(
                root.GetProperty("ownerPid").GetInt32(),
                ParseTicks(root.GetProperty("ownerStartUtc").GetString()));
            return postmaster.ProcessId > 0 && owner.ProcessId > 0
                ? new RecordRead(RecordKind.Present, postmaster, owner)
                : RecordRead.Unreadable;
        }
        catch (Exception ex) when (ex is JsonException or KeyNotFoundException or InvalidOperationException or FormatException or ArgumentException)
        {
            return RecordRead.Unreadable;
        }
    }

    /// <summary>Writes the record through a temporary file, so a crash mid-write leaves the old record or none, never half of one.</summary>
    internal static void WriteRecord(string recordPath, ProcessIdentity postmaster, ProcessIdentity owner)
    {
        var json = JsonSerializer.Serialize(new
        {
            version = FormatVersion,
            postmasterPid = postmaster.ProcessId,
            postmasterStartUtc = new DateTime(postmaster.StartUtcTicks, DateTimeKind.Utc).ToString("O", CultureInfo.InvariantCulture),
            ownerPid = owner.ProcessId,
            ownerStartUtc = new DateTime(owner.StartUtcTicks, DateTimeKind.Utc).ToString("O", CultureInfo.InvariantCulture),
        });
        var temporary = recordPath + ".tmp";
        File.WriteAllText(temporary, json);
        File.Move(temporary, recordPath, overwrite: true);
    }

    private static long ParseTicks(string? text)
        => DateTime.Parse(text ?? throw new FormatException("no time"), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind).ToUniversalTime().Ticks;
}
