/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Net.Http;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Azure.Core;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>The settings of the server that decide how its log lines are read. The time zone is always UTC on Azure.</summary>
internal sealed record AzureLogFormat(string? LogLinePrefix, PgLogErrorVerbosity Verbosity);

/// <summary>
/// Deadlocks, log events and captured plans of an Azure Database for PostgreSQL flexible server, from its server log files (#13238). The
/// position is saved after the rows are stored, because no reader removes a plan that is stored twice.
/// </summary>
internal sealed class AzureLogIngestor
{
    /// <summary>The <c>collector_state</c> key of the saved position, apart from the keys of the other routes.</summary>
    internal const string PositionKey = "azure_log_position";

    /// <summary>The most bytes one run reads, over all files.</summary>
    internal const long MaxBytesPerRun = 32L * 1024 * 1024;

    private const string PositionPrefix = "azl|1|";
    private const string Source = "the Azure server log files";
    private const string AzureLogin = "azuresu";

    private static readonly TimeSpan FirstWindow = TimeSpan.FromHours(1);

    private static readonly Regex s_sessionLogin = new(
        @"^(?:[0-9A-Z]{5}: )?(?<event>connection authorized|disconnection): .*?\buser=(?<user>[^ ]+)", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /* Azure's own login uses a certificate, and its connection lines come before the line that names the user. */
    private static readonly Regex s_azureAuthenticated = new(
        @"^(?:[0-9A-Z]{5}: )?connection authenticated: identity=""CN=azuresu\.", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    private static readonly Regex s_received = new(@"^(?:[0-9A-Z]{5}: )?connection received: ", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /* The worker's text as a slow statement or in a captured plan. */
    private static readonly Regex s_queryStoreText = new(
        @"^(?:[0-9A-Z]{5}: )?duration: [0-9.]+ ms  (?:(?:statement|parse [^:]*|bind [^:]*|execute [^:]*): |plan:\s+(?:\{\s*""Query Text"": ""|Query Text: ))\s*query_store\.",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    private readonly NpgsqlDataSource _postgres;
    private readonly HttpClient _http;
    private readonly Func<TokenCredential> _credential;
    private readonly Func<int, string, CancellationToken, Task<Dictionary<string, string>>> _load;
    private readonly Func<int, string, IReadOnlyDictionary<string, string>, CancellationToken, Task> _save;
    private readonly ILogger? _logger;

    /* The store's load and save report no failure, so the last position of this process wins over a stored one that is older or absent. */
    private readonly ConcurrentDictionary<(int ServerId, string Collector), (string ResourceId, IReadOnlyDictionary<string, long> Files)> _positions = new();

    /// <summary>The clock, replaced by a test. Nothing in the service sets it.</summary>
    internal Func<DateTime> UtcNow { get; init; } = () => DateTime.UtcNow;

    /// <summary><see cref="MaxBytesPerRun"/>, lowered by a test. Nothing in the service sets it.</summary>
    internal long ByteBudget { get; init; } = MaxBytesPerRun;

    public AzureLogIngestor(
        NpgsqlDataSource postgres, HttpClient http, Func<TokenCredential> credential,
        Func<int, string, CancellationToken, Task<Dictionary<string, string>>> load,
        Func<int, string, IReadOnlyDictionary<string, string>, CancellationToken, Task> save,
        ILogger? logger = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _http = http ?? throw new ArgumentNullException(nameof(http));
        _credential = credential ?? throw new ArgumentNullException(nameof(credential));
        _load = load ?? throw new ArgumentNullException(nameof(load));
        _save = save ?? throw new ArgumentNullException(nameof(save));
        _logger = logger;
    }

    public Task<RdsIngestOutcome> IngestDeadlocksAsync(
        int serverId, string storageName, string host, string? resourceId, AzureLogFormat format, CancellationToken cancellationToken)
        => IngestAsync(PgDeadlocksCollector.Instance, "deadlock report(s)", serverId, storageName, host, resourceId, format,
            entry => entry.Message.Contains("deadlock detected", StringComparison.Ordinal), entries =>
            {
                var rows = new List<PgDeadlocksCollector.Row>();
                var raiseShaped = 0;
                foreach (var entry in entries)
                {
                    if (entry.Severity == "ERROR" && entry.Message.TrimEnd() == "deadlock detected"
                        && !string.IsNullOrWhiteSpace(entry.Detail) && PgDeadlockLogParser.IsRaiseShaped(entry))
                    {
                        raiseShaped++;
                    }
                    else if (PgDeadlockLogParser.FromEntry(entry) is { } deadlock)
                    {
                        rows.Add(new PgDeadlocksCollector.Row(
                            OccurredAtUtc: deadlock.OccurredAtUtc,
                            VictimPid: deadlock.VictimPid,
                            ParticipantCount: deadlock.ParticipantCount,
                            DeadlockHash: deadlock.DeadlockHash,
                            LockModes: deadlock.LockModes,
                            Resources: deadlock.Resources,
                            VictimStatement: deadlock.VictimStatement,
                            GraphText: deadlock.GraphText));
                    }
                }

                return (rows, RdsIngestOutcome.Read(0, raiseShapedSkipped: raiseShaped));
            }, cancellationToken);

    public Task<RdsIngestOutcome> IngestLogEventsAsync(
        int serverId, string storageName, string host, string? resourceId, AzureLogFormat format, PgLogHashKey logHashKey, string? monitoringLogin,
        CancellationToken cancellationToken)
        => IngestAsync(PgLogEventsCollector.Instance, "log event(s)", serverId, storageName, host, resourceId, format, _ => true, entries =>
        {
            var events = new PgLogEventClassifier(logHashKey).Classify(entries, monitoringLogin);
            var dropped = PgSlowStatementCap.Apply(events, PgSlowStatementCap.MaxRowsPerCycle);
            return (events, RdsIngestOutcome.Read(0, slowStatementsDropped: dropped));
        }, cancellationToken);

    public Task<RdsIngestOutcome> IngestPlansAsync(
        int serverId, string storageName, string host, string? resourceId, AzureLogFormat format, CancellationToken cancellationToken)
        => IngestAsync(PgPlanCaptureCollector.Instance, "auto_explain plan(s)", serverId, storageName, host, resourceId, format,
            entry => entry.Message.Contains(" ms  plan:", StringComparison.Ordinal), entries =>
            {
                var rows = PgPlanCaptureCollector.PlanRowsFromCsvEntries(entries, out var forged, out var unreadable);
                return (rows, RdsIngestOutcome.Read(0, forgedCaptures: forged, unreadablePlans: unreadable));
            }, cancellationToken);

    private async Task<RdsIngestOutcome> IngestAsync<TRow>(
        PostgresCollectorDefinitionBase<TRow> definition, string what, int serverId, string storageName, string host, string? resourceId,
        AzureLogFormat format, Func<PgLogEntry, bool> wanted, Func<List<PgLogEntry>, (List<TRow> Rows, RdsIngestOutcome Counts)> rowsOf,
        CancellationToken cancellationToken)
    {
        if (AzureMonitorClient.Recheck(resourceId, host) is { } refusal)
        {
            throw new AzureMonitorPreconditionException(refusal);
        }

        var id = AzureResourceSettings.Normalize(resourceId)!;
        var client = new AzureMonitorClient(_http, _credential, AzureMonitorClient.RequestTimeout);
        var token = await client.GetTokenAsync(cancellationToken);
        var files = AzureLogFiles.Parse(await client.GetLogFilesAsync(token, id, cancellationToken));
        if (files.Count == 0)
        {
            throw new AzureMonitorPreconditionException(
                "Azure lists no server log file for this server. Set the server parameter logfiles.download_enable to on. The first file appears about 25 minutes later.");
        }

        var store = new RdsStorePhase(null);
        var position = await store.TimeAsync(() => PositionAsync(serverId, definition.Name, id, cancellationToken));
        var (parts, readTo, skipped) = await DownloadAsync(files, position, cancellationToken);
        var lines = ReadLines(parts, format, wanted);

        var (rows, counts) = rowsOf(lines.Entries);
        var written = rows.Count == 0
            ? 0
            : await store.TimeAsync(() => RdsCopyWriter.WriteAsync(definition, _postgres, _logger, serverId, storageName, rows, what, Source, cancellationToken));

        if (readTo.Count > 0)
        {
            _positions[(serverId, definition.Name)] = (id, readTo);
            await store.TimeAsync(async () =>
            {
                await _save(serverId, definition.Name, new Dictionary<string, string>(StringComparer.Ordinal) { [PositionKey] = FormatPosition(id, readTo) }, cancellationToken);
                return true;
            });
        }

        return counts with
        {
            Rows = written,
            StoreMs = store.ElapsedMs,
            ForeignZoneLines = lines.ForeignZone,
            ErrorVerbosityReread = lines.OtherFormat,
            ReadGapNote = NoteOf(skipped, lines.Unreadable),
        };
    }

    /// <summary>The unread part of every file since the position, oldest file first, and the read-to byte of the newest two.</summary>
    private async Task<(List<ReadOnlyMemory<byte>> Parts, Dictionary<string, long> ReadTo, long Skipped)> DownloadAsync(
        List<AzureLogFile> files, IReadOnlyDictionary<string, long>? position, CancellationToken cancellationToken)
    {
        var oldest = position?.Keys.Min(StringComparer.Ordinal);
        var since = UtcNow() - FirstWindow;
        var due = files.Where(file => oldest is null ? file.ModifiedUtc >= since : string.CompareOrdinal(file.Name, oldest) >= 0).ToList();

        var parts = new List<ReadOnlyMemory<byte>>();
        var readTo = new Dictionary<string, long>(StringComparer.Ordinal);
        var budget = ByteBudget;
        var skipped = 0L;
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        limit.CancelAfter(AzureLogFiles.DownloadTimeout);
        try
        {
            /* Newest first, so what the limit leaves out is the oldest part. */
            foreach (var file in due.AsEnumerable().Reverse())
            {
                var from = position?.GetValueOrDefault(file.Name) ?? 0;
                AzureLogPart part;
                if (budget > 0 || readTo.Count < 2)
                {
                    /* The list rounds sizes, so a saved position always comes from the file itself. */
                    part = await AzureLogFiles.ReadAsync(_http, file, from, Math.Max(budget, 1), limit.Token);
                }
                else
                {
                    var size = Math.Max(from, file.SizeInKb * 1024);
                    part = new AzureLogPart(default, size, size - from);
                }

                parts.Add(part.Lines);
                budget -= part.Lines.Length;
                skipped += part.SkippedBytes;
                /* Everything older than a skipped part is skipped too, also when the start of a line was cut off the budget. */
                budget = part.SkippedBytes > 0 ? 0 : budget;
                if (readTo.Count < 2)
                {
                    readTo[file.Name] = part.ReadTo;
                }
            }
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new AzureMonitorTimeoutException("Azure storage did not send the server log files in time. The next run retries.");
        }

        parts.Reverse();
        return (parts, readTo, skipped);
    }

    private static (List<PgLogEntry> Entries, int Unreadable, int ForeignZone, bool OtherFormat) ReadLines(
        List<ReadOnlyMemory<byte>> parts, AzureLogFormat format, Func<PgLogEntry, bool> wanted)
    {
        var entries = new List<PgLogEntry>();
        var azureSessions = new HashSet<string>(StringComparer.Ordinal);
        var received = new Dictionary<string, int>(StringComparer.Ordinal);
        var azureReceived = new HashSet<int>();
        var unreadable = 0;
        var foreignZone = 0;
        var otherFormat = false;
        var verbosity = format.Verbosity;
        foreach (var part in parts)
        {
            var rest = part;
            while (rest.Length > 0)
            {
                var end = rest.Span.IndexOf((byte)'\n');
                var line = Encoding.UTF8.GetString(rest.Span[..end]).TrimEnd('\r');
                rest = rest[(end + 1)..];
                if (line.Length == 0)
                {
                    continue;
                }

                if (AzureLogText.Read(line, format.LogLinePrefix, verbosity, out var session, out var foreign) is not { } entry)
                {
                    foreignZone += foreign ? 1 : 0;
                    unreadable += foreign ? 0 : 1;
                    continue;
                }

                /* The setting changed since it was read. A deadlock or plan after this line is read once, so it cannot wait for the next run. */
                if (AzureLogText.ShowsVerbose(entry, verbosity))
                {
                    otherFormat = true;
                    verbosity = PgLogErrorVerbosity.Verbose;
                    entry = AzureLogText.Read(line, format.LogLinePrefix, verbosity, out session, out _) ?? entry;
                }

                var azures = IsAzures(entry, session, azureSessions);
                if (azures && received.Remove(session, out var opening))
                {
                    azureReceived.Add(opening);
                }

                if (!azures && wanted(entry))
                {
                    if (IsServersOwn(entry) && s_received.IsMatch(entry.Message))
                    {
                        received[session] = entries.Count;
                    }

                    entries.Add(entry);
                }
            }
        }

        return (azureReceived.Count == 0 ? entries : entries.Where((_, index) => !azureReceived.Contains(index)).ToList(), unreadable, foreignZone, otherFormat);
    }

    /// <summary>Whether Azure's own login or its Query Store worker wrote the record.</summary>
    private static bool IsAzures(PgLogEntry entry, string session, HashSet<string> azureSessions)
    {
        if (IsServersOwn(entry) && s_received.IsMatch(entry.Message))
        {
            /* A process id is used again by a later session. */
            azureSessions.Remove(session);
        }
        else if (IsServersOwn(entry) && s_azureAuthenticated.IsMatch(entry.Message))
        {
            azureSessions.Add(session);
            return true;
        }
        else if (IsServersOwn(entry) && s_sessionLogin.Match(entry.Message) is { Success: true } login)
        {
            azureSessions.Remove(session);
            if (login.Groups["user"].Value == AzureLogin)
            {
                if (login.Groups["event"].Value != "disconnection")
                {
                    azureSessions.Add(session);
                }

                return true;
            }
        }

        return entry.UserName == AzureLogin
            || azureSessions.Contains(session)
            || (entry.Statement?.TrimStart().StartsWith("query_store.", StringComparison.Ordinal) ?? false)
            || s_queryStoreText.IsMatch(entry.Message);
    }

    /// <summary>A client can RAISE the text of a connection line, but its record then has a CONTEXT. The server's own has none.</summary>
    private static bool IsServersOwn(PgLogEntry entry) => entry is { Severity: "LOG", Context: null, Statement: null };

    private static string? NoteOf(long skippedBytes, int unreadableLines)
    {
        var notes = new List<string>();
        if (skippedBytes > 0)
        {
            notes.Add(string.Create(CultureInfo.InvariantCulture, $"{Math.Max(skippedBytes / 1048576.0, 0.1):0.0} MB of the server log were not read, because one run reads at most {MaxBytesPerRun / 1048576} MB"));
        }

        if (unreadableLines > 0)
        {
            notes.Add(string.Create(CultureInfo.InvariantCulture, $"{unreadableLines} line(s) of the server log could not be read. A log_line_prefix other than Azure's default needs a time (%m or %t) and [%p]"));
        }

        return notes.Count == 0 ? null : string.Join(". ", notes);
    }

    private async Task<IReadOnlyDictionary<string, long>?> PositionAsync(int serverId, string collector, string resourceId, CancellationToken cancellationToken)
    {
        if (_positions.TryGetValue((serverId, collector), out var held) && held.ResourceId == resourceId)
        {
            return held.Files;
        }

        var state = await _load(serverId, collector, cancellationToken);
        return ParsePosition(state.GetValueOrDefault(PositionKey), resourceId);
    }

    internal static string FormatPosition(string resourceId, IReadOnlyDictionary<string, long> files)
        => PositionPrefix + resourceId + "|" + string.Join(",", files.OrderBy(file => file.Key, StringComparer.Ordinal)
            .Select(file => file.Key + ":" + file.Value.ToString(CultureInfo.InvariantCulture)));

    /// <summary>The saved read-to byte of each file, or null for no value, another resource id or a text that does not parse.</summary>
    internal static IReadOnlyDictionary<string, long>? ParsePosition(string? value, string resourceId)
    {
        var head = PositionPrefix + resourceId + "|";
        if (value is null || !value.StartsWith(head, StringComparison.Ordinal))
        {
            return null;
        }

        var files = new Dictionary<string, long>(StringComparer.Ordinal);
        foreach (var item in value[head.Length..].Split(','))
        {
            var parts = item.Split(':');
            if (parts.Length != 2 || !long.TryParse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture, out var bytes))
            {
                return null;
            }

            files[parts[0]] = bytes;
        }

        return files;
    }
}
