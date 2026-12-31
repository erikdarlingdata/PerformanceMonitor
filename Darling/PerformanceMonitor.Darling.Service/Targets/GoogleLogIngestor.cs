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
using System.Threading;
using System.Threading.Tasks;
using Google.Apis.Auth.OAuth2;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>One read of the server log in Cloud Logging. <paramref name="SawAnyLine"/> is false when it holds no line of the instance at all.</summary>
internal readonly record struct GoogleLogOutcome(RdsIngestOutcome Ingest, bool SawAnyLine);

/// <summary>
/// Deadlocks, log events and captured plans of a Cloud SQL or AlloyDB server, from Google Cloud Logging (#13228). The position is saved
/// after the rows are stored, because no reader removes a plan that is stored twice.
/// </summary>
internal sealed class GoogleLogIngestor
{
    /// <summary>The <c>collector_state</c> key of the saved position, apart from the keys of the file and RDS routes.</summary>
    internal const string PositionKey = "google_log_position";

    private const string PositionPrefix = "gcl|1|";
    private const string TimeFormat = "yyyy-MM-dd'T'HH:mm:ss.fffffff'Z'";
    private const string Source = "Google Cloud Logging";

    private readonly NpgsqlDataSource _postgres;
    private readonly HttpClient _http;
    private readonly Func<Task<ITokenAccess>> _credential;
    private readonly Func<int, string, CancellationToken, Task<Dictionary<string, string>>> _load;
    private readonly Func<int, string, IReadOnlyDictionary<string, string>, CancellationToken, Task> _save;
    private readonly ILogger? _logger;

    /* The store's load and save report no failure, so the last position of this process wins over a stored one that is older or absent. */
    private readonly ConcurrentDictionary<(int ServerId, string Collector), (string Name, DateTime At)> _positions = new();

    /// <summary>The clock, replaced by a test. Nothing in the service sets it.</summary>
    internal Func<DateTime> UtcNow { get; init; } = () => DateTime.UtcNow;

    public GoogleLogIngestor(
        NpgsqlDataSource postgres, HttpClient http, Func<Task<ITokenAccess>> credential,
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

    public Task<GoogleLogOutcome> IngestDeadlocksAsync(
        int serverId, string storageName, string? resourceName, bool isAlloyDb, GoogleLogFormat format, CancellationToken cancellationToken)
        => IngestAsync(PgDeadlocksCollector.Instance, GoogleLogPart.Records, "deadlock report(s)", serverId, storageName, resourceName, isAlloyDb, format, read =>
        {
            var rows = new List<PgDeadlocksCollector.Row>();
            var raiseShaped = 0;
            foreach (var entry in read.Entries)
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

            return (rows, RdsIngestOutcome.Read(0, read.ForeignZoneLines, raiseShapedSkipped: raiseShaped));
        }, cancellationToken);

    public Task<GoogleLogOutcome> IngestLogEventsAsync(
        int serverId, string storageName, string? resourceName, bool isAlloyDb, GoogleLogFormat format, PgLogHashKey logHashKey, string? monitoringLogin,
        CancellationToken cancellationToken)
        => IngestAsync(PgLogEventsCollector.Instance, GoogleLogPart.Records, "log event(s)", serverId, storageName, resourceName, isAlloyDb, format, read =>
        {
            var events = new PgLogEventClassifier(logHashKey).Classify(read.Entries, monitoringLogin);
            var dropped = PgSlowStatementCap.Apply(events, PgSlowStatementCap.MaxRowsPerCycle);
            return (events, RdsIngestOutcome.Read(
                0, read.ForeignZoneLines, slowStatementsDropped: dropped,
                errorVerbosityReread: PgLogEntryAssembler.SawTheOtherFormat(read.Entries, format.Verbosity)));
        }, cancellationToken);

    public Task<GoogleLogOutcome> IngestPlansAsync(
        int serverId, string storageName, string? resourceName, bool isAlloyDb, GoogleLogFormat format, CancellationToken cancellationToken)
        => IngestAsync(PgPlanCaptureCollector.Instance, GoogleLogPart.Plans, "auto_explain plan(s)", serverId, storageName, resourceName, isAlloyDb, format, read =>
        {
            var rows = PgPlanCaptureCollector.PlanRowsFromCsvEntries(read.Entries, out var forged, out var unreadable);
            return (rows, RdsIngestOutcome.Read(0, read.ForeignZoneLines, forgedCaptures: forged, unreadablePlans: unreadable + read.UnreadablePlans));
        }, cancellationToken);

    private async Task<GoogleLogOutcome> IngestAsync<TRow>(
        PostgresCollectorDefinitionBase<TRow> definition, GoogleLogPart part, string what, int serverId, string storageName, string? resourceName, bool isAlloyDb,
        GoogleLogFormat format, Func<GoogleLogRead, (List<TRow> Rows, RdsIngestOutcome Counts)> rowsOf, CancellationToken cancellationToken)
    {
        if (GoogleCloudClient.Recheck(resourceName, isAlloyDb) is { } refusal)
        {
            throw new GoogleCloudPreconditionException(refusal);
        }

        var stored = GoogleResourceSettings.Normalize(resourceName)!;
        var name = GoogleResourceSettings.Parse(stored)!;
        var client = new GoogleCloudClient(_http, _credential, GoogleCloudClient.RequestTimeout);
        var token = await client.GetTokenAsync(cancellationToken);

        var store = new RdsStorePhase(null);
        var position = await store.TimeAsync(() => PositionAsync(serverId, definition.Name, stored, cancellationToken));
        var read = await GoogleLogReader.ReadAsync(client, token, name, part, position, UtcNow(), format, cancellationToken);

        var (rows, counts) = rowsOf(read);
        var written = rows.Count == 0
            ? 0
            : await store.TimeAsync(() => RdsCopyWriter.WriteAsync(definition, _postgres, _logger, serverId, storageName, rows, what, Source, cancellationToken));

        _positions[(serverId, definition.Name)] = (stored, read.ReadTo);
        await store.TimeAsync(async () =>
        {
            await _save(serverId, definition.Name, new Dictionary<string, string>(StringComparer.Ordinal) { [PositionKey] = FormatPosition(stored, read.ReadTo) }, cancellationToken);
            return true;
        });

        return new GoogleLogOutcome(counts with { Rows = written, StoreMs = store.ElapsedMs, ReadGapNote = read.Note }, read.SawAnyLine);
    }

    private async Task<DateTime?> PositionAsync(int serverId, string collector, string name, CancellationToken cancellationToken)
    {
        if (_positions.TryGetValue((serverId, collector), out var held) && held.Name == name)
        {
            return held.At;
        }

        var state = await _load(serverId, collector, cancellationToken);
        return ParsePosition(state.GetValueOrDefault(PositionKey), name);
    }

    internal static string FormatPosition(string name, DateTime at)
        => PositionPrefix + name + "|" + at.ToUniversalTime().ToString(TimeFormat, CultureInfo.InvariantCulture);

    /// <summary>The saved time, or null for no value, another resource name or a text that does not parse.</summary>
    internal static DateTime? ParsePosition(string? value, string name)
    {
        var head = PositionPrefix + name + "|";
        return value is not null && value.StartsWith(head, StringComparison.Ordinal)
            && DateTime.TryParseExact(
                value[head.Length..], TimeFormat, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var at)
            ? at
            : null;
    }
}
