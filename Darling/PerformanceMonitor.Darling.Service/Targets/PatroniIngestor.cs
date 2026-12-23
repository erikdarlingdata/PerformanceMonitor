using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// Patroni answered that it is not Patroni, or belongs to another cluster (#12875): a setup fault the operator clears. An
/// address that does not answer is a plain failure and is not this type.
/// </summary>
internal sealed class PatroniSetupException(string message) : Exception(message);

/// <summary>What one Patroni run wrote, and the note its run log carries.</summary>
internal readonly record struct PatroniIngestOutcome(int Rows, string? Note);

/// <summary>Stores what <see cref="PatroniClient"/> reads into the two Patroni tables (#12875).</summary>
internal sealed class PatroniIngestor
{
    internal const string NotComparedNote = "The cluster was not compared with this server";

    internal const string NoMembersNote = "Patroni's answer held no member list";

    internal const string NoIdentifierNote = "Patroni sent no system identifier, so no history was stored";

    internal const string NothingNewNote = "no new timeline history this cycle";

    private readonly NpgsqlDataSource _postgres;
    private readonly PatroniClient _client;
    private readonly ILogger? _logger;

    public PatroniIngestor(NpgsqlDataSource postgres, PatroniClient? client = null, ILogger? logger = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _client = client ?? new PatroniClient();
        _logger = logger;
    }

    public async Task<PatroniIngestOutcome> IngestClusterAsync(
        int serverId, string storageName, PatroniOptions options, string? expectedSystemIdentifier, CancellationToken cancellationToken)
    {
        var result = await _client.ReadClusterAsync(options, expectedSystemIdentifier, cancellationToken);
        ThrowIfNotOk(result, options);

        var rows = new List<PgPatroniClusterCollector.Row>
        {
            new(result.Scope, result.SystemIdentifier, PgPatroniClusterCollector.ClusterKind, result.Version, result.Paused),
        };

        foreach (var member in result.Members ?? [])
        {
            rows.Add(new PgPatroniClusterCollector.Row(
                result.Scope, result.SystemIdentifier, PgPatroniClusterCollector.MemberKind, result.Version, result.Paused,
                member.Name, member.Role, member.State, member.Timeline, member.LagBytes, member.ReceiveLagBytes, member.ReplayLagBytes));
        }

        var written = await RdsCopyWriter.WriteAsync(
            PgPatroniClusterCollector.Instance, _postgres, _logger, serverId, storageName, rows, "Patroni cluster row(s)", "Patroni",
            cancellationToken);

        return new PatroniIngestOutcome(written, Notes(result.IdentifierChecked, result.Members is null ? NoMembersNote : null));
    }

    public async Task<PatroniIngestOutcome> IngestHistoryAsync(
        int serverId, string storageName, PatroniOptions options, string? expectedSystemIdentifier, CancellationToken cancellationToken)
    {
        var result = await _client.ReadHistoryAsync(options, expectedSystemIdentifier, cancellationToken);
        ThrowIfNotOk(result, options);

        if (result.SystemIdentifier is not { } identifier)
        {
            return new PatroniIngestOutcome(0, NoIdentifierNote);
        }

        var rows = result.Rows
            .Where(r => r.Timeline is not null && r.Lsn is not null)
            .DistinctBy(r => (r.Timeline, r.Lsn))
            .Select(r => new PgPatroniHistoryCollector.Row(
                result.Scope, identifier, r.Timeline!.Value, r.Lsn!.Value, r.Reason, r.EventTimeUtc, r.NewLeader))
            .ToList();

        if (rows.Count > 0)
        {
            var stored = await GetStoredKeysAsync(serverId, identifier, cancellationToken);
            rows = rows.Where(r => !stored.Contains((r.Timeline, r.Lsn))).ToList();
        }

        if (rows.Count == 0)
        {
            return new PatroniIngestOutcome(0, Notes(result.IdentifierChecked, NothingNewNote));
        }

        var written = await RdsCopyWriter.WriteAsync(
            PgPatroniHistoryCollector.Instance, _postgres, _logger, serverId, storageName, rows, "timeline(s)", "Patroni",
            cancellationToken);

        return new PatroniIngestOutcome(written, Notes(result.IdentifierChecked, null));
    }

    /// <summary>
    /// The client's message names each address. The stored text and the service log, which a support bundle carries, name
    /// its place in the list instead.
    /// </summary>
    private static void ThrowIfNotOk(PatroniResult result, PatroniOptions options)
    {
        if (result.Status == PatroniStatus.Ok)
        {
            return;
        }

        var message = result.Message ?? "Patroni did not answer.";
        for (var i = 0; i < options.Addresses.Count; i++)
        {
            var address = options.Addresses[i];
            message = message.Replace(address.Scheme + "://" + address.Authority, "address " + (i + 1), StringComparison.Ordinal);
        }

        if (result.Status == PatroniStatus.Unreachable)
        {
            throw new InvalidOperationException(message);
        }

        throw new PatroniSetupException(message);
    }

    private static string? Notes(bool identifierChecked, string? other)
    {
        var compared = identifierChecked ? null : NotComparedNote;
        return compared is null ? other : other is null ? compared : compared + ". " + other;
    }

    private async Task<HashSet<(long Timeline, long Lsn)>> GetStoredKeysAsync(int serverId, string identifier, CancellationToken cancellationToken)
    {
        var keys = new HashSet<(long, long)>();

        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.RdsIntake, cancellationToken);
        await using var command = new NpgsqlCommand(
            "SELECT timeline, lsn FROM collect.pg_patroni_history WHERE server_id = $1 AND system_identifier = $2", connection);
        command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(identifier);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        while (await reader.ReadAsync(cancellationToken))
        {
            keys.Add((reader.GetInt64(0), reader.GetInt64(1)));
        }

        return keys;
    }
}
