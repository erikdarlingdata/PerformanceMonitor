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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Common.KnownPatterns;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #6334: the known-pattern entries (<c>config.config_known_patterns</c>, V214) over a Postgres data source.
/// <para><see cref="LoadAllAsync"/> includes expired entries, because an alert is matched against the entries in force
/// at its time (<see cref="KnownPatternMatcher"/>).</para>
/// <para>Writes go through the owner-rights functions <c>config.insert_known_pattern</c>, <c>update_known_pattern</c>,
/// <c>update_known_pattern_if_unchanged</c> and <c>delete_known_pattern</c> (<see cref="DarlingManagedRoles.BuildKnownPatternFunctionsSql"/>), the only write the
/// viewer and admin roles hold on the table. <see cref="KnownPatternInput.Validate"/> checks input first, so editors
/// refuse alike, with <see cref="ArgumentException"/>. An add past <see cref="KnownPatternMatcher.MaxEntries"/> is
/// refused (DL409).</para>
/// </summary>
public sealed class PgKnownPatternStore
{
    /// <summary>The store function's own refusal (#6398): the sentence it raised plus the SqlState it raised it with, so a caller names the
    /// cause (<c>DL404</c>, a server id that names no monitored server; <c>DL409</c>, the entry cap) from the code, never from the prose.
    /// Still an <see cref="ArgumentException"/>, so every caller that already catches that keeps working. <see cref="Exception.Message"/>
    /// is the store's sentence alone.</summary>
    internal sealed class StoreRefusedException(string sentence, string sqlState) : ArgumentException(sentence)
    {
        public string SqlState { get; } = sqlState;
    }

    /// <summary>The name of the monitored server definition with this id, or null when there is none. Reads
    /// <c>config.config_monitored_servers</c>, the table the store functions check (DL404) and both editors' server pickers list (the Viewer's
    /// grid, the web page's <c>/api/admin/servers</c>), so a server an editor shows is a server this accepts. Not the <c>servers</c> registry:
    /// that one has no row for a server added but not yet connected, and keeps its row for one whose definition was removed.</summary>
    internal static async Task<string?> MonitoredServerNameAsync(NpgsqlDataSource postgres, int serverId)
    {
        await using var command = postgres.CreateCommand("SELECT name FROM config.config_monitored_servers WHERE server_id = $1");
        command.CommandTimeout = CommandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        return await command.ExecuteScalarAsync() as string;
    }

    private const int CommandTimeoutSeconds = 30;

    private const string SelectColumns =
        "id, server_id, metric_name, time_of_day, time_zone, window_minutes, note, created_by, created_at_utc, expires_at_utc, updated_by, updated_at_utc";

    /// <summary>Rows already reported as unreadable (id and reason), so a row that stays bad is logged once per process, not once per read.</summary>
    private static readonly ConcurrentDictionary<string, byte> ReportedUnreadable = new(StringComparer.Ordinal);

    /// <summary>The service's logger for rows the reader skips; set once at startup by the first host that has one.</summary>
    private static ILogger? _sharedLogger;

    private readonly NpgsqlDataSource _postgres;
    private readonly ILogger? _logger;

    public PgKnownPatternStore(NpgsqlDataSource postgres, ILogger? logger = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _logger = logger;
    }

    /// <summary>Gives rows skipped by readers that were built without a logger (the MCP tools) somewhere to report. First caller wins.</summary>
    internal static void UseSharedLogger(ILogger logger) => Interlocked.CompareExchange(ref _sharedLogger, logger, null);

    /// <summary>
    /// Every entry that can be read, oldest id first. A store fault propagates: an empty list must mean "no entries", never
    /// "could not read them". A row that cannot be read (a value the model cannot hold) is skipped and reported once with
    /// its id, so one bad row never breaks the rest. The table's CHECKs keep such rows out, but a restore can hold one.
    /// </summary>
    public async Task<IReadOnlyList<KnownPattern>> LoadAllAsync(CancellationToken cancellationToken = default)
    {
        var entries = new List<KnownPattern>();
        await using var command = _postgres.CreateCommand(
            $"SELECT {SelectColumns} FROM config.config_known_patterns ORDER BY id");
        command.CommandTimeout = CommandTimeoutSeconds;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var id = reader.GetInt64(0);
            try
            {
                entries.Add(new KnownPattern(
                    id,
                    reader.IsDBNull(1) ? null : reader.GetInt32(1),
                    reader.IsDBNull(2) ? null : reader.GetString(2),
                    reader.IsDBNull(3) ? null : reader.GetFieldValue<TimeOnly>(3),
                    reader.IsDBNull(4) ? null : reader.GetString(4),
                    reader.GetInt32(5),
                    reader.GetString(6),
                    reader.IsDBNull(7) ? null : reader.GetString(7),
                    reader.GetDateTime(8),
                    reader.IsDBNull(9) ? null : reader.GetDateTime(9),
                    reader.IsDBNull(10) ? null : reader.GetString(10),
                    reader.IsDBNull(11) ? null : reader.GetDateTime(11)));
            }
            catch (Exception ex) when (ex is InvalidCastException or ArgumentException or OverflowException or FormatException or InvalidOperationException)
            {
                ReportUnreadable(id, ex);
            }
        }

        return entries;
    }

    private void ReportUnreadable(long id, Exception ex)
    {
        var reason = ex.Message.Length > 200 ? ex.Message[..200] : ex.Message;
        if (!ReportedUnreadable.TryAdd(id.ToString(System.Globalization.CultureInfo.InvariantCulture) + ":" + reason, 0))
        {
            return;
        }

        (_logger ?? _sharedLogger)?.LogWarning("Known pattern {Id} cannot be read and is skipped: {Reason}", id, reason);
    }

    /// <summary>
    /// #6398: the one place raw fields become a checked <see cref="KnownPatternInput"/>, shared by the web routes and the
    /// MCP write tools so they refuse alike. Returns the input or the refusal reason, including a server id that
    /// <paramref name="serverLookup"/> (see <see cref="MonitoredServerNameAsync"/>) says is not registered.
    /// </summary>
    internal static async Task<(KnownPatternInput? Input, string? Refusal)> BuildInputAsync(
        int? serverId, string? metricName, string? timeOfDayText, string? timeZone, int? windowMinutes, string? note, string? expiresText,
        Func<int, Task<string?>> serverLookup)
    {
        TimeOnly? timeOfDay = null;
        if (!string.IsNullOrWhiteSpace(timeOfDayText))
        {
            if (!TimeOnly.TryParseExact(timeOfDayText.Trim(), ["HH:mm", "H:mm", "HH:mm:ss"], System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.None, out var parsedTime))
            {
                return (null, "time_of_day must be a time such as 02:00.");
            }

            timeOfDay = parsedTime;
        }

        DateTime? expires = null;
        if (!string.IsNullOrWhiteSpace(expiresText))
        {
            if (!DateTime.TryParse(expiresText.Trim(), System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.AssumeUniversal | System.Globalization.DateTimeStyles.AdjustToUniversal, out var parsedExpiry))
            {
                return (null, "expires_at_utc must be a date and time such as 2026-12-31T00:00:00Z.");
            }

            expires = parsedExpiry;
        }

        var input = new KnownPatternInput(serverId, metricName, timeOfDay, timeZone, windowMinutes, note, expires);

        /* The reason first, so a bad note reads the same here as in the Viewer; then the server, which only the store behind the registry can say. */
        var refusal = input.Validate();
        if (refusal is not null)
        {
            return (null, refusal);
        }

        if (serverId is { } id && await serverLookup(id) is null)
        {
            return (null, $"server_id {id} is not a registered server.");
        }

        return (input, null);
    }

    /// <summary>Adds an entry and returns its id. Throws <see cref="ArgumentException"/> with the reason when the input is refused.</summary>
    public async Task<long> InsertAsync(KnownPatternInput input, string? createdBy, CancellationToken cancellationToken = default)
    {
        var clean = Checked(input);
        await using var command = _postgres.CreateCommand(
            "SELECT config.insert_known_pattern($1, $2, $3, $4, $5, $6, $7, $8)");
        command.CommandTimeout = CommandTimeoutSeconds;
        AddScope(command, clean);
        command.Parameters.Add(Text(string.IsNullOrWhiteSpace(createdBy) ? null : createdBy.Trim()));
        command.Parameters.Add(Timestamp(clean.ExpiresAtUtc));
        try
        {
            return Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken), System.Globalization.CultureInfo.InvariantCulture);
        }
        catch (PostgresException ex) when (ex.SqlState is "DL404" or "DL409")
        {
            /* DL409: the table already holds KnownPatternMatcher.MaxEntries entries (#6398). */
            throw new StoreRefusedException(ex.MessageText, ex.SqlState);
        }
    }

    /// <summary>Replaces an entry's scope, window, note and expiry (not its creator or creation time) and stamps the editor and the time of
    /// the edit. False when no such entry exists. A server id that names no registered server throws <see cref="ArgumentException"/>.</summary>
    public Task<bool> UpdateAsync(long id, KnownPatternInput input, string? updatedBy, CancellationToken cancellationToken = default) =>
        UpdateAsync(id, input, updatedBy, expectedVersion: null, cancellationToken);

    /// <summary>The same edit, refused when the entry is no longer the <paramref name="expectedVersion"/> (<see cref="KnownPattern.Version"/>)
    /// it was opened at. NULL checks nothing.</summary>
    public async Task<KnownPatternEditResult> UpdateIfUnchangedAsync(
        long id, KnownPatternInput input, string? updatedBy, DateTime? expectedVersion, CancellationToken cancellationToken = default)
    {
        if (await UpdateAsync(id, input, updatedBy, expectedVersion, cancellationToken))
        {
            return KnownPatternEditResult.Saved;
        }

        return (await LoadAllAsync(cancellationToken)).Any(e => e.Id == id) ? KnownPatternEditResult.Changed : KnownPatternEditResult.Gone;
    }

    private const string VersionFormat = "yyyy-MM-dd'T'HH:mm:ss.ffffff'Z'";

    /// <summary>An entry's version as the web list carries it: UTC to the microsecond, all that PostgreSQL keeps.</summary>
    internal static string VersionText(KnownPattern entry) => entry.Version.ToString(VersionFormat, CultureInfo.InvariantCulture);

    internal static bool TryParseVersion(string text, out DateTime version) =>
        DateTime.TryParseExact(text, VersionFormat, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out version);

    private async Task<bool> UpdateAsync(long id, KnownPatternInput input, string? updatedBy, DateTime? expectedVersion, CancellationToken cancellationToken)
    {
        var clean = Checked(input);
        await using var command = _postgres.CreateCommand(expectedVersion is null
            ? "SELECT config.update_known_pattern($1, $2, $3, $4, $5, $6, $7, $8, $9)"
            : "SELECT config.update_known_pattern_if_unchanged($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)");
        command.CommandTimeout = CommandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = id });
        AddScope(command, clean);
        command.Parameters.Add(Timestamp(clean.ExpiresAtUtc));
        command.Parameters.Add(Text(string.IsNullOrWhiteSpace(updatedBy) ? null : updatedBy.Trim()));
        if (expectedVersion is not null)
        {
            command.Parameters.Add(Timestamp(expectedVersion));
        }

        try
        {
            return (bool)(await command.ExecuteScalarAsync(cancellationToken))!;
        }
        catch (PostgresException ex) when (ex.SqlState == "DL404")
        {
            throw new StoreRefusedException(ex.MessageText, ex.SqlState);
        }
    }

    /// <summary>Deletes an entry. False when no such entry exists.</summary>
    public async Task<bool> DeleteAsync(long id, CancellationToken cancellationToken = default)
    {
        await using var command = _postgres.CreateCommand("SELECT config.delete_known_pattern($1)");
        command.CommandTimeout = CommandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = id });
        return (bool)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    private static KnownPatternInput Checked(KnownPatternInput input)
    {
        ArgumentNullException.ThrowIfNull(input);
        var refusal = input.Validate();
        if (refusal is not null)
        {
            throw new ArgumentException(refusal);
        }

        return input.Normalize();
    }

    /// <summary>Server, metric, time of day, zone, window, note: the six scope parameters the insert and update functions share, in order.</summary>
    private static void AddScope(NpgsqlCommand command, KnownPatternInput clean)
    {
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = (object?)clean.ServerId ?? DBNull.Value });
        command.Parameters.Add(Text(clean.MetricName));
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Time, Value = (object?)clean.TimeOfDay ?? DBNull.Value });
        command.Parameters.Add(Text(clean.TimeZone));
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = clean.WindowMinutes });
        command.Parameters.Add(Text(clean.Note));
    }

    private static NpgsqlParameter Text(string? value) =>
        new() { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)value ?? DBNull.Value };

    private static NpgsqlParameter Timestamp(DateTime? value) =>
        new()
        {
            NpgsqlDbType = NpgsqlDbType.Timestamp,
            Value = value is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Unspecified) : DBNull.Value,
        };
}
