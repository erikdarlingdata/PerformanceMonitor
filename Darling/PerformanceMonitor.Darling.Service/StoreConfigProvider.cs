/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The service side of the store&lt;-&gt;service control plane (Stage 1): the service reads its LIVE
/// operational config from the V17 <c>config.*</c> tables instead of only from darling.json. Generalizes
/// the mute-rule load pattern (<see cref="PgMuteRuleStore"/>): on first startup, if a config section is
/// empty, SEED it once from darling.json; thereafter the STORE is authoritative. The worker polls
/// <c>config_service.config_version</c> each sweep and, on change, re-reads and hot-swaps the held
/// <see cref="DarlingConfig"/> in place — the by-reference <see cref="DarlingAlertSettings"/> seam and the
/// runner's <c>() =&gt; config.CapturePlans</c> provider reflect the change immediately.
///
/// <para>Store-unreachable is non-fatal (Lite's mute-store posture): the read/seed methods log a warning
/// and return <c>null</c> / no-op so the service keeps running on the darling.json-loaded config — never
/// worse than before this feature. Timestamps are naive-UTC (Npgsql rejects Kind=Utc against
/// <c>timestamp</c>). Secrets are never plaintext in the store: <c>encrypted_password</c> carries the DPAPI
/// blob, and a darling.json plaintext dev password is backfilled from the in-memory bootstrap config by
/// <c>server_id</c> at read time (so it drives the connect path without ever being written to Postgres).</para>
/// </summary>
public sealed class StoreConfigProvider
{
    private readonly NpgsqlDataSource _postgres;
    private readonly ILogger? _logger;

    /// <summary>
    /// Consecutive failed <see cref="LoadViewAsync"/> attempts, so a persistently unreachable store reports
    /// once rather than on every tick.
    ///
    /// <para>Needed because the control-plane beacon now RETRIES: the <c>config_version</c> watermark
    /// advances only after a reload applies, so a failing reload is re-attempted on each 15 s sweep tick
    /// until it succeeds. That is the behaviour the fix wanted — an operator's change is no longer
    /// discarded by a single failed read — but at one warning per attempt it would emit roughly 5,760 lines
    /// a day against a store that is simply down, burying the collection errors that actually diagnose it.
    /// Reporting the transition, then going quiet, then reporting recovery is the same shape the
    /// <c>#1581</c>/<c>#2170</c> watchdog herd was tamed with.</para>
    ///
    /// <para>Instance state, and that is load-bearing rather than incidental: the worker builds exactly one
    /// provider and keeps it for the life of the collection loop, so the streak spans ticks. A transiently
    /// constructed provider elsewhere simply never accumulates one, which degrades to today's
    /// once-per-call warning rather than to silence.</para>
    /// </summary>
    private int _viewReadFailureStreak;
    private (int Count, bool Waiting) _lastReenterLogged = (-1, false);
    private string? _lastPortWarningsLogged;

    /// <summary>
    /// Says whether the one-time pin step is open and has not been able to run (#5456). Set by the worker right after the
    /// password key start; null (tests, other callers) means it is not waiting.
    /// </summary>
    public Func<bool>? LegacyPinsWaiting { get; set; }

    public StoreConfigProvider(NpgsqlDataSource postgres, ILogger? logger = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _logger = logger;
    }

    /* ---------------- reload beacon ---------------- */

    /// <summary>
    /// Reads <c>config_service.config_version</c> — the reload beacon the worker polls each sweep.
    /// Returns null when the store is unreachable or the single row is missing (the caller keeps its
    /// last-seen version and reloads nothing, never crashing on a transient store blip).
    /// </summary>
    public async Task<long?> ReadConfigVersionAsync(CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.StoreConfig, cancellationToken);
            using var command = new NpgsqlCommand("SELECT config_version FROM config_service WHERE id = 1", connection);
            command.CommandTimeout = ServiceCommandDeadlines.ConfigReloadBeaconSeconds;
            var result = await command.ExecuteScalarAsync(cancellationToken);
            return result is null or DBNull ? null : Convert.ToInt64(result, System.Globalization.CultureInfo.InvariantCulture);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogWarning("Could not read config_version — keeping the current live config: {Message}", ex.Message);
            return null;
        }
    }

    /* ---------------- seed (darling.json -> store, once, only empty sections) ---------------- */

    /// <summary>
    /// Seeds the store from darling.json ONCE — idempotent, seeding only sections that are still empty
    /// (each guarded by a row-count check so a re-seed writes nothing AND fires no config_version bump).
    /// The desired-state tables seed first and <c>config_service</c> (the beacon + completion marker) LAST,
    /// so a seed interrupted before it completes leaves <c>config_service</c> absent — the worker then reads
    /// a null config_version and never reloads a half-seeded store, re-seeding on the next start.
    /// <c>config_collector_schedules</c> is intentionally left empty (absent row =
    /// <see cref="CollectorScheduleDefaults"/>). Failure-isolated: a seed error is warned and the service
    /// proceeds on darling.json.
    /// </summary>
    public async Task SeedIfEmptyAsync(DarlingConfig config, CancellationToken cancellationToken)
    {
        if (config is null)
        {
            throw new ArgumentNullException(nameof(config));
        }

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.StoreConfig, cancellationToken);
            var now = Naive(DateTime.UtcNow);

            if (await CountAsync(connection, "config_alert_settings", cancellationToken) == 0)
            {
                await SeedAlertSettingsAsync(connection, config, now, cancellationToken);
            }

            if (await CountAsync(connection, "config_notification", cancellationToken) == 0)
            {
                await SeedNotificationAsync(connection, config, now, cancellationToken);
            }

            if (await CountAsync(connection, "config_monitored_servers", cancellationToken) == 0)
            {
                await SeedMonitoredServersAsync(connection, config, now, cancellationToken);
            }
            else
            {
                /* #2254: the seed is skipped, so any server added to darling.json AFTER the first start is
                   silently ignored — and --test-connection reads the FILE, so it validates those servers
                   happily while the service never monitors them. #2552: the same skip makes every per-server
                   SETTING in the file dead text for a server that IS registered, which was silent for the
                   same reason and is the more common edit. Say both once per start instead of leaving the
                   operator to discover them. */
                await WarnAboutFileVersusStoreAsync(connection, config, cancellationToken);
            }

            /* #6262: the one setting darling.json still owns after the seed. It has its own failure scope, so a refusal there
               never stops the service row below from being seeded. */
            await SyncRemediationLoginsAsync(connection, config, cancellationToken);
            await SyncHypotheticalIndexLoginsAsync(connection, config, cancellationToken);

            /* LAST — its presence marks the seed complete (the reload gate keys on config_version). */
            if (await CountAsync(connection, "config_service", cancellationToken) == 0)
            {
                await SeedServiceRowAsync(connection, config, now, cancellationToken);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogWarning(
                "Could not seed the config store from darling.json — running on the file config; the store will seed on a later start: {Message}",
                ex.Message);
        }
    }

    /// <summary>One registry row as the login sync reads it: the slot, the connection the row names (the one raw-row mapping every other comparison uses) and <c>modified_at</c>, the token the write is conditional on.</summary>
    internal sealed record StoredLoginRow(int Id, string Name, string? Username, string? Secret, DateTime ModifiedAt, ServerConnectionIdentity Identity);

    /// <summary>One change <see cref="PlanRemediationSync"/> or <see cref="PlanHypotheticalIndexSync"/> found: the registry row to write, what it becomes, the verb for the log, and the <c>modified_at</c> the row had when it was read.</summary>
    internal sealed record RemediationSyncChange(int ServerId, string Name, string? Username, string? Secret, string Action, DateTime ExpectedModifiedAt, ServerConnectionIdentity Identity);

    /// <summary>Why a sync pass left a file entry's login alone.</summary>
    internal enum LoginSyncSkipReason
    {
        /// <summary>The entry has one of the login's two keys and not the other.</summary>
        HalfLogin,

        /// <summary>The entry and the registry do not pair one to one: two entries claim a row, or a name matches more than one row.</summary>
        AmbiguousPairing,

        /// <summary>The row the entry pairs with names another connection (host, port, engine or any other setting the connection rule compares).</summary>
        ConnectionDiffers,

        /// <summary>The secret is a shape the code that connects with this login refuses.</summary>
        SecretShapeRefused,
    }

    /// <summary>A file entry whose login a sync pass did not write, and why. <see cref="Detail"/> is the secret's shape for a refused shape and empty otherwise; it is never a value.</summary>
    internal sealed record LoginSyncSkip(string Name, LoginSyncSkipReason Reason, string Detail);

    /// <summary>What a sync pass will write and what it left alone.</summary>
    internal sealed record LoginSyncPlan(IReadOnlyList<RemediationSyncChange> Changes, IReadOnlyList<LoginSyncSkip> Skips);

    /// <summary>Which of a registered server's two login slots a sync pass writes, how the file's keys map onto it, and which secret shapes the code that connects with the slot accepts.</summary>
    private sealed record LoginSlot(
        string Label, string UserColumn, string SecretColumn, string UserKey, string SecretKey,
        Func<MonitoredServer, string?> FileUser, Func<MonitoredServer, string?> FileSecret, Func<string, bool> AcceptsSecret);

    /* The remediation connection (ResolveRemediationPassword) opens an env:/file: reference, a sealed value or a DPAPI blob; a plain
       password has no arm there, so it is not copied into the store. */
    private static readonly LoginSlot RemediationSlot = new(
        "Remediation login", "remediation_username", "remediation_encrypted_password",
        "remediationUsername", "remediationEncryptedPassword",
        s => s.RemediationUsername, s => s.RemediationEncryptedPassword, DarlingSecrets.RemediationSecretAccepted);

    /* The index-test connection (ResolveHypotheticalIndexPassword) takes an env:/file: reference and nothing else. */
    private static readonly LoginSlot HypotheticalIndexSlot = new(
        "Hypothetical-index login", "hypothetical_index_username", "hypothetical_index_encrypted_password",
        "hypotheticalIndexUsername", "hypotheticalIndexEncryptedPassword",
        s => s.HypotheticalIndexUsername, s => s.HypotheticalIndexEncryptedPassword, DarlingSecretSource.IsReference);

    /// <summary>
    /// #6262: on every start, a darling.json entry that names BOTH keys of a server's remediation login sets or replaces that
    /// registered server's slot. Anything else leaves the slot alone: an entry with neither key (the registry may hold a login that
    /// was set directly in the store, the only way to change one on an existing server before this sync) and an entry with one key
    /// (logged, so the half login is not silent). Turning a server's actions off is done with its action switches, not by removing keys.
    /// A server that is not in the file is never touched. The sync runs as the store owner, so the store's own checks do not apply;
    /// it therefore writes only to a row that pairs with exactly one entry and names the same connection as that entry, and only if
    /// the row has not changed since it was read. Logs one line per change that names the server and the slot's shape, never the
    /// login or the secret. A failing row is warned with its server name and the start goes on.
    /// </summary>
    internal Task SyncRemediationLoginsAsync(
        NpgsqlConnection connection, DarlingConfig config, CancellationToken ct, Func<CancellationToken, Task>? afterRead = null) =>
        SyncLoginSlotAsync(connection, config, RemediationSlot, afterRead, ct);

    /// <summary>
    /// #6262: the same sync, with the same rule, for the PostgreSQL "Test an index" login (#6170). The README documents an owner-role
    /// UPDATE on the store row as a way to set this pair, so a file without the keys must not undo that. The secret is written as the
    /// file has it, so the same-reference check that lets darling.json name one of Darling's own files for this server
    /// (<c>HypotheticalIndexEncryptedPasswordDeclaredByFile</c>) keeps matching, and only an <c>env:</c> or <c>file:</c> reference is
    /// written, the one shape the check accepts.
    /// </summary>
    internal Task SyncHypotheticalIndexLoginsAsync(
        NpgsqlConnection connection, DarlingConfig config, CancellationToken ct, Func<CancellationToken, Task>? afterRead = null) =>
        SyncLoginSlotAsync(connection, config, HypotheticalIndexSlot, afterRead, ct);

    private async Task SyncLoginSlotAsync(
        NpgsqlConnection connection, DarlingConfig config, LoginSlot slot, Func<CancellationToken, Task>? afterRead, CancellationToken ct)
    {
        LoginSyncPlan plan;
        try
        {
            var stored = new List<StoredLoginRow>();
            using (var read = new NpgsqlCommand(
                $"SELECT server_id, name, {slot.UserColumn}, {slot.SecretColumn}, modified_at, {ServerConnectionIdentity.StoredColumns} "
                + "FROM config_monitored_servers",
                connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds })
            await using (var reader = await read.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    stored.Add(new StoredLoginRow(
                        reader.GetInt32(0), reader.IsDBNull(1) ? "" : reader.GetString(1),
                        reader.IsDBNull(2) ? null : reader.GetString(2), reader.IsDBNull(3) ? null : reader.GetString(3),
                        reader.GetDateTime(4),
                        ServerConnectionIdentity.FromStoredColumns(
                            reader.IsDBNull(5) ? null : reader.GetString(5), reader.IsDBNull(6) ? null : reader.GetInt32(6),
                            reader.IsDBNull(7) ? null : reader.GetString(7), reader.IsDBNull(8) ? null : reader.GetString(8),
                            !reader.IsDBNull(9) && reader.GetBoolean(9), reader.IsDBNull(10) ? null : reader.GetString(10),
                            reader.IsDBNull(11) ? null : reader.GetString(11), reader.IsDBNull(12) ? null : reader.GetString(12),
                            !reader.IsDBNull(13) && reader.GetBoolean(13), !reader.IsDBNull(14) && reader.GetBoolean(14),
                            reader.IsDBNull(15) ? null : reader.GetString(15))));
                }
            }

            plan = PlanLoginSync(config.Servers, stored, slot);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            LogSyncFailure(slot, null, ex);
            return;
        }

        foreach (var skip in plan.Skips)
        {
            LogSkip(slot, skip);
        }

        if (afterRead is not null)
        {
            await afterRead(ct);
        }

        foreach (var change in plan.Changes)
        {
            try
            {
                /* The write holds only while the row still has the modified_at AND the connection it was read with. modified_at alone
                   is not enough: a raw UPDATE of the host does not bump it, and when such a transaction commits while this statement
                   waits on the row lock, PostgreSQL re-checks the WHERE against the new row version. With the connection columns in
                   the WHERE a moved row matches nothing, and the next start plans again. Each column is compared the way
                   ServerConnectionIdentity.FromStoredColumns maps it (NULL becomes the empty text, 0 or false). */
                using var write = new NpgsqlCommand(
                    $"UPDATE config_monitored_servers SET {slot.UserColumn} = $2, {slot.SecretColumn} = $3, modified_at = $4 "
                    + "WHERE server_id = $1 AND modified_at = $5 "
                    + "AND COALESCE(host, '') = $6 AND COALESCE(port, 0) = $7 AND COALESCE(engine, '') = $8 "
                    + "AND COALESCE(database, '') = $9 AND COALESCE(read_only_intent, false) = $10 AND COALESCE(auth, '') = $11 "
                    + "AND COALESCE(username, '') = $12 AND COALESCE(encrypt_mode, '') = $13 "
                    + "AND COALESCE(trust_server_certificate, false) = $14 AND COALESCE(multi_subnet_failover, false) = $15",
                    connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
                write.Parameters.AddWithValue(change.ServerId);
                AddNullableText(write, change.Username);
                AddNullableText(write, change.Secret);
                write.Parameters.AddWithValue(Naive(DateTime.UtcNow));
                write.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = change.ExpectedModifiedAt });
                var read = change.Identity;
                write.Parameters.AddWithValue(read.Host ?? "");
                write.Parameters.AddWithValue(read.Port);
                write.Parameters.AddWithValue(read.Engine ?? "");
                write.Parameters.AddWithValue(read.Database ?? "");
                write.Parameters.AddWithValue(read.ReadOnlyIntent);
                write.Parameters.AddWithValue(read.Auth ?? "");
                write.Parameters.AddWithValue(read.Username ?? "");
                write.Parameters.AddWithValue(read.EncryptMode ?? "");
                write.Parameters.AddWithValue(read.TrustServerCertificate);
                write.Parameters.AddWithValue(read.MultiSubnetFailover);
                if (await write.ExecuteNonQueryAsync(ct) > 0)
                {
                    _logger?.LogInformation(
                        "{Slot} for server '{Server}' {Action} from darling.json (secret: {Shape}).",
                        slot.Label, change.Name, change.Action, DarlingSecrets.RemediationSlotShape(change.Secret));
                }
                else
                {
                    _logger?.LogWarning(
                        "{Slot} for server '{Server}' not applied: the registry row changed after it was read. The next start plans it again.",
                        slot.Label, change.Name);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                LogSyncFailure(slot, change.Name, ex);
            }
        }
    }

    private void LogSkip(LoginSlot slot, LoginSyncSkip skip)
    {
        switch (skip.Reason)
        {
            case LoginSyncSkipReason.HalfLogin:
                _logger?.LogWarning(
                    "{Slot} for server '{Server}' not changed: darling.json has only one of {UserKey} and {SecretKey}, so the registry keeps what it has. Set both keys to change the login.",
                    slot.Label, skip.Name, slot.UserKey, slot.SecretKey);
                break;
            case LoginSyncSkipReason.AmbiguousPairing:
                _logger?.LogWarning(
                    "{Slot} for server '{Server}' not applied: it does not pair with one registered server (two entries claim the same row, or the name matches more than one). Give each server its own id and name.",
                    slot.Label, skip.Name);
                break;
            case LoginSyncSkipReason.ConnectionDiffers:
                _logger?.LogWarning(
                    "{Slot} for server '{Server}' not applied: the registered server connects differently from its darling.json entry. Update the entry.",
                    slot.Label, skip.Name);
                break;
            default:
                _logger?.LogWarning(
                    "{Slot} for server '{Server}' not applied: the secret is a {Shape}, which the login's connection refuses. Use an env:NAME or file:/path reference.",
                    slot.Label, skip.Name, skip.Detail);
                break;
        }
    }

    private void LogSyncFailure(LoginSlot slot, string? server, Exception ex)
    {
        /* The exception's message is deliberately not logged: a PostgreSQL error can carry a row's values (a constraint's DETAIL
           line), and the row holds a secret reference. The type and the SQLSTATE say what happened without repeating any of it. */
        var sqlState = (ex as PostgresException ?? ex.InnerException as PostgresException)?.SqlState ?? "none";
        if (server is null)
        {
            _logger?.LogWarning(
                "Could not sync the {Slot} from darling.json to the registry; the registry keeps what it has (error: {ErrorType}, SQLSTATE {SqlState}).",
                slot.Label.ToLowerInvariant() + "s", ex.GetType().Name, sqlState);
        }
        else
        {
            _logger?.LogWarning(
                "Could not sync the {Slot} for server '{Server}' from darling.json to the registry; the registry keeps what it has and the other servers go on (error: {ErrorType}, SQLSTATE {SqlState}).",
                slot.Label.ToLowerInvariant(), server, ex.GetType().Name, sqlState);
        }
    }

    /// <summary>The pure half of <see cref="SyncRemediationLoginsAsync"/> (see <see cref="PlanLoginSync"/> for the rules).</summary>
    internal static LoginSyncPlan PlanRemediationSync(IEnumerable<MonitoredServer>? fileServers, IReadOnlyList<StoredLoginRow> stored) =>
        PlanLoginSync(fileServers, stored, RemediationSlot);

    /// <summary>The pure half of <see cref="SyncHypotheticalIndexLoginsAsync"/>: the same pairing and checks, with the index-test slot's accepted shapes.</summary>
    internal static LoginSyncPlan PlanHypotheticalIndexSync(IEnumerable<MonitoredServer>? fileServers, IReadOnlyList<StoredLoginRow> stored) =>
        PlanLoginSync(fileServers, stored, HypotheticalIndexSlot);

    /// <summary>
    /// Pairs file entries with registered servers one to one, then lists the entries whose login the registry should take. Pairing never
    /// guesses: an entry takes the row with its server id; only an entry with no such row looks at the name, and only among rows that
    /// no entry claimed by id. A row claimed by two entries, or a name that matches more than one row, pairs nobody. A paired entry
    /// is written only if it names both keys, the row names the same connection (<see cref="ServerConnectionIdentity.Differ"/>, the rule
    /// <see cref="BackfillSecretFromFile"/> and <see cref="MarkSlotsTheFileDeclares"/> apply) and its secret is a shape the slot's
    /// connection code accepts. An entry with neither key, or a pair that already holds the file's login, is not listed.
    /// </summary>
    private static LoginSyncPlan PlanLoginSync(IEnumerable<MonitoredServer>? fileServers, IReadOnlyList<StoredLoginRow> stored, LoginSlot slot)
    {
        var changes = new List<RemediationSyncChange>();
        var skips = new List<LoginSyncSkip>();
        var file = (fileServers ?? Enumerable.Empty<MonitoredServer>()).Where(s => s is not null).ToList();
        var pairs = PairEntries(file, stored);

        for (var i = 0; i < file.Count; i++)
        {
            var entry = file[i];
            var user = string.IsNullOrWhiteSpace(slot.FileUser(entry)) ? null : slot.FileUser(entry);
            var secret = string.IsNullOrWhiteSpace(slot.FileSecret(entry)) ? null : slot.FileSecret(entry);
            if (user is null && secret is null)
            {
                continue;
            }

            if (user is null || secret is null)
            {
                skips.Add(new LoginSyncSkip(entry.DisplayName, LoginSyncSkipReason.HalfLogin, ""));
                continue;
            }

            var (row, ambiguous) = pairs[i];
            if (ambiguous)
            {
                skips.Add(new LoginSyncSkip(entry.DisplayName, LoginSyncSkipReason.AmbiguousPairing, ""));
                continue;
            }

            if (row is null)
            {
                continue;
            }

            if (ServerConnectionIdentity.Differ(ConnectionIdentityOf(entry), row.Identity))
            {
                skips.Add(new LoginSyncSkip(entry.DisplayName, LoginSyncSkipReason.ConnectionDiffers, ""));
                continue;
            }

            if (!slot.AcceptsSecret(secret))
            {
                skips.Add(new LoginSyncSkip(entry.DisplayName, LoginSyncSkipReason.SecretShapeRefused, DarlingSecrets.RemediationSlotShape(secret)));
                continue;
            }

            var heldUser = string.IsNullOrWhiteSpace(row.Username) ? null : row.Username;
            var heldSecret = string.IsNullOrWhiteSpace(row.Secret) ? null : row.Secret;
            if (string.Equals(user, heldUser, StringComparison.Ordinal) && string.Equals(secret, heldSecret, StringComparison.Ordinal))
            {
                continue;
            }

            var action = heldUser is null && heldSecret is null ? "set" : "changed";
            changes.Add(new RemediationSyncChange(row.Id, row.Name ?? string.Empty, user, secret, action, row.ModifiedAt, row.Identity));
        }

        return new LoginSyncPlan(changes, skips);
    }

    /// <summary>One entry per file entry, in order: the row it pairs with (id first, then name among rows no entry claimed by id), or whether it is ambiguous.</summary>
    private static (StoredLoginRow? Row, bool Ambiguous)[] PairEntries(List<MonitoredServer> file, IReadOnlyList<StoredLoginRow> stored)
    {
        var rows = new StoredLoginRow?[file.Count];
        var ambiguous = new bool[file.Count];
        var byId = new bool[file.Count];
        var claimedById = new HashSet<int>();

        for (var i = 0; i < file.Count; i++)
        {
            var candidates = stored.Where(s => s.Id == file[i].ServerId).ToList();
            if (candidates.Count == 1)
            {
                rows[i] = candidates[0];
                byId[i] = true;
                claimedById.Add(candidates[0].Id);
            }
            else if (candidates.Count > 1)
            {
                ambiguous[i] = true;
                byId[i] = true;
            }
        }

        for (var i = 0; i < file.Count; i++)
        {
            var name = file[i].DisplayName;
            if (byId[i] || string.IsNullOrWhiteSpace(name))
            {
                continue;
            }

            var candidates = stored.Where(s => !claimedById.Contains(s.Id) && string.Equals(s.Name, name, StringComparison.OrdinalIgnoreCase)).ToList();
            if (candidates.Count == 1)
            {
                rows[i] = candidates[0];
            }
            else if (candidates.Count > 1)
            {
                ambiguous[i] = true;
            }
        }

        /* A row two entries claim (the same id twice in the file, or two entries with one name) is nobody's. */
        foreach (var claimants in Enumerable.Range(0, file.Count).Where(i => rows[i] is not null).GroupBy(i => rows[i]!.Id).Where(g => g.Count() > 1).ToList())
        {
            foreach (var i in claimants)
            {
                rows[i] = null;
                ambiguous[i] = true;
            }
        }

        return Enumerable.Range(0, file.Count).Select(i => (rows[i], ambiguous[i])).ToArray();
    }

    /// <summary>
    /// #2254 + #2552: the once-per-start report on where darling.json and the registry disagree. Two causes,
    /// reported separately because they have two different remedies.
    ///
    /// <para><b>Cause A — a server the store has never had (#2254).</b> The seed runs only while
    /// <c>config_monitored_servers</c> is empty, so a server added to the file after the first successful
    /// start is a permanent no-op. What made that expensive in the field is that <c>--test-connection</c>
    /// reads the FILE and validated the new server as PASS, so the operator had two outputs that were each
    /// correct about different things and no way to see the disagreement: config edit, service restart,
    /// support round trip.</para>
    ///
    /// <para><b>Cause B — a server the store HAS, whose settings the file disagrees with (#2552).</b> Cause
    /// A's warning made this one WORSE rather than better: it teaches the operator "adding a server to the
    /// file does not register it", and the natural inference from that is that the file still drives the
    /// servers the store already knows about. It does not — for a REGISTERED server every per-server setting
    /// in darling.json is dead text. The field report was a PostgreSQL target refusing a self-signed
    /// certificate: the operator applied the documented fix (<c>"trustServerCertificate": true</c>),
    /// restarted, and got a BYTE-IDENTICAL error, because the store's row still said false and nothing
    /// anywhere compared the two. That is the worst loop to leave open — a connection failure is exactly the
    /// class of problem an operator fixes by editing config and restarting, and this was the one class of
    /// edit that produced an unchanged error with no explanation.</para>
    ///
    /// <para>Cause B does NOT make the file authoritative and changes none of the ordering: the store still
    /// wins, deliberately (#2254). The defect is that the disagreement was INVISIBLE.</para>
    ///
    /// <para>Both causes are matched on <b>server_id OR name</b> (#2158). It used to be id alone, on the
    /// grounds that the id is what the collectors key on — correct while every row's id equalled the hash of
    /// its own address, and wrong the moment an edit began PRESERVING a row's identity so a re-addressed
    /// server keeps its history. After such an edit the file's derived id matches nothing, and an id-only
    /// comparison would report a server that IS monitored as absent, then advise re-adding it — wrong advice,
    /// on every start, about the one server the operator had just fixed. The name arm covers that; a genuinely
    /// removed server is gone from the store under both keys, so the Viewer-Remove case still reports exactly
    /// as before.</para>
    /// </summary>
    private async Task WarnAboutFileVersusStoreAsync(
        NpgsqlConnection connection, DarlingConfig config, CancellationToken ct)
    {
        var storeServers = await ReadRegisteredServersForComparisonAsync(connection, ct);

        /* Cause A asks "is this file entry REGISTERED at all", which a control-plane pause does not change —
           so these sets are built from every row, disabled included. Filtering them would report a paused
           server as never-monitored and advise re-adding it, which is the #2158 failure this method was
           already fixed once to avoid. The enabled/disabled split belongs to the DRIFT pass, which asks a
           different question; see WarnAboutSettingDrift. */
        var storeIds = new HashSet<int>();
        var storeNames = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var stored in storeServers)
        {
            storeIds.Add(stored.Config.ServerId);
            if (!string.IsNullOrEmpty(stored.Config.Name))
            {
                storeNames.Add(stored.Config.Name);
            }
        }

        var fileOnly = ServersOnlyInFile(config.Servers, storeIds, storeNames);
        if (fileOnly.Count > 0)
        {
            await WarnAboutFileOnlyServersAsync(connection, fileOnly, ct);
        }

        /* Runs unconditionally rather than behind the file-only early return that used to end this method:
           the #2552 case is precisely the one where fileOnly is EMPTY — every server in the file is already
           registered — so returning there is what made a registered server's settings drift silent. */
        WarnAboutSettingDrift(config.Servers, storeServers);
    }

    /// <summary>
    /// Cause A's two log lines (#2252 / #2258), split out from the caller so the drift pass is not gated on
    /// there being anything to say here.
    /// </summary>
    private async Task WarnAboutFileOnlyServersAsync(
        NpgsqlConnection connection, IReadOnlyList<string> fileOnly, CancellationToken ct)
    {
        /* #2258: the OBSERVED registry is the tombstone, and it already exists. collect.servers gets a row
           upserted on every successful connect, and the Viewer's Remove deletes only from
           config_monitored_servers (the DESIRED config) — so a row surviving there means "this server really
           was monitored once", which is exactly the fact that separates the two causes. Nothing purges it
           either: it is a registry, not a time series, so retention leaves it alone. */
        var everMonitored = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        using (var observed = new NpgsqlCommand("SELECT display_name, server_name FROM collect.servers", connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds })
        await using (var reader = await observed.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                if (!reader.IsDBNull(0))
                {
                    everMonitored.Add(reader.GetString(0));
                }

                if (!reader.IsDBNull(1))
                {
                    everMonitored.Add(reader.GetString(1));
                }
            }
        }

        var (neverRegistered, deliberatelyRemoved) = SplitByEverMonitored(fileOnly, everMonitored);

        /* Cause 1 — in the file, never monitored. This is the field report (#2252): the operator edited the
           file expecting it to be picked up, and it silently was not. A WARNING, because it is the case where
           something the operator wants is not happening and only they can fix it. */
        if (neverRegistered.Count > 0)
        {
            _logger?.LogWarning(
                "darling.json lists {Count} server(s) that are NOT monitored and never have been: {Servers}. "
                + "The store is authoritative after the first seed, so adding a server to the file does not "
                + "register it and a restart cannot change that — add them with the Viewer's Add Server dialog "
                + "or the MCP add_servers tool. Note --test-connection reads darling.json, so it will keep "
                + "reporting them as PASS while they collect nothing.",
                neverRegistered.Count,
                string.Join(", ", neverRegistered.Select(ServerFieldText.Escape)));
        }

        /* Cause 2 — monitored once, then removed, and the file was left alone. A CORRECT state, so this is
           Information and says so plainly rather than advising anything. It is not silent because the file
           still names them and --test-connection will still call them PASS, which is worth one line at
           startup; but it no longer tells the operator to re-add a server they deliberately dropped. */
        if (deliberatelyRemoved.Count > 0)
        {
            _logger?.LogInformation(
                "darling.json still lists {Count} server(s) that were monitored and have since been removed: "
                + "{Servers}. That is expected — the Viewer's Remove deletes the registration and never edits "
                + "the file. Delete them from darling.json to silence this line; their collected history is "
                + "kept either way.",
                deliberatelyRemoved.Count,
                string.Join(", ", deliberatelyRemoved.Select(ServerFieldText.Escape)));
        }
    }

    /// <summary>
    /// Cause B's line (#2552): names every registered server whose darling.json entry disagrees with its
    /// registry row, and every field it disagrees about, with both values.
    ///
    /// <para>The remedy names the Viewer and explicitly rules OUT <c>add_servers</c>. That tool cannot do
    /// this: it partitions an already-monitored server out as <c>status:"duplicate"</c> before it validates
    /// anything, so pointing an operator at it for a REGISTERED server would send them somewhere that
    /// silently does nothing — the exact failure this warning exists to end. The Viewer's own duplicate
    /// message ("Edit it from Manage Servers instead") already says where the edit lives.</para>
    ///
    /// <para>The <c>--test-connection</c> caveat is appended only when a CONNECTION-relevant field drifted.
    /// The verb probes the file's connection settings, so it can report PASS for a connection the service
    /// will never make — but it does not exercise the display name, the excluded-database list, the cost
    /// figure or the delivery override, and a warning must not claim more than it can support.</para>
    ///
    /// <para><b>A DISABLED server gets its own line, at Information</b> — the same two-line shape cause A
    /// already uses for "never monitored" (a warning) versus "deliberately removed" (information). Raised in
    /// review on #2556, and the reviewer's first suggestion — filter the read to <c>is_enabled = TRUE</c> —
    /// is the one option that must not be taken: that read also feeds cause A, which asks whether a file entry
    /// is REGISTERED, and a paused server is. Filtering there would report it as never-monitored and advise
    /// re-adding it. Suppressing it from the drift pass only was the other candidate and is rejected too, more
    /// narrowly: #2552 is a defect about SILENCE being expensive, so answering it by adding a new silence is
    /// the wrong direction, and the drift is exactly what the operator will walk back into when they
    /// re-enable. What was genuinely wrong is the CLAIM — "the registry is what the service uses" is not true
    /// of a server nothing is connecting to — so the disabled line drops it, drops the remedy, and drops the
    /// <c>--test-connection</c> caveat, saying only what is true of a paused server.</para>
    /// </summary>
    private void WarnAboutSettingDrift(
        IReadOnlyList<MonitoredServer>? fileServers, IReadOnlyList<RegisteredServer> storeServers)
    {
        var drifted = DescribeSettingDrift(fileServers, storeServers);
        if (drifted.Count == 0)
        {
            return;
        }

        var live = drifted.Where(d => d.IsEnabled).ToList();
        var paused = drifted.Where(d => !d.IsEnabled).ToList();

        /* #9693: one line per server, each with the --edit-server command that applies the file's values, so a host with no
           Viewer, web dashboard or MCP still has a way to make the registry agree. */
        foreach (var line in BuildSettingDriftWarnings(live, MaxDriftedServersLogged, OperatorVerbForm.PasteableEntryPointHere(), configPath: ConfigPathInUse()))
        {
            _logger?.LogWarning("{DriftLine}", line);
        }

        if (paused.Count > 0)
        {
            _logger?.LogInformation(
                "darling.json also disagrees with the registry about {Count} server(s) that are registered but "
                + "DISABLED: {Details}. Nothing is connecting to them, so neither value is in force today — but "
                + "the registry's is the one that would take effect if they were re-enabled from the Viewer, not "
                + "the file's.",
                paused.Count,
                FormatSettingDrift(paused, MaxDriftedServersLogged));
        }
    }

    /// <summary>
    /// The start-up warnings for enabled servers whose darling.json entry disagrees with the registry (#2552, #9693): one line
    /// per server, naming every field that differs with both values and the <c>--edit-server</c> command that applies the
    /// file's values. A field the verb does not set is named with where it is changed instead. At most
    /// <paramref name="maxServers"/> servers get a line of their own, and one more line names the rest. No password is in a
    /// line: the comparison never reads one, so a field list cannot carry it. Every value is in double quotes with the
    /// characters that do not print escaped (<see cref="DriftValue"/>), so a name or host cannot start a second log line, reorder
    /// how the line displays or add words that read as the line's own.
    /// The command runs as printed in the shell the line names: bash everywhere but Windows, PowerShell (Windows PowerShell 5.1
    /// and PowerShell 7) when <paramref name="windows"/> is true, where <paramref name="entryPoint"/> is the call operator and
    /// the full path of the service executable (<see cref="OperatorVerbForm.PasteableEntryPoint"/>). Every word is quoted for
    /// that shell and a backslash is never escaped. The server is named by its name or as <c>id:&lt;server id&gt;</c>
    /// (<see cref="ServerWord"/>). A server with a value
    /// <see cref="CommandWord"/> does not print gets no command, and so does every server when <paramref name="entryPoint"/> is
    /// null: the line says to run <c>--edit-server</c> by hand. The command ends with <c>--config</c> and
    /// <paramref name="configPath"/>, the configuration file the service is using, as one more quoted word, so the paste edits
    /// through that file wherever it is. A path <see cref="CommandWord"/> does not print leaves the server without a command.
    /// The command is the end of the line, so copying from its first
    /// word to the end of the line copies the command and nothing else. Pure, so a test reads the lines.
    /// </summary>
    internal static IReadOnlyList<string> BuildSettingDriftWarnings(
        IReadOnlyList<ServerSettingDrift> live, int maxServers, string? entryPoint, bool? windows = null, string? configPath = null)
    {
        var lines = new List<string>();
        if (live is null || live.Count == 0)
        {
            return lines;
        }

        var powershell = windows ?? OperatingSystem.IsWindows();
        var shown = maxServers > 0 && live.Count > maxServers ? maxServers : live.Count;
        foreach (var server in live.Take(shown))
        {
            var fields = string.Join(", ", server.Fields.Select(f => $"{f.Field} (file={DriftFieldValue(f.FileValue)}, store={DriftFieldValue(f.StoreValue)})"));
            var other = server.Fields.Where(f => !DarlingCliCommands.IsEditServerSettable(f.Field)).Select(f => f.Field).ToList();
            var args = EditServerArgsFor(server);
            /* args is the name, then "--set" and a field=value pair for each field: the flag is printed as it is, the rest is quoted. */
            var words = args.Select((a, i) => i > 0 && i % 2 == 1 ? a : CommandWord(a, powershell)).ToList();
            if (words.Count > 0)
            {
                words[0] = ServerWord(server, powershell);
            }

            /* The command names the configuration the service is using, so a paste on a host whose configuration is not at the
               default path edits through that one. The path is one more quoted word, and a path the quoter does not print
               leaves the server without a command. */
            var configWord = configPath is null ? null : CommandWord(configPath, powershell);
            var configPrintable = configPath is null || configWord is not null;
            /* A Windows folder that cannot be printed leaves only the executable's name, which PowerShell runs from the current
               folder only as .\name, so the sentence says where to run it. */
            var byHandFromFolder = powershell && entryPoint is null;
            var remedy = "";
            if (args.Count > 0 && entryPoint is not null && !words.Contains(null) && configPrintable)
            {
                remedy = $" To apply the file's values, {(powershell ? "in PowerShell, run" : "run")}: {entryPoint} --edit-server {string.Join(" ", words)}"
                    + (configWord is null ? "" : " --config " + configWord);
            }
            else if (args.Count > 0)
            {
                remedy = " No command is printed for this server because "
                    + (words.Contains(null) ? "a value holds characters"
                        : entryPoint is null ? "the folder the service is installed in holds characters"
                        : "the path of the service's configuration file holds characters")
                    + $" that cannot be pasted safely. Run --edit-server by hand{(powershell ? " in PowerShell" : "")}{(byHandFromFolder ? ", from the folder the service is installed in" : "")}:"
                    + $" {entryPoint ?? OperatorVerbForm.ByHandEntryPoint(powershell)} --edit-server <server name>"
                    + $" followed by --set <field>=<value> for {string.Join(", ", server.Fields.Where(f => DarlingCliCommands.IsEditServerSettable(f.Field)).Select(f => f.Field))}"
                    + (configPath is null ? "." : $", then --config and the path of the configuration file the service is using ({DriftValue(configPath)}).");
            }

            var otherNote = other.Count == 0
                ? ""
                : (other.Contains("engine", StringComparer.Ordinal)
                    ? " The engine of a registered server cannot be changed: remove the server and add it again."
                    : "")
                  + (other.Any(f => f != "engine")
                    ? $" --edit-server does not set {string.Join(", ", other.Where(f => f != "engine"))}: change that in the Viewer's Manage Servers window, on the web dashboard's Admin page or over MCP."
                    : "");
            var connectionCaveat = server.Fields.Any(f => f.AffectsConnection)
                ? " Note --test-connection reads darling.json, so it probes the FILE's settings and can report PASS for a connection the service will never make."
                : "";
            lines.Add(
                $"darling.json disagrees with the registry about monitored server {DriftValue(server.Server)}, and the registry is what the service uses: {fields}. "
                + "The store is authoritative after the first seed, so editing a registered server's settings in the file changes nothing and a restart cannot change that."
                + otherNote + connectionCaveat + DescribePasswordNotUsed([server], 1) + remedy);
        }

        if (shown < live.Count)
        {
            lines.Add(
                $"darling.json also disagrees with the registry about {live.Count - shown} more monitored server(s): "
                + string.Join(", ", live.Skip(shown).Select(d => DriftValue(d.Server)))
                + ". Fix the ones listed above and restart to see these, or compare them in the Viewer's Manage Servers window or on the web dashboard's Admin page.");
        }

        return lines;
    }

    /// <summary>The full path of the configuration file this service is using (<c>DARLING_CONFIG</c>, else the file beside the
    /// service), for the printed <c>--edit-server</c> command (#9693). Null when the path cannot be made absolute, and the command
    /// then names no configuration.</summary>
    internal static string? ConfigPathInUse(Func<string, string?>? environment = null)
    {
        try
        {
            return System.IO.Path.GetFullPath(DarlingConfig.ResolveConfigPath(null, environment ?? Environment.GetEnvironmentVariable));
        }
        catch (Exception ex) when (ex is ArgumentException or NotSupportedException or System.IO.PathTooLongException or System.Security.SecurityException)
        {
            return null;
        }
    }

    /// <summary>The word that names <paramref name="server"/> in the printed command (#9693): its name, when that name answers
    /// for this server and no other under the rule the verb resolves a name by and the shell's quoting can carry it, else
    /// <c>id:&lt;server id&gt;</c>, which names exactly one server and is one plain word in every shell. A name several servers
    /// answer to would be refused by the verb, a name that starts with <c>--</c> is read by the verb as an option
    /// (<see cref="DarlingCliCommands.ReadsAsAnOption"/>), and a name with a double quote cannot be handed to an executable by
    /// Windows PowerShell 5.1, so the paste names the server by its id in all three cases. Null when neither can be printed.</summary>
    internal static string? ServerWord(ServerSettingDrift server, bool powershell)
    {
        var byName = server.NamePicksOne && !DarlingCliCommands.ReadsAsAnOption(server.Server) ? CommandWord(server.Server, powershell) : null;
        return byName
            ?? (server.ServerId is { } id
                ? CommandWord(Mcp.DarlingMcpServerAdminTools.ServerIdNamePrefix + id.ToString(CultureInfo.InvariantCulture), powershell)
                : null);
    }

    /// <summary>The arguments after <c>--edit-server</c> that apply a drifted server's darling.json values (#9693): the registered name,
    /// then one <c>--set</c> per field the verb sets. Empty when it sets none of the fields that differ.</summary>
    internal static IReadOnlyList<string> EditServerArgsFor(ServerSettingDrift server)
    {
        var args = new List<string>();
        foreach (var field in server.Fields.Where(f => DarlingCliCommands.IsEditServerSettable(f.Field)))
        {
            args.Add("--set");
            args.Add(field.Field + "=" + (field.FileValue == NoneText ? "" : field.FileValue));
        }

        if (args.Count > 0)
        {
            args.Insert(0, server.Server);
        }

        return args;
    }

    /// <summary>
    /// A value as it appears in a log line or in a line the <c>--edit-server</c> verb prints (#9693): every character that does not
    /// print is written as <c>\uXXXX</c>, so a value a person can set (a server name, a host, a login) never ends a line and
    /// starts a forged one, and never reorders how the line displays. Those are the control characters (below U+0020, DEL and
    /// U+0080 to U+009F), U+2028 and U+2029, the format characters (a right-to-left override, an isolate, a zero-width space),
    /// private-use and unassigned code points, a lone surrogate and U+FFFD. A character outside the first plane is written as its
    /// two code units.
    /// </summary>
    internal static string DriftText(string? value)
    {
        if (string.IsNullOrEmpty(value))
        {
            return value ?? "";
        }

        var builder = new StringBuilder(value.Length);
        for (var i = 0; i < value.Length; i++)
        {
            var units = UnitsAt(value, i, out var escaped);
            for (var u = i; u < i + units; u++)
            {
                if (escaped)
                {
                    builder.Append("\\u").Append(((int)value[u]).ToString("X4", CultureInfo.InvariantCulture));
                }
                else
                {
                    builder.Append(value[u]);
                }
            }

            i += units - 1;
        }

        return builder.ToString();
    }

    /// <summary>A value between double quotes in a line a person reads: <see cref="DriftText"/>, with a double quote in the value
    /// written as <c>\u0022</c>, so the value ends at the closing quote and nothing in it reads as the line's own words (#9693).
    /// A backslash is written as it is and never doubled: a named instance (<c>SQL01\INST</c>) and a Windows path are read off
    /// this line and typed into a command, and neither PowerShell nor cmd.exe takes a backslash as an escape, so a doubled one
    /// would name another server. The cost is that a value holding the six characters of an escape as text prints like the
    /// character the escape stands for. These quotes are for reading. A word of a printed command is quoted for its shell by
    /// <see cref="CommandWord"/>.</summary>
    internal static string DriftValue(string? value) =>
        "\"" + DriftText(value).Replace("\"", "\\u0022", StringComparison.Ordinal) + "\"";

    /// <summary>One side of a drifted field: <see cref="DriftValue"/>, or the bare <c>(none)</c> for a value that is not set, so
    /// a value that is set is always the one in quotes.</summary>
    private static string DriftFieldValue(string value) => value == NoneText ? NoneText : DriftValue(value);

    /// <summary>How many code units the character at <paramref name="index"/> takes (two for a surrogate pair) and whether
    /// <see cref="DriftText"/> escapes it.</summary>
    private static int UnitsAt(string value, int index, out bool escaped)
    {
        var c = value[index];
        if (char.IsHighSurrogate(c) && index + 1 < value.Length && char.IsLowSurrogate(value[index + 1]))
        {
            escaped = IsLogControl(char.GetUnicodeCategory(value, index));
            return 2;
        }

        escaped = char.IsSurrogate(c) || IsLogControl(c);
        return 1;
    }

    private static bool IsLogControl(UnicodeCategory category) =>
        category is UnicodeCategory.Control or UnicodeCategory.LineSeparator or UnicodeCategory.ParagraphSeparator
            or UnicodeCategory.Format or UnicodeCategory.PrivateUse or UnicodeCategory.OtherNotAssigned or UnicodeCategory.Surrogate;

    /// <summary>True for a single code unit <see cref="DriftText"/> escapes. Half of a surrogate pair is not one: the pair is
    /// judged together.</summary>
    internal static bool IsLogControl(char c) => !char.IsSurrogate(c) && (c == '\uFFFD' || IsLogControl(char.GetUnicodeCategory(c)));

    /// <summary>True when <paramref name="value"/> holds a character <see cref="DriftText"/> escapes.</summary>
    internal static bool HasControlCharacter(string? value)
    {
        for (var i = 0; value is not null && i < value.Length; i++)
        {
            i += UnitsAt(value, i, out var escaped) - 1;
            if (escaped)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>One word of the printed <c>--edit-server</c> command, or null when it cannot be printed safely:
    /// <see cref="OperatorVerbForm.ShellWord"/>, the quoter the entry point is printed with too.</summary>
    internal static string? CommandWord(string text, bool powershell) => OperatorVerbForm.ShellWord(text, powershell);

    /// <summary>
    /// The clause for the drift warning about a password: a server whose darling.json entry carries a password or a
    /// reference gets the file's password only while the entry and the registry row agree on every connection setting
    /// (<see cref="BackfillSecretFromFile"/>), so for a drifted connection setting the file's password is not used until
    /// the two agree. Empty when no such server is listed. Pure, so the text is pinned by a test.
    /// </summary>
    internal static string DescribePasswordNotUsed(IReadOnlyList<ServerSettingDrift> drifted, int maxServers)
    {
        var names = drifted
            .Where(d => d.FileEntryCarriesPassword && d.Fields.Any(f => f.AffectsConnection))
            .Select(d => d.Server)
            .ToList();
        if (names.Count == 0)
        {
            return "";
        }

        var shown = maxServers > 0 && names.Count > maxServers ? maxServers : names.Count;
        var listed = string.Join(", ", names.Take(shown).Select(DriftValue)) + (shown < names.Count ? $" and {names.Count - shown} more" : "");
        return $" For a drifted connection setting on an entry that carries a password or a reference ({listed}), "
            + "its password from darling.json is not used until the two agree.";
    }

    /// <summary>
    /// How many drifted servers the log line NAMES. The count in the message is always the true total — this
    /// is a display budget, like the alert renderer's incident cap, and nothing derives state from the
    /// truncated list. A whole-fleet drift (a regenerated darling.json against a 42-server registry) is the
    /// realistic way this line becomes unreadable, and an unreadable warning is a silent one.
    /// </summary>
    private const int MaxDriftedServersLogged = 10;

    /// <summary>
    /// The registry rows as <see cref="MonitoredServer"/>s, for both halves of the report above.
    ///
    /// <para><b><c>encrypted_password</c> is not in the SELECT list, and that is the credential guarantee.</b>
    /// #2552 requires that no credential is ever compared or printed, and the way to guarantee that is
    /// structural rather than editorial: the blob is never read, so there is nothing in memory for a later
    /// edit to this file to leak into a log line. It must not be compared even if it were read — a file entry
    /// legitimately carries a <c>file:</c>/<c>env:</c> reference (<see cref="DarlingSecretSource"/>) or a dev
    /// plaintext password while the store row carries a DPAPI blob, and <see cref="BuildServerFromRow"/>
    /// backfills exactly that pairing at read time. That is the SUPPORTED shape, so comparing them would
    /// report a working configuration as drift on every start.</para>
    ///
    /// <para><c>capture_plans</c> is left unread for the opposite reason: it has no per-server darling.json
    /// counterpart to disagree with (<c>capturePlans</c> is a top-level service setting and the seed writes
    /// the per-server column NULL), so there is nothing to compare. <c>is_enabled</c> is read but never
    /// COMPARED — it has no file counterpart either; it decides which of the two drift lines a server belongs
    /// on. Every row is returned, enabled or not, because cause A's question is about registration.</para>
    /// </summary>
    private static async Task<IReadOnlyList<RegisteredServer>> ReadRegisteredServersForComparisonAsync(
        NpgsqlConnection connection, CancellationToken ct)
    {
        var servers = new List<RegisteredServer>();
        using var command = new NpgsqlCommand(@"
SELECT server_id, name, host, database, auth, username, encrypt_mode, trust_server_certificate,
       read_only_intent, multi_subnet_failover, excluded_databases, monthly_cost_usd,
       alert_delivery_mode_override, engine, port, is_enabled, aws_role_arn, query_store_replica, xe_session_databases, azure_resource_id
FROM config_monitored_servers", connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            servers.Add(new RegisteredServer(
                new MonitoredServer
                {
                    /* The row's own primary key, so ServerId resolves to it rather than re-deriving the hash —
                       the same reason BuildServerFromRow reads it (#2218). */
                    StoredServerId = reader.GetInt32(0),
                    Name = reader.IsDBNull(1) ? "" : reader.GetString(1),
                    Host = reader.IsDBNull(2) ? "" : reader.GetString(2),
                    Database = reader.IsDBNull(3) ? null : reader.GetString(3),
                    Auth = reader.IsDBNull(4) ? "integrated" : reader.GetString(4),
                    Username = reader.IsDBNull(5) ? null : reader.GetString(5),
                    EncryptMode = reader.IsDBNull(6) ? "Mandatory" : reader.GetString(6),
                    TrustServerCertificate = !reader.IsDBNull(7) && reader.GetBoolean(7),
                    ReadOnlyIntent = !reader.IsDBNull(8) && reader.GetBoolean(8),
                    MultiSubnetFailover = !reader.IsDBNull(9) && reader.GetBoolean(9),
                    ExcludedDatabases = ReadTextArray(reader, 10),
                    MonthlyCostUsd = reader.IsDBNull(11) ? 0m : reader.GetDecimal(11),
                    AlertDeliveryModeOverride = ParseDeliveryOverride(reader.IsDBNull(12) ? null : reader.GetString(12)),
                    Engine = reader.IsDBNull(13) ? "sqlserver" : reader.GetString(13),
                    Port = reader.IsDBNull(14) ? 0 : reader.GetInt32(14),
                    /* #5452: the role is compared; the external ID beside it is not read at all (a stored secret). */
                    AwsRoleArn = reader.IsDBNull(16) ? null : reader.GetString(16),
                    /* V213 (#6254): compared, because it decides where Query Store is read and which saved password opens. */
                    QueryStoreReplica = reader.IsDBNull(17) ? null : reader.GetString(17),
                    /* V247 (#7639): compared, so a darling.json list that differs from the store's is reported. */
                    XeSessionDatabases = ReadTextArray(reader, 18),
                    /* V390 (#12299): compared, so a darling.json id that differs from the store's is reported. */
                    AzureResourceId = reader.IsDBNull(19) ? null : reader.GetString(19),
                },
                /* NOT NULL DEFAULT TRUE in the table, so the guard is for a store mid-migration; an unknown
                   enablement reads as ENABLED, which is the direction that keeps the drift visible. */
                IsEnabled: reader.IsDBNull(15) || reader.GetBoolean(15)));
        }

        return servers;
    }

    /// <summary>
    /// Splits the file-only servers into "never monitored" and "monitored once, since removed" (#2258), using the
    /// observed registry as the evidence.
    ///
    /// <para><b>Why this needs no tombstone table.</b> #2258 proposed one — a <c>config_removed_servers</c> table
    /// or an <c>is_removed</c> flag, plus a rung. But the fact it wanted is already recorded:
    /// <c>collect.servers</c> holds a row per server the service has successfully connected to, the Viewer's
    /// Remove deletes only from <c>config_monitored_servers</c>, and nothing purges the observed registry. So
    /// "was this ever really monitored" is answerable today, for free, without a schema change and without a
    /// second piece of state that could disagree with the first.</para>
    ///
    /// <para>An <c>is_removed</c> flag was the option worth rejecting explicitly: <c>is_enabled = FALSE</c>
    /// already means "registered but paused", so a second flag on the same row makes
    /// <c>(is_enabled, is_removed)</c> a four-state space where two combinations are meaningless, and every
    /// existing reader of that table would have to learn the new flag or silently start including removed
    /// servers. That is the same seam failure that #2280 had to fix in the dedupe gate — a widened concept that
    /// old call sites never learned about.</para>
    ///
    /// <para><b>The limits, stated because they bound what the log may claim.</b> A server registered but never
    /// successfully connected to has no observed row, so it reports as never-monitored — which is the right
    /// answer to the operator's actual question ("is this being monitored?"), even though it is the wrong answer
    /// to "was it ever registered?". And a store rebuilt from scratch has no observed rows at all, so everything
    /// reads as never-monitored until it connects once; that degrades to a warning rather than to silence, which
    /// is the safe direction for a fresh store where the file genuinely is the intent.</para>
    ///
    /// <para>Matched on either name for the reason <see cref="ServersOnlyInFile"/> gives: the observed registry
    /// carries both the storage name and the display name, and identity drift predating #2158 means the id is
    /// the less reliable key of the three. A miss here warns rather than going quiet, so the failure direction
    /// is the harmless one.</para>
    /// </summary>
    internal static (IReadOnlyList<string> NeverRegistered, IReadOnlyList<string> DeliberatelyRemoved)
        SplitByEverMonitored(IEnumerable<string> fileOnlyNames, ISet<string> everMonitoredNames)
    {
        var never = new List<string>();
        var removed = new List<string>();

        foreach (var name in fileOnlyNames ?? Enumerable.Empty<string>())
        {
            if (everMonitoredNames is not null && everMonitoredNames.Contains(name))
            {
                removed.Add(name);
            }
            else
            {
                never.Add(name);
            }
        }

        return (never, removed);
    }

    /// <summary>
    /// One field on which a darling.json entry and its registry row disagree, ALREADY NORMALIZED — the two
    /// values carried here are the ones that were compared, so the log line can never print a pair that
    /// differs only in a way the service does not act on.
    /// <para><paramref name="AffectsConnection"/> marks the fields the connection string is built from, which
    /// is what gates the <c>--test-connection</c> caveat on the warning.</para>
    /// </summary>
    internal readonly record struct SettingDrift(
        string Field, string FileValue, string StoreValue, bool AffectsConnection);

    /// <summary>
    /// One <c>config_monitored_servers</c> row: its settings, plus whether the control plane has it ENABLED.
    /// Enablement is not a darling.json concept and is never compared — it only decides which of the two
    /// drift lines the server belongs on, because "the registry is what the service uses" is not a true
    /// sentence about a server nothing is connecting to.
    /// </summary>
    internal sealed record RegisteredServer(MonitoredServer Config, bool IsEnabled);

    /// <summary>One registered server and every field its darling.json entry disagrees with (#2552).
    /// <paramref name="FileEntryCarriesPassword"/> is whether the entry holds a password or a reference, which decides
    /// whether the warning says that password is not used while a connection setting differs.
    /// <paramref name="ServerId"/> is the registry row's id, and <paramref name="NamePicksOne"/> is whether
    /// <paramref name="Server"/> answers for that row and no other under the rule <c>--edit-server</c> resolves a name by
    /// (<see cref="Mcp.DarlingMcpServerAdminTools.ResolveForEdit"/>): together they decide whether the printed command names the
    /// server by its name or as <c>id:&lt;server id&gt;</c> (#9693).</summary>
    internal sealed record ServerSettingDrift(
        string Server, bool IsEnabled, IReadOnlyList<SettingDrift> Fields, bool FileEntryCarriesPassword = false,
        int? ServerId = null, bool NamePicksOne = true);

    /// <summary>
    /// Pairs each darling.json entry with its registry row and reports the fields they disagree on (#2552).
    /// Pure, so the whole comparison is testable without a store.
    ///
    /// <para><b>Pairing.</b> Same either-or key as <see cref="ServersOnlyInFile"/>: the stored
    /// <c>server_id</c> first, then the display name case-folded. One rule governs both arms — the match must
    /// be unambiguous in BOTH directions, or the entry is skipped rather than guessed at. Nothing enforces
    /// display-name uniqueness, and two file entries can derive one <c>server_id</c> (identical addresses,
    /// where the seed's <c>ON CONFLICT DO NOTHING</c> left a single row), so a guess would print two entries'
    /// settings as one server's drift and could contradict itself on the same line. That is the same "exactly
    /// one match" discipline <see cref="BuildServerFromRow"/> applies before it copies a bootstrap secret, for
    /// the same reason: a wrong pairing here is worse than no pairing.</para>
    /// </summary>
    internal static IReadOnlyList<ServerSettingDrift> DescribeSettingDrift(
        IEnumerable<MonitoredServer>? fileServers, IReadOnlyList<RegisteredServer>? storeServers)
    {
        var drifted = new List<ServerSettingDrift>();
        if (fileServers is null || storeServers is null || storeServers.Count == 0)
        {
            return drifted;
        }

        var file = fileServers.Where(s => s is not null).ToList();
        var byId = new Dictionary<int, RegisteredServer>();
        foreach (var stored in storeServers)
        {
            /* config_monitored_servers.server_id is the PRIMARY KEY, so a duplicate can only come from a
               reader that produced one; last-wins rather than throwing, since this is a diagnostic. */
            byId[stored.Config.ServerId] = stored;
        }

        /* The registry as --edit-server resolves a name against it: each row's id, storage name and display name. */
        var registered = storeServers
            .Select(s => new PerformanceMonitor.Darling.Storage.RegisteredServer(s.Config.ServerId, s.Config.StorageName, s.Config.DisplayName))
            .ToList();
        var storeNameCounts = CountNames(storeServers.Select(s => s.Config.DisplayName));
        var fileNameCounts = CountNames(file.Select(s => s.DisplayName));
        var fileIdCounts = new Dictionary<int, int>();
        foreach (var entry in file)
        {
            fileIdCounts[entry.ServerId] = fileIdCounts.TryGetValue(entry.ServerId, out var n) ? n + 1 : 1;
        }

        foreach (var entry in file)
        {
            RegisteredServer? match = null;
            if (byId.TryGetValue(entry.ServerId, out var byIdMatch) && fileIdCounts[entry.ServerId] == 1)
            {
                match = byIdMatch;
            }
            else if (Count(storeNameCounts, entry.DisplayName) == 1 && Count(fileNameCounts, entry.DisplayName) == 1)
            {
                match = storeServers.First(s =>
                    string.Equals(s.Config.DisplayName, entry.DisplayName, StringComparison.OrdinalIgnoreCase));
            }

            if (match is null)
            {
                /* Either not registered at all — ServersOnlyInFile reports that, and it is a different
                   remedy — or an ambiguous name, which is deliberately not guessed at. */
                continue;
            }

            var fields = CompareServerSettings(entry, match.Config);
            if (fields.Count > 0)
            {
                var answers = Mcp.DarlingMcpServerAdminTools.ResolveForEdit(registered, match.Config.DisplayName);
                drifted.Add(new ServerSettingDrift(
                    match.Config.DisplayName, match.IsEnabled, fields,
                    !string.IsNullOrWhiteSpace(entry.EncryptedPassword) || !string.IsNullOrWhiteSpace(entry.Password),
                    match.Config.ServerId,
                    answers.MatchedBy == "exact" && answers.Candidates.Count == 1 && answers.Candidates[0].ServerId == match.Config.ServerId));
            }
        }

        return drifted;
    }

    private static Dictionary<string, int> CountNames(IEnumerable<string?> names)
    {
        var counts = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
        foreach (var name in names)
        {
            var key = name ?? "";
            counts[key] = counts.TryGetValue(key, out var n) ? n + 1 : 1;
        }

        return counts;
    }

    private static int Count(Dictionary<string, int> counts, string? name) =>
        counts.TryGetValue(name ?? "", out var n) ? n : 0;

    /// <summary>
    /// Field-by-field, through the SAME folds the connect path and the collectors apply — because a
    /// comparison that does not normalize warns about differences that do not exist, and an operator who is
    /// told twice about a non-difference stops reading the line that matters. Every fold below is a real one
    /// somewhere else in the service, not a convenience:
    ///
    /// <para><b>Every field name below is the darling.json KEY, spelled exactly.</b> The message is about
    /// darling.json, so it names what the operator would edit — and it lets
    /// <c>RegisteredServerSettingDriftTests</c> pin the set by REFLECTION over
    /// <see cref="MonitoredServer"/>'s <c>[JsonPropertyName]</c> properties, with no mapping table in
    /// between. A per-server setting added to the file later is therefore covered here or named by a red
    /// test; it cannot go back to being silently dead text, which is the category #2552 belongs to rather
    /// than the single field that was reported.</para>
    ///
    /// <list type="bullet">
    /// <item><c>name</c> — falls back to the host when blank (<see cref="MonitoredServer.DisplayName"/>),
    /// then compared case-SENSITIVELY: the store's spelling is what the Viewer and every alert render, so a
    /// re-cased name in the file really is a change that is not taking effect.</item>
    /// <item><c>host</c> — trimmed, case-insensitive, matching <c>DarlingWorker.ServerDefinitionEquals</c>.</item>
    /// <item><c>database</c> — blank folds to the engine's implicit default (<c>master</c> for SQL Server,
    /// <c>postgres</c> for PostgreSQL), which is what <see cref="MonitoredServerConnection"/> substitutes. So
    /// a NULL column against an explicit <c>"master"</c> in the file is not drift, and the message prints the
    /// database that is actually connected to. Compared case-SENSITIVELY on PostgreSQL and case-insensitively
    /// on SQL Server, because that is what each engine does with the name: PostgreSQL matches the startup
    /// packet's database against <c>pg_database.datname</c> byte for byte, so <c>ReportingDB</c> and
    /// <c>reportingdb</c> are two databases there and folding them would MISS a real difference — the silent
    /// direction, which is the one #2552 is about. On SQL Server the resolution is collation-dependent and
    /// case-insensitive on every default collation, which is also what <c>ServerDefinitionEquals</c> assumes;
    /// the stated limit is that a case-SENSITIVE server collation would hide a re-cased catalog name
    /// there.</item>
    /// <item><c>auth</c> — trimmed, case-insensitive; config validation already restricts it to
    /// integrated/sql.</item>
    /// <item><c>username</c> — only when the STORE row uses SQL auth, because that is the only case where the
    /// connection string carries one; a stale username beside integrated auth is inert. Case-sensitive, since
    /// a SQL login can be.</item>
    /// <item><c>encryptMode</c> — the connect path's own fail-closed fold (trim, upper, anything unrecognized
    /// becomes Mandatory), so <c>"strict"</c> against <c>"Strict"</c> is not drift and a typo against
    /// <c>Mandatory</c> is not either. THE hazard #2552 named. It has a SECOND, engine-shaped half that the
    /// first cut missed: SQL Server really does have three behaviours (three distinct
    /// <c>SqlConnectionEncryptOption</c> values), but the PostgreSQL builder branches on <c>OPTIONAL</c>
    /// alone — Strict and Mandatory both land on the same <c>SslMode</c> — so on a PostgreSQL target they are
    /// ONE bucket, and reporting them as drift would be reporting a connection difference that does not
    /// exist. The comparison collapses them there; the message still prints what each side actually says, so
    /// the values shown are never invented.</item>
    /// <item><c>engine</c> — folded through <see cref="MonitoredServer.TargetEngine"/>, so <c>"aurora"</c>
    /// against <c>"postgres"</c> is one engine and not a disagreement.</item>
    /// <item><c>port</c> — PostgreSQL only (SQL Server carries its port inside the host as <c>host,1433</c>),
    /// with 0 folded to the driver default 5432 — so an unset port against an explicit 5432 is not drift.</item>
    /// <item><c>readOnlyIntent</c> / <c>multiSubnetFailover</c> — SQL Server only: ApplicationIntent and
    /// MultiSubnetFailover have no PostgreSQL equivalent and the Npgsql builder never sees them.</item>
    /// <item><c>trustServerCertificate</c> — everywhere EXCEPT a PostgreSQL target whose stored mode is
    /// Optional, where <c>SslMode.Prefer</c> is chosen without consulting the flag at all, so it is inert.
    /// The gate reads the STORE's mode, since the store's is the one in force.</item>
    /// <item><c>excludedDatabases</c> — trimmed, blanks dropped, de-duplicated and ORDERED, because it is
    /// consumed as a <c>NOT IN</c> set (<c>DatabaseExclusionFilter</c>) where order and repetition change
    /// nothing. Case follows the engine for the same reason <c>database</c> does, and it is live on BOTH:
    /// the SQL Server collectors splice it against <c>d.name</c>, and <c>PostgresTargetProvider</c> splices
    /// the same filter against <c>pg_database.datname</c> to choose the per-database fan-out — where
    /// <c>NOT IN</c> is case-sensitive, so folding case would silently treat two different exclusions as
    /// one.</item>
    /// <item><c>monthlyCostUsd</c> — compared numerically, so 100 against 100.00 is not drift. Not
    /// connection-relevant, but it does drive the FinOps figures, so it is not cosmetic either.</item>
    /// <item><c>alertDeliveryModeOverride</c> — null means "inherit the global" (#1236) and prints as such.</item>
    /// </list>
    ///
    /// <para><b>The credential is absent by construction.</b> <c>password</c> and <c>encryptedPassword</c>
    /// are the ONLY two darling.json per-server keys this method deliberately does not compare. Neither is
    /// read from the store (see <c>ReadRegisteredServersForComparisonAsync</c>) and neither is compared here,
    /// so no blob, no <c>file:</c>/<c>env:</c> reference and no plaintext can reach a log line through this
    /// path.</para>
    ///
    /// <para>The engine-gated fields read the STORE's engine, because the store is what the service connects
    /// with — if the two disagree about the engine, that disagreement is reported on its own line and the
    /// store's answer is the one in force.</para>
    /// </summary>
    internal static IReadOnlyList<SettingDrift> CompareServerSettings(MonitoredServer file, MonitoredServer store)
    {
        var drift = new List<SettingDrift>();
        if (file is null || store is null)
        {
            return drift;
        }

        var storeIsPostgres = store.IsPostgres;

        AddDrift(drift, "name", file.DisplayName, store.DisplayName, StringComparison.Ordinal, false);
        AddDrift(drift, "host", Trimmed(file.Host), Trimmed(store.Host), StringComparison.OrdinalIgnoreCase, true);
        /* PostgreSQL matches a database name byte for byte; SQL Server folds case on every default
           collation. Getting this backwards on PostgreSQL would MISS a real difference, which is the
           silent direction. */
        var nameComparison = storeIsPostgres ? StringComparison.Ordinal : StringComparison.OrdinalIgnoreCase;

        AddDrift(
            drift,
            "database",
            EffectiveDatabase(file.Database, storeIsPostgres),
            EffectiveDatabase(store.Database, storeIsPostgres),
            nameComparison,
            true);
        AddDrift(drift, "auth", Trimmed(file.Auth), Trimmed(store.Auth), StringComparison.OrdinalIgnoreCase, true);

        if (store.UsesSqlAuth || store.UsesEntra)
        {
            /* Username is meaningful for sql auth, for a service principal (the client id), and for a
               user-assigned managed identity (its client id) — anything but integrated. #3484. */
            AddDrift(
                drift,
                "username",
                NoneIfBlank(Trimmed(file.Username)),
                NoneIfBlank(Trimmed(store.Username)),
                StringComparison.Ordinal,
                true);
        }

        /* Displayed and compared SEPARATELY, and only here. The two are the same everywhere else, but on a
           PostgreSQL target Strict and Mandatory are one connection while remaining two different words in
           the file — so the comparison collapses them and the message still prints what each side says
           rather than a value neither holds. */
        var fileMode = EffectiveEncryptMode(file.EncryptMode);
        var storeMode = EffectiveEncryptMode(store.EncryptMode);
        if (!string.Equals(
                EncryptModeConnectKey(fileMode, storeIsPostgres),
                EncryptModeConnectKey(storeMode, storeIsPostgres),
                StringComparison.Ordinal))
        {
            drift.Add(new SettingDrift("encryptMode", fileMode, storeMode, true));
        }

        AddDrift(drift, "engine", EngineToken(file), EngineToken(store), StringComparison.Ordinal, true);

        /* Inert on a PostgreSQL target whose stored mode is Optional: that branch picks SslMode.Prefer
           without ever reading the flag. Live everywhere else, including SQL Server's Optional, where
           SqlClient still validates the certificate if the server negotiates encryption. */
        if (!storeIsPostgres || !string.Equals(storeMode, "Optional", StringComparison.Ordinal))
        {
            AddDrift(
                drift,
                "trustServerCertificate",
                Json(file.TrustServerCertificate),
                Json(store.TrustServerCertificate),
                StringComparison.Ordinal,
                true);
        }

        if (storeIsPostgres)
        {
            AddDrift(
                drift,
                "port",
                EffectivePostgresPort(file.Port),
                EffectivePostgresPort(store.Port),
                StringComparison.Ordinal,
                true);

            /* #5452: the AWS role a PostgreSQL server's RDS readers assume. Not a connection setting (the monitoring
               connection does not use it), so a difference does not touch the password backfill. The external ID is
               not compared: a stored secret is never read back for a compare. */
            AddDrift(
                drift,
                "awsRoleArn",
                NoneIfBlank(Trimmed(AwsRoleSettings.Normalize(file.AwsRoleArn))),
                NoneIfBlank(Trimmed(AwsRoleSettings.Normalize(store.AwsRoleArn))),
                StringComparison.Ordinal,
                false);

            /* V390 (#12299): the Azure resource id a PostgreSQL server's Azure Monitor read uses. Not a connection setting either.
               Azure compares the id without case, so this does too. */
            AddDrift(
                drift,
                "azureResourceId",
                NoneIfBlank(Trimmed(AzureResourceSettings.Normalize(file.AzureResourceId))),
                NoneIfBlank(Trimmed(AzureResourceSettings.Normalize(store.AzureResourceId))),
                StringComparison.OrdinalIgnoreCase,
                false);
        }
        else
        {
            AddDrift(drift, "readOnlyIntent", Json(file.ReadOnlyIntent), Json(store.ReadOnlyIntent), StringComparison.Ordinal, true);
            AddDrift(
                drift,
                "multiSubnetFailover",
                Json(file.MultiSubnetFailover),
                Json(store.MultiSubnetFailover),
                StringComparison.Ordinal,
                true);
            /* #6254: where Query Store is read from. It is a field of the connection identity and bound into a sealed password when set,
               so a difference touches the password backfill as a connection setting does. */
            AddDrift(
                drift,
                "queryStoreReplica",
                NoneIfBlank(QueryStoreReplicaSetting.Normalize(file.QueryStoreReplica) ?? ""),
                NoneIfBlank(QueryStoreReplicaSetting.Normalize(store.QueryStoreReplica) ?? ""),
                StringComparison.Ordinal,
                true);
        }

        AddDrift(
            drift,
            "excludedDatabases",
            NormalizeExcludedDatabases(file.ExcludedDatabases, storeIsPostgres),
            NormalizeExcludedDatabases(store.ExcludedDatabases, storeIsPostgres),
            nameComparison,
            false);

        /* #7639: the databases that get Extended Events sessions. SQL Server compares names without case, so the set is compared that way on both engines. */
        AddDrift(
            drift,
            "xeSessionDatabases",
            NormalizeExcludedDatabases(file.XeSessionDatabases, false),
            NormalizeExcludedDatabases(store.XeSessionDatabases, false),
            StringComparison.OrdinalIgnoreCase,
            false);

        if (file.MonthlyCostUsd != store.MonthlyCostUsd)
        {
            drift.Add(new SettingDrift(
                "monthlyCostUsd",
                file.MonthlyCostUsd.ToString(System.Globalization.CultureInfo.InvariantCulture),
                store.MonthlyCostUsd.ToString(System.Globalization.CultureInfo.InvariantCulture),
                false));
        }

        AddDrift(
            drift,
            "alertDeliveryModeOverride",
            file.AlertDeliveryModeOverride?.ToString() ?? "(inherit)",
            store.AlertDeliveryModeOverride?.ToString() ?? "(inherit)",
            StringComparison.Ordinal,
            false);

        return drift;
    }

    private static void AddDrift(
        List<SettingDrift> into, string field, string fileValue, string storeValue, StringComparison comparison, bool affectsConnection)
    {
        if (!string.Equals(fileValue, storeValue, comparison))
        {
            into.Add(new SettingDrift(field, fileValue, storeValue, affectsConnection));
        }
    }

    private static string Trimmed(string? value) => value?.Trim() ?? "";

    /// <summary>What a blank value prints as in a drift line.</summary>
    private const string NoneText = "(none)";

    private static string NoneIfBlank(string value) => string.IsNullOrEmpty(value) ? NoneText : value;

    private static string Json(bool value) => value ? "true" : "false";

    /// <summary>The database the connection actually opens: blank means the engine's implicit default.</summary>
    private static string EffectiveDatabase(string? database, bool isPostgres) =>
        string.IsNullOrWhiteSpace(database) ? (isPostgres ? "postgres" : "master") : database.Trim();

    /// <summary>
    /// The encrypt mode the connection is actually built with — <see cref="MonitoredServerConnection"/>'s
    /// fail-closed fold, in canonical casing so the log prints the mode in force rather than what was typed.
    /// </summary>
    private static string EffectiveEncryptMode(string? mode) => mode?.Trim().ToUpperInvariant() switch
    {
        "STRICT" => "Strict",
        "OPTIONAL" => "Optional",
        _ => "Mandatory",
    };

    /// <summary>
    /// How many DISTINCT connections the three modes make on this engine, which is not the same number on
    /// both. SQL Server maps them to three <c>SqlConnectionEncryptOption</c> values, so all three are
    /// separate. The Npgsql builder branches on <c>OPTIONAL</c> alone — everything else takes the same
    /// <c>SslMode</c> arm — so on PostgreSQL Strict and Mandatory are ONE bucket and reporting them as drift
    /// would report a difference the connection cannot express.
    /// </summary>
    private static string EncryptModeConnectKey(string canonicalMode, bool isPostgres) =>
        isPostgres && string.Equals(canonicalMode, "Strict", StringComparison.Ordinal)
            ? "Mandatory"
            : canonicalMode;

    private static string EngineToken(MonitoredServer server) =>
        server.IsPostgres ? "postgres" : "sqlserver";

    /// <summary>0 means "the driver's default", which for Npgsql is 5432 — so the two are one value.</summary>
    private static string EffectivePostgresPort(int port) =>
        (port > 0 ? port : 5432).ToString(System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>
    /// The excluded-database list as the collectors see it: a set. <c>DatabaseExclusionFilter</c> splices it
    /// into a <c>NOT IN</c>, so order, repetition and surrounding whitespace change nothing, and warning about
    /// any of them would be warning about a difference that does not exist.
    ///
    /// <para>Case follows the ENGINE, because the <c>NOT IN</c> is evaluated by it: PostgreSQL compares
    /// <c>datname</c> byte for byte (the list picks the per-database fan-out in
    /// <c>PostgresTargetProvider.BuildDatabaseListPlan</c>), while SQL Server's <c>d.name</c> comparison folds
    /// case on every default collation. Folding case on PostgreSQL would treat two genuinely different
    /// exclusions as one, which is the silent direction.</para>
    /// </summary>
    private static string NormalizeExcludedDatabases(IEnumerable<string>? names, bool isPostgres)
    {
        if (names is null)
        {
            return "(none)";
        }

        var comparer = isPostgres ? StringComparer.Ordinal : StringComparer.OrdinalIgnoreCase;
        var set = names
            .Where(n => !string.IsNullOrWhiteSpace(n))
            .Select(n => n.Trim())
            .Distinct(comparer)
            .OrderBy(n => n, comparer)
            .ToList();

        return set.Count == 0 ? "(none)" : string.Join(", ", set);
    }

    /// <summary>
    /// Renders the drift for the log line: <c>server: field (file=X, store=Y), field (…)</c>, servers joined
    /// by <c> | </c>. Truncated to <paramref name="maxServers"/> with the remainder counted rather than
    /// dropped silently. Pure, so the exact operator-facing text is pinned by a test.
    /// </summary>
    internal static string FormatSettingDrift(IReadOnlyList<ServerSettingDrift> drifted, int maxServers)
    {
        if (drifted is null || drifted.Count == 0)
        {
            return "";
        }

        var shown = maxServers > 0 && drifted.Count > maxServers ? maxServers : drifted.Count;
        var parts = new List<string>(shown + 1);
        for (int i = 0; i < shown; i++)
        {
            var server = drifted[i];
            /* #9787: a row saved before the control-character rule can hold one in any of these values; it prints as \uXXXX text
               (DriftValue and DriftFieldValue escape every character that does not print, #9693). */
            var fields = server.Fields.Select(f => $"{f.Field} (file={DriftFieldValue(f.FileValue)}, store={DriftFieldValue(f.StoreValue)})");
            parts.Add($"{DriftValue(server.Server)}: {string.Join(", ", fields)}");
        }

        if (shown < drifted.Count)
        {
            parts.Add($"and {drifted.Count - shown} more not listed");
        }

        return string.Join(" | ", parts);
    }

    /// <summary>
    /// The file entries whose <c>server_id</c> is absent from the store, by display name. Pure so the
    /// comparison is testable without a store — the log line above is the only part that needs one.
    /// </summary>
    internal static IReadOnlyList<string> ServersOnlyInFile(
        IEnumerable<MonitoredServer> fileServers, ISet<int> storeServerIds, ISet<string>? storeNames = null)
    {
        var missing = new List<string>();
        if (fileServers is null)
        {
            return missing;
        }

        foreach (var server in fileServers)
        {
            /* A file entry has no StoredServerId, so ServerId here IS the derivation: "would the id this file
               entry describes be in the store". That was the whole test until #2158 made an edit preserve its
               identity — a re-addressed server keeps its own id so its history stays attached, which means the
               file's derived id no longer matches it and the id arm alone now reports a monitored server as
               absent. The NAME arm answers the question the log actually asks, "is this file entry represented
               in the store at all", and it is the operator-facing key: the display name is what they typed and
               what the Viewer shows, and an edit does not change it.

               Deliberately either-or rather than name-only. Two different file entries can share a display
               name (nothing enforces uniqueness), so name-only would hide a genuinely unmonitored server
               behind a same-named sibling; and the id arm still resolves the common case exactly. */
            if (storeServerIds.Contains(server.ServerId))
            {
                continue;
            }

            if (storeNames is not null && storeNames.Contains(server.DisplayName))
            {
                continue;
            }

            missing.Add(server.DisplayName);
        }

        return missing;
    }

    private static async Task<long> CountAsync(NpgsqlConnection connection, string table, CancellationToken ct)
    {
        /* table is a compile-time constant name, never user input — interpolation is safe. */
        using var command = new NpgsqlCommand($"SELECT COUNT(*) FROM config.{table}", connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }

    private static async Task SeedServiceRowAsync(NpgsqlConnection connection, DarlingConfig config, DateTime now, CancellationToken ct)
    {
        /* config_version starts at 0; the four desired-state seed writes below bump it via the trigger,
           so the worker's post-seed baseline read reflects the seeded state and triggers no spurious reload. */
        using var command = new NpgsqlCommand(@"
INSERT INTO config_service (id, paused, capture_plans, query_store_backfill_enabled, query_store_text_budget_mb, max_concurrent_sweeps, plan_xml_compression, mcp_enabled, mcp_port, web_enabled, web_port, plan_content_retention_days, compose_statement_timeout_seconds, query_store_fetch_top_n, config_version, updated_at, updated_by)
VALUES (1, FALSE, $1, $7, $8, $9, $10, $2, $3, $4, $5, $11, $12, $13, 0, $6, 'seed')
ON CONFLICT (id) DO NOTHING", connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
        command.Parameters.AddWithValue(config.CapturePlans);
        command.Parameters.AddWithValue(config.Mcp.Enabled);
        command.Parameters.AddWithValue(config.Mcp.Port);
        command.Parameters.AddWithValue(config.Web.Enabled);
        command.Parameters.AddWithValue(config.Web.Port);
        command.Parameters.AddWithValue(now);
        command.Parameters.AddWithValue(config.QueryStoreBackfillEnabled);
        command.Parameters.AddWithValue(config.QueryStoreTextBudgetMb);
        command.Parameters.AddWithValue(config.MaxConcurrentSweeps);
        /* Normalized at the WRITE too, not just the read: the V62 CHECK is case-sensitive by design
           (it mirrors this normalizer's output), so seeding the raw file value would turn
           "planXmlCompression": "GZIP" in darling.json into a CHECK violation during store bring-up —
           the seed is the last step of first contact, and a cosmetic casing choice must not fail it. */
        command.Parameters.AddWithValue(NormalizePlanXmlCompression(config.PlanXmlCompression));
        command.Parameters.AddWithValue(ClampPlanContentRetentionDays(config.PlanContentRetentionDays));
        command.Parameters.AddWithValue(ClampComposeStatementTimeoutSeconds(config.ComposeStatementTimeoutSeconds));
        command.Parameters.AddWithValue(ClampQueryStoreFetchTopN(config.QueryStoreFetchTopN));
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task SeedAlertSettingsAsync(NpgsqlConnection connection, DarlingConfig config, DateTime now, CancellationToken ct)
    {
        var a = config.Alerts;
        var an = config.Analysis;

        /* Every knob rung APPENDS to this column list and to the bindings below in the same order, so
           no existing placeholder ordinal moves: #2349's four file-growth gates, then #3297's two
           Retention Held ratios (V119), then #3368's two deadlock-rate tiers (V120), ..., then #3653's two
           Long-Running Query opt-out lists (text[], the excluded_databases shape).

           ONE column the read selects is DELIBERATELY ABSENT here: analysis_uncorroborated_route (#3712, V137),
           the store half of the uncorroborated-finding route knob. It is a nullable tri-state whose NULL means
           "not set in the store; darling.json's analysis.uncorroboratedRoute governs", and the precedence the
           resolver applies is store non-NULL wins over file. Seeding the file's value INTO it would make the
           store win from the first start on every install, so the file could never govern again without an
           operator clearing the column -- the third state would exist in the schema and be reachable on no
           store. Omitted from the INSERT, the column takes its NULL, which is exactly what an upgraded store
           reads too; the file keeps governing until someone writes a route through the Viewer or
           update_alert_settings. The rung doc (PgMigrations V137) says the same from the DDL side.

           ANNOTATE HERE. THE COLUMN LIST CARRIES NO COMMENTS AT ALL, and that is a hard rule rather
           than a preference: ConfigSeedStatementArityTests parses this statement with one regex that
           captures the column list up to the first ')' and splits it on ','. A closing parenthesis in
           a comment there ends the capture early, so the whole INSERT stops matching and its arity is
           unchecked rather than wrong; a comma makes a clause of the comment count as a column. Both
           are invisible in the statement itself and loud only in that guard, so wording a comment
           carefully is not the fix - the fix is that the prose lives up here. */
        using var command = new NpgsqlCommand(@"
INSERT INTO config_alert_settings (
    id, enabled, cpu_enabled, cpu_threshold_percent, cpu_mode, blocking_enabled, blocking_count_threshold,
    deadlock_enabled, deadlock_count_threshold, poison_wait_enabled, poison_wait_threshold_ms,
    long_running_query_enabled, long_running_query_threshold_minutes, tempdb_space_enabled,
    tempdb_space_threshold_percent, low_disk_enabled, low_disk_threshold_percent, low_disk_threshold_gb,
    long_running_job_enabled, long_running_job_multiplier, failed_job_enabled, failed_job_lookback_minutes,
    cooldown_minutes, excluded_databases, analysis_enabled, analysis_interval_minutes,
    analysis_notifications_enabled, analysis_notify_severity, delivery_mode, per_event_max,
    long_running_query_max_results, long_running_query_exclude_sp_server_diagnostics,
    long_running_query_exclude_wait_for, long_running_query_exclude_backups,
    long_running_query_exclude_misc_waits, long_running_query_exclude_cdc, notify_connection_changes,
    notify_connection_down_at_startup, connection_refire_minutes,
    notify_ag_health, ag_lag_alert_seconds, ag_redo_queue_alert_kb,
    ag_disconnect_refire_minutes, blocking_wait_seconds_threshold, pvs_enabled, pvs_threshold_percent,
    pvs_floor_gb, modified_at, database_state_enabled,
    self_disk_free_warn_percent, collection_stale_minutes, collection_failure_threshold,
    disk_critical_free_percent, disk_critical_free_gb, analysis_notify_cooldown_minutes,
    store_job_cadence_warn_percent,
    file_growth_enabled, file_growth_rise_mb, file_growth_volume_percent, file_growth_lookback_minutes,
    retention_hold_warn_ratio, retention_hold_critical_ratio,
    deadlock_warn_per_hour, deadlock_critical_per_hour,
    pg_deadlock_count_threshold, pg_blocking_count_threshold,
    fleet_sweep_enabled, fleet_sweep_interval_minutes,
    self_disk_free_warn_gb,
    long_running_query_excluded_program_name_prefixes, long_running_query_excluded_logins,
    runnable_queue_enabled, runnable_queue_warning_per_scheduler, runnable_queue_critical_per_scheduler,
    client_timeouts_enabled, client_timeouts_warning_per_minute, client_timeouts_critical_per_minute,
    excluded_volumes,
    client_timeouts_warning_multiple, client_timeouts_critical_multiple,
    agent_alert_gaps_enabled, backup_overdue_enabled, log_backup_overdue_enabled, checkdb_overdue_enabled,
    identity_capacity_enabled, identity_capacity_warning_percent, identity_capacity_critical_percent,
    blocking_warn_per_hour, blocking_critical_per_hour, blocking_warn_wait_seconds, blocking_critical_wait_seconds,
    blocking_warn_snapshot_wait_seconds, blocking_critical_snapshot_wait_seconds,
    daily_report_enabled, daily_report_send_at, daily_report_time_zone, daily_report_title,
    backup_overdue_threshold_hours, log_backup_overdue_threshold_minutes, checkdb_overdue_threshold_hours,
    tempdb_log_space_enabled, tempdb_log_space_threshold_percent,
    tempdb_growth_fit_enabled,
    instance_restarted_enabled, memory_dumps_enabled,
    self_store_growth_enabled, self_store_growth_floor_gb, self_store_growth_object_floor_gb,
    severe_error_enabled,
    wait_pileup_enabled, wait_pileup_warning_requests, wait_pileup_critical_requests, wait_pileup_window_minutes,
    long_running_job_max_minutes,
    report_failure_enabled, report_failure_lookback_minutes)
VALUES (1, $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21,
        $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, $33, $34, $35, $36, $37, $38, $39, $40, $41, $42,
        $43, $44, $45, $46, $47, $48, $49, $50, $51, $52, $53, $54, $55, $56, $57, $58, $59, $60, $61, $62, $63,
        $64, $65, $66, $67, $68, $69, $70, $71, $72, $73, $74, $75, $76, $77, $78, $79, $80, $81, $82, $83, $84, $85, $86, $87, $88, $89, $90, $91, $92, $93, $94, $95, $96, $97, $98, $99, $100, $101, $102, $103, $104, $105, $106, $107, $108, $109, $110, $111, $112, $113, $114, $115)
ON CONFLICT (id) DO NOTHING", connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
        command.Parameters.AddWithValue(a.Enabled);
        command.Parameters.AddWithValue(a.CpuEnabled);
        command.Parameters.AddWithValue(a.CpuThresholdPercent);
        command.Parameters.AddWithValue(a.CpuMode);
        command.Parameters.AddWithValue(a.BlockingEnabled);
        command.Parameters.AddWithValue(a.BlockingCountThreshold);
        command.Parameters.AddWithValue(a.DeadlockEnabled);
        command.Parameters.AddWithValue(a.DeadlockCountThreshold);
        command.Parameters.AddWithValue(a.PoisonWaitEnabled);
        command.Parameters.AddWithValue(a.PoisonWaitThresholdMs);
        command.Parameters.AddWithValue(a.LongRunningQueryEnabled);
        command.Parameters.AddWithValue(a.LongRunningQueryThresholdMinutes);
        command.Parameters.AddWithValue(a.TempDbSpaceEnabled);
        command.Parameters.AddWithValue(a.TempDbSpaceThresholdPercent);
        command.Parameters.AddWithValue(a.LowDiskEnabled);
        command.Parameters.AddWithValue(a.LowDiskThresholdPercent);
        command.Parameters.AddWithValue(a.LowDiskThresholdGb);
        command.Parameters.AddWithValue(a.LongRunningJobEnabled);
        command.Parameters.AddWithValue(a.LongRunningJobMultiplier);
        command.Parameters.AddWithValue(a.FailedJobEnabled);
        command.Parameters.AddWithValue(a.FailedJobLookbackMinutes);
        command.Parameters.AddWithValue(a.CooldownMinutes);
        AddTextArray(command, ExcludedDatabaseNames.Normalize(a.ExcludedDatabases));
        command.Parameters.AddWithValue(an.Enabled);
        command.Parameters.AddWithValue(an.IntervalMinutes);
        command.Parameters.AddWithValue(an.NotificationsEnabled);
        command.Parameters.AddWithValue(an.NotifySeverity);
        /* #1141 delivery mode: the enum name ("Summary"/"PerEvent") into the text column; the read parses it back. */
        command.Parameters.AddWithValue(a.DeliveryMode.ToString());
        command.Parameters.AddWithValue(a.PerEventMax);
        /* V20 long-running-query read shape (max results + the five noise-filter opt-outs). */
        command.Parameters.AddWithValue(a.LongRunningQueryMaxResults);
        command.Parameters.AddWithValue(a.LongRunningQueryExcludeSpServerDiagnostics);
        command.Parameters.AddWithValue(a.LongRunningQueryExcludeWaitFor);
        command.Parameters.AddWithValue(a.LongRunningQueryExcludeBackups);
        command.Parameters.AddWithValue(a.LongRunningQueryExcludeMiscWaits);
        command.Parameters.AddWithValue(a.LongRunningQueryExcludeCdc);
        /* V20 connection-change notify gate. */
        command.Parameters.AddWithValue(a.NotifyConnectionChanges);
        /* V33 #1659 opt-ins: already-down-at-first-sight + standing-outage re-fire. */
        command.Parameters.AddWithValue(a.NotifyConnectionDownAtStartup);
        command.Parameters.AddWithValue(a.ConnectionRefireMinutes);
        /* V35 #991 Availability Group knobs: master switch + the two sync-behind triggers. */
        command.Parameters.AddWithValue(a.NotifyAgHealth);
        command.Parameters.AddWithValue(a.AgLagAlertSeconds);
        command.Parameters.AddWithValue(a.AgRedoQueueAlertKb);
        /* V37 #1696: AG disconnect re-fire. */
        command.Parameters.AddWithValue(a.AgDisconnectRefireMinutes);
        /* V40 #1839: total-blocked-wait gate (0 = off). */
        command.Parameters.AddWithValue(a.BlockingWaitSecondsThreshold);
        /* V48 #1984: PVS-pressure alert (enable + percent trigger + GB floor). */
        command.Parameters.AddWithValue(a.PvsEnabled);
        command.Parameters.AddWithValue(a.PvsThresholdPercent);
        command.Parameters.AddWithValue(a.PvsFloorGb);
        command.Parameters.AddWithValue(now);
        /* V49 database-state alert master switch (appended last, matching the ALTER's physical order). */
        command.Parameters.AddWithValue(a.DatabaseStateEnabled);
        /* V55 #2107: the previously-hardcoded threshold knobs, appended in the ALTER's order. */
        command.Parameters.AddWithValue(a.SelfDiskFreeWarnPercent);
        command.Parameters.AddWithValue(a.CollectionStaleMinutes);
        command.Parameters.AddWithValue(a.CollectionFailureThreshold);
        command.Parameters.AddWithValue(a.DiskCriticalFreePercent);
        command.Parameters.AddWithValue(a.DiskCriticalFreeGb);
        command.Parameters.AddWithValue(a.AnalysisNotifyCooldownMinutes);
        command.Parameters.AddWithValue(a.StoreJobCadenceWarnPercent);
        /* #2349, bound in the same order the columns were appended. */
        command.Parameters.AddWithValue(a.FileGrowthEnabled);
        command.Parameters.AddWithValue(a.FileGrowthRiseMb);
        command.Parameters.AddWithValue(a.FileGrowthVolumePercent);
        command.Parameters.AddWithValue(a.FileGrowthLookbackMinutes);
        /* #3297, bound in the same order the V119 columns were appended. Seeded RAW like every sibling: the
           clamps live on DarlingAlertSettings, and a pair where critical sits below warn is a legitimate
           setting (every fire is Critical), not a state to normalize on the way in. */
        command.Parameters.AddWithValue(a.RetentionHoldWarnRatio);
        command.Parameters.AddWithValue(a.RetentionHoldCriticalRatio);
        /* #3368, bound in the same order the V120 columns were appended. Seeded RAW like every sibling: the
           clamp lives on DeadlockRateThresholds, and a pair where critical sits below warn is a legitimate
           setting (every banded rate is Critical), not a state to normalize on the way in. */
        command.Parameters.AddWithValue(a.DeadlockWarnPerHour);
        command.Parameters.AddWithValue(a.DeadlockCriticalPerHour);
        /* #3444, bound in the same order the V122 columns were appended. Seeded RAW like every sibling:
           the floor lives on DarlingAlertSettings, so what the store holds is what get_alert_settings
           reports back. */
        command.Parameters.AddWithValue(a.PgDeadlockCountThreshold);
        command.Parameters.AddWithValue(a.PgBlockingCountThreshold);
        /* #3466, bound in the same order the V124 columns were appended. Seeded RAW like every sibling:
           the cadence clamp lives at the worker's read (FleetSweepCadence's bounds), so what the store
           holds is what get_alert_settings reports back. */
        command.Parameters.AddWithValue(a.FleetSweepEnabled);
        command.Parameters.AddWithValue(a.FleetSweepIntervalMinutes);
        /* #3528, bound in the same order the V126 column was appended. Seeded RAW like every sibling:
           the floor-at-0 lives on DarlingAlertSettings, so what the store holds is what
           get_alert_settings reports back. */
        command.Parameters.AddWithValue(a.SelfDiskFreeWarnGb);
        /* #3653 (A5, Q5), bound in the same order the two text[] columns were appended (V135). Seeded through
           the shared normaliser (trim, blanks dropped, case-insensitive dedupe) so the store holds the list the
           engine will apply and get_alert_settings reports back. On a fresh install these are darling.json's
           values, which default to the production read's seeds (the job-step program prefix; the two NT
           AUTHORITY logins) — the same values the rung's column DEFAULT gives a pre-rung row. */
        AddTextArray(command, LongRunningQueryExclusions.Normalize(a.LongRunningQueryExcludedProgramNamePrefixes));
        AddTextArray(command, LongRunningQueryExclusions.Normalize(a.LongRunningQueryExcludedLogins));
        /* #5641, bound in the same order the V177 columns were appended. Seeded RAW like every sibling: the clamp
           (Warning at least 1, Critical never below Warning) lives on DarlingAlertSettings. */
        command.Parameters.AddWithValue(a.RunnableQueueEnabled);
        command.Parameters.AddWithValue(a.RunnableQueueWarningPerScheduler);
        command.Parameters.AddWithValue(a.RunnableQueueCriticalPerScheduler);
        /* #5640, bound in the same order the V179 columns were appended. Seeded RAW like every sibling: the clamp lives on
           DarlingAlertSettings. The switch seeds FALSE (darling.json's default): the alert ships off. */
        command.Parameters.AddWithValue(a.ClientTimeoutsEnabled);
        command.Parameters.AddWithValue(a.ClientTimeoutsWarningPerMinute);
        command.Parameters.AddWithValue(a.ClientTimeoutsCriticalPerMinute);
        /* #6098, bound last in the same order the V200 column was appended. Seeded through the shared normaliser (trim,
           blanks dropped, a trailing separator ignored when de-duplicating) so the store holds the list the engine will
           apply and get_alert_settings reports back. */
        AddTextArray(command, VolumeExclusions.Normalize(a.ExcludedVolumes));
        /* #5736, bound last in the same order the V211 columns were appended. Seeded RAW like every sibling: the clamp lives on DarlingAlertSettings. */
        command.Parameters.AddWithValue(a.ClientTimeoutsWarningMultiple);
        command.Parameters.AddWithValue(a.ClientTimeoutsCriticalMultiple);
        /* #6874, bound last in the order the V222 column was appended. The switch seeds FALSE: the alert ships off. */
        command.Parameters.AddWithValue(a.AgentAlertGapsEnabled);
        /* #6873, bound last in the order the V223 columns were appended. The three switches seed FALSE: the alerts ship off. */
        command.Parameters.AddWithValue(a.BackupOverdueEnabled);
        command.Parameters.AddWithValue(a.LogBackupOverdueEnabled);
        command.Parameters.AddWithValue(a.CheckDbOverdueEnabled);
        /* #6875, bound last in the order the V224 columns were appended. The switch seeds FALSE: the alert ships off. The bars are seeded RAW, the clamp lives on DarlingAlertSettings. */
        command.Parameters.AddWithValue(a.IdentityCapacityEnabled);
        command.Parameters.AddWithValue(a.IdentityCapacityWarningPercent);
        command.Parameters.AddWithValue(a.IdentityCapacityCriticalPercent);
        /* #6927, bound last in the order the V228 columns were appended. Seeded RAW like every sibling: the clamp lives on BlockingBandThresholds. */
        command.Parameters.AddWithValue(a.BlockingWarnPerHour);
        command.Parameters.AddWithValue(a.BlockingCriticalPerHour);
        command.Parameters.AddWithValue(a.BlockingWarnWaitSeconds);
        command.Parameters.AddWithValue(a.BlockingCriticalWaitSeconds);
        /* #7028, bound last in the order the V230 columns were appended. RAW like every sibling. */
        command.Parameters.AddWithValue(a.BlockingWarnSnapshotWaitSeconds);
        command.Parameters.AddWithValue(a.BlockingCriticalSnapshotWaitSeconds);
        /* #7041, bound last in the order the V232 columns were appended. The switch seeds FALSE: the report ships off. The send time seeds as a time of day; zone and title seed NULL when unset. */
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Boolean, Value = a.DailyReportEnabled });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Time, Value = Reports.DailyHealthReportSettings.ResolveSendAt(a.DailyReportSendAt).ToTimeSpan() });
        AddNullableText(command, a.DailyReportTimeZone);
        AddNullableText(command, a.DailyReportTitle);
        command.Parameters.AddWithValue(a.BackupOverdueThresholdHours);
        command.Parameters.AddWithValue(a.LogBackupOverdueThresholdMinutes);
        command.Parameters.AddWithValue(a.CheckDbOverdueThresholdHours);
        command.Parameters.AddWithValue(a.TempDbLogSpaceEnabled);
        command.Parameters.AddWithValue(a.TempDbLogSpaceThresholdPercent);
        /* #8882 (V270), bound last in the order the column was appended. The switch seeds TRUE (darling.json's default): the alert ships on. */
        command.Parameters.AddWithValue(a.TempDbGrowthFitEnabled);
        /* #8884, bound last in the order the V271 columns were appended. Both switches seed from darling.json, which defaults them on. */
        command.Parameters.AddWithValue(a.InstanceRestartedEnabled);
        command.Parameters.AddWithValue(a.MemoryDumpsEnabled);
        /* #9000 (V276), bound last in the order the columns were appended. */
        command.Parameters.AddWithValue(a.SelfStoreGrowthEnabled);
        command.Parameters.AddWithValue(a.SelfStoreGrowthFloorGb);
        command.Parameters.AddWithValue(a.SelfStoreGrowthObjectFloorGb);
        /* #8890, bound last in the order the column was appended. The switch seeds FALSE (darling.json's default): the alert ships off. */
        command.Parameters.AddWithValue(a.SevereErrorEnabled);
        /* #10153, bound last in the order the columns were appended. The switch seeds FALSE (darling.json's default): the alert ships off. */
        command.Parameters.AddWithValue(a.WaitPileupEnabled);
        command.Parameters.AddWithValue(a.WaitPileupWarningRequests);
        command.Parameters.AddWithValue(a.WaitPileupCriticalRequests);
        command.Parameters.AddWithValue(a.WaitPileupWindowMinutes);
        command.Parameters.AddWithValue(a.LongRunningJobMaxMinutes);
        /* #1119 (V363), bound last in the order the columns were appended. The switch seeds FALSE (darling.json's default): the alert ships off. */
        command.Parameters.AddWithValue(a.ReportFailureEnabled);
        command.Parameters.AddWithValue(a.ReportFailureLookbackMinutes);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task SeedNotificationAsync(NpgsqlConnection connection, DarlingConfig config, DateTime now, CancellationToken ct)
    {
        var s = config.Smtp;
        var w = config.Webhooks;
        using var command = new NpgsqlCommand(@"
INSERT INTO config_notification (
    id, smtp_host, smtp_port, smtp_use_ssl, smtp_username, smtp_encrypted_password, smtp_from_address,
    smtp_recipients, email_cooldown_minutes, teams_url, teams_proxy, slack_url, slack_proxy, modified_at,
    generic_url, generic_headers, generic_body_template, generic_proxy,
    pagerduty_routing_key, pagerduty_use_eu_region, pagerduty_proxy, pagerduty_auto_resolve,
    slack_send_resolutions, teams_send_resolutions, generic_send_resolutions, email_send_resolutions,
    slack_bot_token, slack_app_token)
VALUES (1, $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27)
ON CONFLICT (id) DO NOTHING", connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
        command.Parameters.AddWithValue(s.Host);
        command.Parameters.AddWithValue(s.Port);
        command.Parameters.AddWithValue(s.UseSsl);
        AddNullableText(command, s.Username);
        AddNullableText(command, s.EncryptedPassword);
        command.Parameters.AddWithValue(s.From);
        command.Parameters.AddWithValue(s.To);
        command.Parameters.AddWithValue(s.EmailCooldownMinutes);
        command.Parameters.AddWithValue(w.TeamsUrl);
        command.Parameters.AddWithValue(w.TeamsProxy);
        command.Parameters.AddWithValue(w.SlackUrl);
        command.Parameters.AddWithValue(w.SlackProxy);
        command.Parameters.AddWithValue(now);
        /* #6715: every other column ReadNotificationAsync reads that darling.json can set. The row is read back whole and the store
           wins, so a column this INSERT left out kept its empty default and the file's value was dead. Raw like the Teams and Slack
           values above: a value that is not sealed is read as stored (DarlingWebhookSecrets.OpenValue). The signing keys are not here:
           WebhooksConfig.GenericSigning is JsonIgnore, so the file cannot carry one. */
        command.Parameters.AddWithValue(w.GenericUrl);
        command.Parameters.AddWithValue(w.GenericHeaders);
        command.Parameters.AddWithValue(w.GenericBodyTemplate);
        command.Parameters.AddWithValue(w.GenericProxy);
        command.Parameters.AddWithValue(w.PagerDutyRoutingKey);
        command.Parameters.AddWithValue(w.PagerDutyUseEuRegion);
        command.Parameters.AddWithValue(w.PagerDutyProxy);
        command.Parameters.AddWithValue(w.PagerDutyAutoResolve);
        command.Parameters.AddWithValue(w.SlackSendResolutions);
        command.Parameters.AddWithValue(w.TeamsSendResolutions);
        command.Parameters.AddWithValue(w.GenericSendResolutions);
        command.Parameters.AddWithValue(s.SendResolutions);
        /* #7656: the Slack bot's tokens, raw like the URLs above; the start seal below seals a plain one. */
        command.Parameters.AddWithValue(w.SlackBotToken);
        command.Parameters.AddWithValue(w.SlackAppToken);
        await command.ExecuteNonQueryAsync(ct);
    }

    /* ---------------- seal the plain text webhook values on the settings row (#6715) ---------------- */

    /// <summary>
    /// #6715: seals each webhook value on the notification settings row (<c>config_notification</c> id 1) that is still stored as
    /// plain text: the Teams, Slack and generic URLs, the generic headers and the PagerDuty routing key. The first start's seed
    /// copies them from darling.json before the password key is loaded, and an older build can have left one too. The reader
    /// passes a plain value through (<see cref="DarlingWebhookSecrets"/>), so they work, but until now they stayed plain text until
    /// the next save. The worker runs this on every start, right after the key ring loads and before the first config view.
    /// <para>Each value is sealed the way <c>update_notification_channels</c> seals it
    /// (<see cref="NotificationRouteWriter.SealNewSettingsValue"/>, for the channel's proxy; the headers for the generic URL text as it
    /// will be stored), and written with a compare-and-set: a column changes only while it and what its seal is bound to (its proxy,
    /// for the headers the generic URL too) still hold what was read. A Viewer, web or MCP save that lands in between wins (the MCP
    /// and web hosts can take a write before this runs, #5240). The UPDATE fires the row's statement trigger, which bumps
    /// <c>config_version</c> like every other write; it runs only when there is a value to seal.</para>
    /// <para>A ring that cannot seal, or a value a save would refuse, leaves the value as it is with one warning that names the
    /// columns, never a value, and the next start tries again. The generic URL stays plain text while a signing key is saved for
    /// it (the key is sealed for the URL's stored text), and the headers are sealed only with a sealed (or empty) generic URL.
    /// Never throws except for cancellation. <paramref name="afterRead"/> is the tests' seam between the read and the write.</para>
    /// </summary>
    public async Task SealPlainWebhookSettingsAsync(
        IPasswordKeyRing ring, CancellationToken cancellationToken, Func<CancellationToken, Task>? afterRead = null)
    {
        ArgumentNullException.ThrowIfNull(ring);
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.StoreConfig, cancellationToken);
            var v = new string?[11];
            bool signingSaved;
            await using (var select = new NpgsqlCommand(
                "SELECT teams_url, teams_proxy, slack_url, slack_proxy, generic_url, generic_headers, generic_proxy, "
                + "pagerduty_routing_key, pagerduty_proxy, slack_bot_token, slack_app_token, "
                + "COALESCE(signing_key, '') <> '' OR COALESCE(previous_signing_key, '') <> '' "
                + "FROM config_notification WHERE id = 1",
                connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds })
            await using (var reader = await select.ExecuteReaderAsync(cancellationToken))
            {
                if (!await reader.ReadAsync(cancellationToken))
                {
                    return;
                }

                for (var i = 0; i < v.Length; i++)
                {
                    v[i] = reader.IsDBNull(i) ? null : reader.GetString(i);
                }

                signingSaved = reader.GetBoolean(11);
            }

            static bool IsPlain(string? value) => !string.IsNullOrWhiteSpace(value) && !PasswordSeal.IsSealed(value);
            var plain = new (int Index, string Column)[]
                {
                    (0, "teams_url"), (2, "slack_url"), (4, "generic_url"), (5, "generic_headers"), (7, "pagerduty_routing_key"),
                    (9, "slack_bot_token"), (10, "slack_app_token"),
                }
                .Where(c => IsPlain(v[c.Index])).Select(c => c.Column).ToList();
            if (plain.Count == 0)
            {
                return;
            }

            if (!ring.Status.CanSeal)
            {
                _logger?.LogWarning(
                    "The notification settings hold {Columns} as plain text, and the password key cannot seal them at this start ({Reason}). They stay as they are; the next start tries again.",
                    string.Join(", ", plain), (ring.Status.Reason ?? DarlingPasswordKey.NotReadyReason).TrimEnd('.'));
                return;
            }

            var (seal, refusal) = Mcp.DarlingMcpAlertTools.RouteSealer(ring);
            var parameters = new List<NpgsqlParameter>();
            var writes = new List<(string Column, string Sealed, string Condition)>();
            var refused = new List<string>();
            var kept = new List<string>();

            string P(string? value)
            {
                parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)value ?? DBNull.Value });
                return "$" + parameters.Count.ToString(System.Globalization.CultureInfo.InvariantCulture);
            }

            string? Seal(string column, string slot, string value, string? proxy, string? boundUrl, string label)
            {
                try
                {
                    return NotificationRouteWriter.SealNewSettingsValue(slot, value, proxy, boundUrl, label, seal, refusal);
                }
                catch (NotificationRouteRefusedException)
                {
                    refused.Add(column);
                    return null;
                }
            }

            void SealUrlOrKey(string column, string proxyColumn, string slot, string? value, string? proxy, string label)
            {
                if (IsPlain(value) && Seal(column, slot, value!, proxy, null, label) is { } sealedText)
                {
                    writes.Add((column, sealedText, $"{column} = {P(value)} AND {proxyColumn} IS NOT DISTINCT FROM {P(proxy)}"));
                }
            }

            SealUrlOrKey("teams_url", "teams_proxy", "teams", v[0], v[1], "Teams webhook URL");
            SealUrlOrKey("slack_url", "slack_proxy", "slack", v[2], v[3], "Slack webhook URL");

            /* The generic URL first, then the headers bound to its text as it will be stored, the order update_notification_channels
               uses. The headers' condition carries the URL's, so the two land together or not at all. */
            var (genericUrl, genericHeaders, genericProxy) = (v[4], v[5], v[6]);
            var urlAfter = genericUrl;
            string? urlCondition = null;
            if (IsPlain(genericUrl))
            {
                if (signingSaved)
                {
                    kept.Add("generic_url");
                }
                else if (Seal("generic_url", "generic", genericUrl!, genericProxy, null, "generic webhook URL") is { } sealedUrl)
                {
                    urlCondition = $"generic_url = {P(genericUrl)} AND generic_proxy IS NOT DISTINCT FROM {P(genericProxy)} "
                        + "AND COALESCE(signing_key, '') = '' AND COALESCE(previous_signing_key, '') = ''";
                    writes.Add(("generic_url", sealedUrl, urlCondition));
                    urlAfter = sealedUrl;
                }
            }

            if (IsPlain(genericHeaders))
            {
                if (IsPlain(urlAfter))
                {
                    kept.Add("generic_headers");
                }
                else if (Seal("generic_headers", "generic_headers", genericHeaders!, genericProxy, urlAfter, "generic webhook headers") is { } sealedHeaders)
                {
                    urlCondition ??= $"generic_url IS NOT DISTINCT FROM {P(genericUrl)} AND generic_proxy IS NOT DISTINCT FROM {P(genericProxy)}";
                    writes.Add(("generic_headers", sealedHeaders, $"generic_headers = {P(genericHeaders)} AND {urlCondition}"));
                }
            }

            SealUrlOrKey("pagerduty_routing_key", "pagerduty_proxy", "pagerduty", v[7], v[8], "PagerDuty routing key");

            /* #7656: the Slack bot's tokens have no proxy column: each is sealed to its slot and the row alone, and changes only while it
               still holds what was read. */
            void SealToken(string column, string slot, string? value, string label)
            {
                if (IsPlain(value) && Seal(column, slot, value!, null, null, label) is { } sealedText)
                {
                    writes.Add((column, sealedText, $"{column} = {P(value)}"));
                }
            }

            SealToken("slack_bot_token", PasswordBinding.SlackBotTokenSlot, v[9], "Slack bot token");
            SealToken("slack_app_token", PasswordBinding.SlackAppTokenSlot, v[10], "Slack app-level token");

            if (refused.Count > 0)
            {
                _logger?.LogWarning(
                    "The notification settings hold {Columns} as plain text that a save would refuse, so it stays as it is. Enter it again in Settings to seal it.",
                    string.Join(", ", refused));
            }

            if (kept.Count > 0)
            {
                _logger?.LogWarning(
                    "The notification settings keep {Columns} as plain text: the generic webhook URL stays plain text while a signing key is saved for its text or a save would refuse it, and the headers are sealed only with a sealed URL.",
                    string.Join(", ", kept));
            }

            if (writes.Count == 0)
            {
                return;
            }

            var set = string.Join(", ", writes.Select(w => $"{w.Column} = CASE WHEN {w.Condition} THEN {P(w.Sealed)} ELSE {w.Column} END"));
            var sql = $"UPDATE config_notification SET {set} WHERE id = 1 AND ({string.Join(" OR ", writes.Select(w => "(" + w.Condition + ")"))}) "
                + $"RETURNING {string.Join(", ", writes.Select(w => w.Column))}";

            if (afterRead is not null)
            {
                await afterRead(cancellationToken);
            }

            var landed = new List<string>();
            await using (var update = new NpgsqlCommand(sql, connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds })
            {
                update.Parameters.AddRange(parameters.ToArray());
                await using var reader = await update.ExecuteReaderAsync(cancellationToken);
                if (await reader.ReadAsync(cancellationToken))
                {
                    for (var i = 0; i < writes.Count; i++)
                    {
                        if (!reader.IsDBNull(i) && string.Equals(reader.GetString(i), writes[i].Sealed, StringComparison.Ordinal))
                        {
                            landed.Add(writes[i].Column);
                        }
                    }
                }
            }

            if (landed.Count > 0)
            {
                _logger?.LogInformation("Sealed {Columns} on the notification settings, which were stored as plain text.", string.Join(", ", landed));
            }

            var changed = writes.Select(w => w.Column).Except(landed, StringComparer.Ordinal).ToList();
            if (changed.Count > 0)
            {
                _logger?.LogInformation("{Columns} on the notification settings changed while this start was sealing them; the newer save is kept.", string.Join(", ", changed));
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogWarning(
                "Could not seal the plain text webhook values on the notification settings at this start; the next start tries again: {Message}",
                ex.Message);
        }
    }

    private static async Task SeedMonitoredServersAsync(NpgsqlConnection connection, DarlingConfig config, DateTime now, CancellationToken ct)
    {
        /* Guarded by the caller's COUNT == 0 check — only reached when the registry is empty, so a later
           Viewer deletion (Stage 3) is never resurrected by a re-seed.

           #5240: this does NOT always finish before the web and MCP listeners can accept a write, so its INSERTs take
           the identity lock like every other write that gives a server an address. Program.cs registers the worker,
           the MCP host and the web host as three independent hosted services; the MCP host's supervisor starts its
           listener from the file's mcp.enabled (or the store's published toggle) without waiting for this seed
           (DarlingMcpHostService.ExecuteAsync), and a managed store's mcp credential, the only thing it does wait for,
           appears when role provisioning ends, which DarlingWorker runs BEFORE SeedIfEmptyAsync. So an add_servers
           (or a web add, then an edit of it) can land between the COUNT above and these INSERTs. The lock alone is not
           enough: a writer that finished before this transaction took it is only seen by reading the addresses again,
           so an entry whose address is already held is skipped, as the add core skips a key claimed in the meantime. */
        await using var transaction = await connection.BeginTransactionAsync(ct);

        /* Two-arg on the store connection with the transaction set on it, as the other identity writers' commands are. */
        await using (var identityLock = new NpgsqlCommand(Mcp.DarlingMcpServerAdminTools.IdentityLockSql, connection, transaction)
                     { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds })
        {
            await identityLock.ExecuteNonQueryAsync(ct);
        }

        var heldAddresses = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        await using (var existing = new NpgsqlCommand(Mcp.DarlingMcpServerAdminTools.ExistingServersSql, connection, transaction)
                     { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds })
        await using (var reader = await existing.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                heldAddresses.Add(ServerIdHelper.BuildStorageName(
                    reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1), !reader.IsDBNull(2) && reader.GetBoolean(2),
                    reader.IsDBNull(3) ? null : reader.GetString(3), reader.IsDBNull(4) ? 0 : reader.GetInt32(4)));
            }
        }

        foreach (var server in config.Servers)
        {
            /* Add also records this entry's own address, so two file entries with one address seed one row, as the
               INSERT's ON CONFLICT (server_id) did when both derived the same id. */
            if (!heldAddresses.Add(server.StorageName))
            {
                continue;
            }

            using var command = new NpgsqlCommand(@"
INSERT INTO config_monitored_servers (
    server_id, name, host, database, auth, username, encrypted_password, encrypt_mode,
    trust_server_certificate, read_only_intent, multi_subnet_failover, excluded_databases,
    monthly_cost_usd, capture_plans, alert_delivery_mode_override, engine, port, is_enabled, plan_force_bot_enabled,
    remediation_username, remediation_encrypted_password, aws_role_arn, aws_external_id,
    hypothetical_index_username, hypothetical_index_encrypted_password, query_store_replica, xe_session_databases, azure_resource_id, created_at, modified_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, NULL, $14, $16, $17, TRUE, FALSE, $18, $19, $20, $21, $22, $23, $24, $25, $26, $15, $15)
ON CONFLICT (server_id) DO NOTHING", connection, transaction) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
            /* THE ALLOCATION SITE. A darling.json entry has no StoredServerId, so this is the derivation —
               and this is where it is minted and made permanent. When new rows stop being hash-keyed
               (#2218), this is the write that changes; every READ already goes through the stored value. */
            command.Parameters.AddWithValue(server.ServerId);
            command.Parameters.AddWithValue(server.DisplayName);
            command.Parameters.AddWithValue(server.Host);
            AddNullableText(command, server.Database);
            command.Parameters.AddWithValue(server.Auth);
            AddNullableText(command, server.Username);
            /* Only the DPAPI blob is ever stored; a plaintext dev password stays in darling.json and is
               backfilled at read time (BuildServerFromRow's bootstrap merge). */
            AddNullableText(command, server.EncryptedPassword);
            command.Parameters.AddWithValue(server.EncryptMode);
            command.Parameters.AddWithValue(server.TrustServerCertificate);
            command.Parameters.AddWithValue(server.ReadOnlyIntent);
            command.Parameters.AddWithValue(server.MultiSubnetFailover);
            AddTextArray(command, server.ExcludedDatabases);
            command.Parameters.AddWithValue(server.MonthlyCostUsd);
            /* Per-server delivery override (#1236): the enum name or NULL = "inherit the global". */
            AddNullableText(command, server.AlertDeliveryModeOverride?.ToString());
            command.Parameters.AddWithValue(now);
            /* V68: the engine, persisted as the raw darling.json string rather than the parsed enum, so the
               store round-trips exactly what the operator wrote — including an alias like "aurora" — and the
               single parse in MonitoredServer.TargetEngine stays the only place that interprets it. */
            command.Parameters.AddWithValue(server.Engine);
            /* V68: the port, PostgreSQL-only (0 = the driver's default). Persisted for the same reason as the
               engine — a non-default port dropped here would connect to 5432 and fail with an error naming
               the right host. */
            command.Parameters.AddWithValue(server.Port);
            /* V113 (#2138 phase 1): the remediation credential, if darling.json carried one. Seeded for
               the same reason as the monitoring credential and NOT for the reason plan_force_bot_enabled is
               hardcoded FALSE two lines up: that is an arm STATE the registry owns after seeding, while
               this is a credential, and a container install with no viewer has no other way to supply one.
               Nullable with no default, so a darling.json without these keys seeds two NULLs and the server
               is simply unarmed. There is no plaintext fallback to merge at read time: RemediationPassword
               does not exist, deliberately. */
            AddNullableText(command, server.RemediationUsername);
            AddNullableText(command, server.RemediationEncryptedPassword);
            /* V169 (#5452): the AWS role and its external ID, trimmed with blank as NULL. Seeded for a NEW row only,
               like every other column here (ON CONFLICT DO NOTHING). An external ID with no role would break the
               table's check, so it is dropped with the role it belonged to; Validate refuses that file earlier. */
            var seedRole = AwsRoleSettings.Normalize(server.AwsRoleArn);
            AddNullableText(command, seedRole);
            AddNullableText(command, seedRole is null ? null : AwsRoleSettings.Normalize(server.AwsExternalId));
            /* V203 (#6170): the hypothetical-index login, seeded like the remediation login. NULL for every server nobody set one up on,
               and then the check is refused on it. */
            AddNullableText(command, server.HypotheticalIndexUsername);
            AddNullableText(command, server.HypotheticalIndexEncryptedPassword);
            /* V213 (#6254): the Query Store replica, trimmed with blank as NULL. NULL is every server nobody set one on: Query Store is then read
               from the server itself. A password sealed for this entry was sealed for this setting (PasswordBinding.ForServer). */
            AddNullableText(command, QueryStoreReplicaSetting.Normalize(server.QueryStoreReplica));
            /* V247 (#7639): the databases that get Extended Events sessions; an empty list is every database. */
            AddTextArray(command, server.XeSessionDatabases);
            /* V390 (#12299): the Azure resource id, trimmed with blank as NULL. Seeded for a NEW row only. NULL is every server nobody set one on. */
            AddNullableText(command, AzureResourceSettings.Normalize(server.AzureResourceId));
            await command.ExecuteNonQueryAsync(ct);
        }

        /* Ends the transaction and with it the lock; a throw above rolls back, so the registry is seeded whole or
           not at all and SeedIfEmptyAsync (which warns and carries on) re-seeds on the next start. */
        await transaction.CommitAsync(ct);
    }

    /* ---------------- read (store -> in-memory view) ---------------- */

    /// <summary>
    /// Reads every <c>config.*</c> table into an in-memory <see cref="StoreConfigView"/> the worker applies.
    /// The bootstrap <paramref name="bootstrap"/> config supplies the plaintext-dev-password backfill for
    /// SQL-auth servers whose store row carries no DPAPI blob (never persisted; matched by <c>server_id</c>).
    /// Returns null when the store is unreachable, so the caller keeps the current live config.
    /// </summary>
    public async Task<StoreConfigView?> LoadViewAsync(
        DarlingConfig bootstrap, CancellationToken cancellationToken)
    {
        if (bootstrap is null)
        {
            throw new ArgumentNullException(nameof(bootstrap));
        }

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.StoreConfig, cancellationToken);

            var (paused, capturePlans, backfillEnabled, textBudgetMb, maxSweeps, planXmlCompression, mcpEnabled, mcpPort, webEnabled, webPort, planContentRetentionDays, composeStatementTimeoutSeconds, queryStoreFetchTopN, queryTextTrigramIndexStoreValue, queryStoreTextTrigramIndexStoreValue, configVersion) = await ReadServiceRowAsync(connection, cancellationToken);
            var (alerts, analysis) = await ReadAlertSettingsAsync(connection, cancellationToken);

            /* #3712: analysis.uncorroboratedRoute is the FILE half of a two-source knob whose STORE half
               (config_alert_settings.analysis_uncorroborated_route, V137) ReadAlertSettingsAsync has just read
               into analysis.StoreUncorroboratedRoute. The file half lives inside the AnalysisConfig section that
               ApplyToConfig swaps WHOLESALE, so the fresh store-built section would drop it on the first reload;
               it is carried across from the held config, which is darling.json's value on the first load and
               the previous carry on every later one -- the BuildServerFromRow shape (a file-only value
               backfilled from bootstrap onto a store-built object). The carry SURVIVED the column on purpose:
               the precedence is store non-NULL wins over file, and "over file" needs the file's value to still
               exist when the store column is NULL -- including the moment an operator clears it back to NULL
               to hand the decision back to the file. DarlingAlertSettings.ResolveUncorroboratedRoute reads the
               pair. */
            analysis.UncorroboratedRoute = bootstrap.Analysis.UncorroboratedRoute;

            /* The one reading the resolver cannot report itself: a store value that is neither 'digest' nor
               'page'. The V137 CHECK makes that a write error at the store, so on a healthy store this never
               fires; on a store whose CHECK was dropped by hand it is the difference between "the operator's
               PAGE silently became the file's digest" and a warning naming the value. Logged here rather than
               in the resolver because this is the one caller with a logger, and once per reload rather than
               per evaluation because reloads happen only on a config_version bump. The value is left as read
               (the resolver ignores it) so get_alert_settings, which reads the row directly, reports the same
               fall-through this process applied. */
            var resolved = DarlingAlertSettings.ResolveUncorroboratedRoute(analysis.StoreUncorroboratedRoute, analysis.UncorroboratedRoute);
            if (resolved.StoreValueIgnored)
            {
                _logger?.LogWarning(
                    "config_alert_settings.analysis_uncorroborated_route holds '{StoreValue}', which is neither 'digest' nor 'page' (the V137 CHECK should have refused it) — ignoring it; the {Source} route '{Route}' governs uncorroborated findings until the column is set to a valid route or cleared to NULL",
                    analysis.StoreUncorroboratedRoute, resolved.Source, resolved.RouteText);
            }

            /* The notification row is the ONLY read here that touches secret columns — the SMTP password and
               username, and the Teams/Slack/generic/PagerDuty bearer URLs. DarlingManagedRoles deliberately
               revokes table-wide SELECT on config_notification from BOTH viewer and mcp and re-grants only
               the non-secret columns, so a caller connecting as one of those roles and asking for the full
               row gets 42501 for the whole table — and because every section here shares one try/catch, one
               denied column would cost the WHOLE view (that is how #2293 lost the MCP host its registry).
               That is precisely why no restricted-role caller reads this view any more: the MCP host used to
               (skipping this row via an includeNotification parameter, #2293) until #2298 removed its config
               read entirely — the worker publishes the server registry to it instead. Every remaining caller
               is the worker or a test on the privileged connection, so the row is read unconditionally and
               the skip parameter is gone with its last caller. */
            var (smtp, webhooks) = await ReadNotificationAsync(connection, cancellationToken);

            /* #5366: the pins taken at upgrade for the old-format passwords, read once for the SMTP slot and every server. */
            var pins = await ReadLegacyPinsAsync(connection, cancellationToken);
            /* #5456, #9749: read once, so the resolver's refusal and the re-enter line below say the same thing about the pin step. */
            var waiting = LegacyPinsWaiting?.Invoke() == true;
            smtp.SecretPin = pins.GetValueOrDefault((0, "smtp"));
            smtp.SecretPinWaiting = waiting;
            MarkSmtpTheFileDeclares(smtp, bootstrap);

            /* #3598 (V131): the routes layered over that row, read on the same privileged connection for the
               same reason — four of its five destination columns are the same bearer secrets. Zero rows is the
               ordinary state and resolves to the parent row exactly. */
            var routes = await ReadNotificationRoutesAsync(connection, _logger, cancellationToken);

            var servers = await ReadMonitoredServersAsync(connection, bootstrap, cancellationToken, pins, pinsWaiting: waiting);

            /* #6583: a SQL Server registry row that holds a port, which is ignored. Once per change in the warnings, not once per reload. */
            var portWarnings = SqlServerPortAdvice.Warnings(servers);
            var portWarningKey = string.Join('\n', portWarnings);
            if (portWarningKey != _lastPortWarningsLogged)
            {
                foreach (var warning in portWarnings)
                {
                    _logger?.LogWarning("{Warning}", warning);
                }

                _lastPortWarningsLogged = portWarningKey;
            }

            /* Once per change, not once per reload: the count is the same on every reload until someone enters a password.
               #5456: while the one-time pin step is waiting to run, the same count is a different message (do not enter
               them again yet), so the line is repeated once when that changes. */
            var enterAgain = CountPasswordsToEnterAgain(servers, smtp, LegacyDpapi.Current);
            if ((enterAgain, waiting) != _lastReenterLogged)
            {
                var line = ReenterLine(enterAgain, waiting);
                if (line is not null)
                {
                    _logger?.LogWarning("{ReenterLine}", line);
                }
            }

            _lastReenterLogged = (enterAgain, waiting);
            var schedules = await ReadScheduleOverridesAsync(connection, _logger, cancellationToken);

            /* #4938: ResolveSchedule drops a run time that cannot apply, and it runs every sweep, so it stays pure and
               silent. The one warning is raised here instead: once per load of the schedules, which happens only on a
               config_version bump (the V137 uncorroborated-route warning above is the same shape). */
            LogDroppedRunTimes(_logger, servers, schedules);

            /* Recovery is reported once, and only if something was actually reported broken — otherwise
               every ordinary reload would announce that the store is reachable. */
            if (_viewReadFailureStreak > 0)
            {
                _logger?.LogInformation(
                    "Config store readable again after {Attempts} failed attempt(s) — applying the pending control-plane reload",
                    _viewReadFailureStreak);

                _viewReadFailureStreak = 0;
            }

            return new StoreConfigView
            {
                ConfigVersion = configVersion,
                Paused = paused,
                CapturePlans = capturePlans,
                QueryStoreBackfillEnabled = backfillEnabled,
                QueryStoreTextBudgetMb = textBudgetMb,
                PlanContentRetentionDays = planContentRetentionDays,
                ComposeStatementTimeoutSeconds = composeStatementTimeoutSeconds,
                QueryStoreFetchTopN = queryStoreFetchTopN,
                QueryTextTrigramIndexStoreValue = queryTextTrigramIndexStoreValue,
                QueryStoreTextTrigramIndexStoreValue = queryStoreTextTrigramIndexStoreValue,
                MaxConcurrentSweeps = maxSweeps,
                PlanXmlCompression = planXmlCompression,
                McpEnabled = mcpEnabled,
                McpPort = mcpPort,
                WebEnabled = webEnabled,
                WebPort = webPort,
                Alerts = alerts,
                Analysis = analysis,
                Smtp = smtp,
                Webhooks = webhooks,
                NotificationRoutes = routes,
                EnabledServers = servers,
                ScheduleOverrides = schedules,
            };
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* First failure of a streak is the WARNING; the rest are Debug. The count rides the message so
               the one line an operator sees still says how long it has been going. */
            if (++_viewReadFailureStreak == 1)
            {
                _logger?.LogWarning(
                    "Could not read the config store — keeping the current live config, and the control-plane reload will retry on each sweep tick until it succeeds: {Message}",
                    ex.Message);
            }
            else
            {
                _logger?.LogDebug(
                    "Could not read the config store ({Attempts} consecutive attempts) — keeping the current live config: {Message}",
                    _viewReadFailureStreak, ex.Message);
            }

            return null;
        }
    }

    /// <summary>The V59 collector-memory knob clamps (#2164/#2170) — a bad stored value degrades to a sane
    /// one rather than failing the config load, matching the alert knobs' posture.</summary>
    internal const int MinTextBudgetMb = PerformanceMonitor.Darling.Storage.ServiceFlagLimits.TextBudgetMbMin;
    internal const int MaxTextBudgetMb = PerformanceMonitor.Darling.Storage.ServiceFlagLimits.TextBudgetMbMax;
    internal const int MinConcurrentSweeps = PerformanceMonitor.Darling.Storage.ServiceFlagLimits.ConcurrentSweepsMin;
    internal const int MaxConcurrentSweepsLimit = PerformanceMonitor.Darling.Storage.ServiceFlagLimits.ConcurrentSweepsMax;

    internal static int ClampTextBudgetMb(int value) => Math.Clamp(value, MinTextBudgetMb, MaxTextBudgetMb);

    internal static int ClampConcurrentSweeps(int value) => Math.Clamp(value, MinConcurrentSweeps, MaxConcurrentSweepsLimit);

    /// <summary>The #2862 procedure_stats plan-capture cadence clamp. The FLOOR is 1, not 2, and that is
    /// deliberate: 1 means capture on every cycle, which is byte-identical to the pre-#2862 collector, so
    /// the knob is fully reversible without a code change. 0 and negatives degrade to 1 (capture always)
    /// rather than to the default, because a nonsense value must not silently START skipping plans. The
    /// ceiling of 60 bounds worst-case plan staleness at sixty cycles.</summary>
    internal const int MinProcedureStatsPlanCycleInterval = 1;
    internal const int MaxProcedureStatsPlanCycleInterval = 60;

    internal static int ClampProcedureStatsPlanCycleInterval(int value) =>
        Math.Clamp(value, MinProcedureStatsPlanCycleInterval, MaxProcedureStatsPlanCycleInterval);

    /// <summary>
    /// The #8146 <c>xeRingBufferMaxEvents</c> setting, clamped to [1000, 10000] (unset is 1000). A given value that is not
    /// used as written is logged once, naming the key, the value given and the value used, because the file is read once
    /// at start and nobody would otherwise learn the setting was not honoured.
    /// </summary>
    internal static int ClampXeRingBufferMaxEvents(long? configured, ILogger? logger)
    {
        var used = RingBufferTarget.Clamp(configured);
        if (configured is { } given && given != used)
        {
            logger?.LogWarning(
                "darling.json xeRingBufferMaxEvents is {Given}, outside {Min} to {Max}; using {Used}",
                given, RingBufferTarget.MinMaxEvents, RingBufferTarget.MaxMaxEvents, used);
        }

        return used;
    }

    /// <summary>The V75 plan-content horizon clamps (#2316) — 0 (and any negative) means DISABLED
    /// (the fact-coupled dimension horizon stands alone); an enabled value clamps to [7,365], because a
    /// sub-week horizon would age plan XML out from under the viewer's default history windows.</summary>
    internal const int MinPlanContentRetentionDays = PerformanceMonitor.Darling.Storage.ServiceFlagLimits.PlanContentRetentionDaysMin;
    internal const int MaxPlanContentRetentionDays = PerformanceMonitor.Darling.Storage.ServiceFlagLimits.PlanContentRetentionDaysMax;

    internal static int ClampPlanContentRetentionDays(int value) =>
        PerformanceMonitor.Darling.Storage.ServiceFlagLimits.ClampPlanContentRetentionDays(value);

    /* #2357: the compose statement_timeout bounds WORK -- a LIMIT bounds output, a group-by scans and sorts
       before it -- so it is clamped rather than trusted. A floor of 5s keeps the backstop meaningful; a
       ceiling of 600s keeps a hand-edited absurdity from turning "hard backstop" into "no backstop". */
    /// <summary>
    /// #6211: the Query Store fetch top-N, clamped on read like its siblings. Zero or less is the documented "fetch every new plan" value and is
    /// kept as 0; anything above <see cref="QueryStoreFetchSelection.MaxTopN"/> reads as that ceiling.
    /// </summary>
    internal static int ClampQueryStoreFetchTopN(int value) =>
        value <= 0 ? 0 : Math.Min(value, QueryStoreFetchSelection.MaxTopN);

    internal const int MinComposeStatementTimeoutSeconds = PerformanceMonitor.Darling.Storage.ServiceFlagLimits.ComposeStatementTimeoutSecondsMin;
    internal const int MaxComposeStatementTimeoutSeconds = PerformanceMonitor.Darling.Storage.ServiceFlagLimits.ComposeStatementTimeoutSecondsMax;

    internal static int ClampComposeStatementTimeoutSeconds(int value) =>
        PerformanceMonitor.Darling.Storage.ServiceFlagLimits.ClampComposeStatementTimeoutSeconds(value);

    /// <summary>#2171: unknown values normalize to 'gzip' (fail to the shipped default) so a hand-edited
    /// row cannot switch the writer into an undefined mode; the V62 CHECK constraint enforces the same
    /// set DB-side, and this guard covers pre-constraint rows and direct writes with the constraint
    /// dropped.</summary>
    internal static string NormalizePlanXmlCompression(string? value) =>
        string.Equals(value?.Trim(), "none", StringComparison.OrdinalIgnoreCase) ? "none" : "gzip";

    private static async Task<(bool Paused, bool CapturePlans, bool QueryStoreBackfillEnabled, int QueryStoreTextBudgetMb, int MaxConcurrentSweeps, string PlanXmlCompression, bool McpEnabled, int McpPort, bool WebEnabled, int WebPort, int PlanContentRetentionDays, int ComposeStatementTimeoutSeconds, int QueryStoreFetchTopN, bool? QueryTextTrigramIndexStoreValue, bool? QueryStoreTextTrigramIndexStoreValue, long ConfigVersion)>
        ReadServiceRowAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(
            "SELECT paused, capture_plans, query_store_backfill_enabled, query_store_text_budget_mb, max_concurrent_sweeps, plan_xml_compression, mcp_enabled, mcp_port, web_enabled, web_port, plan_content_retention_days, compose_statement_timeout_seconds, query_store_fetch_top_n, query_text_trigram_index_enabled, query_store_text_trigram_index_enabled, config_version FROM config_service WHERE id = 1", connection) { CommandTimeout = ServiceCommandDeadlines.SerialLoopSeconds };
        using var reader = await command.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
        {
            /* Row missing (unseeded) — treat as defaults; capture and backfill stay on, the memory
               knobs reproduce the pre-V59 compile-time constants (64 MB budget, 4-wide sweep), and
               plan content keeps the V75 default 21-day horizon. The trigram index options (V274) read NULL: darling.json governs. */
            return (false, true, true, 64, 4, "gzip", false, 5152, false, 5153, 21, 15, QueryStoreFetchSelection.DefaultTopN, null, null, 0);
        }

        return (reader.GetBoolean(0), reader.GetBoolean(1), reader.GetBoolean(2),
            ClampTextBudgetMb(reader.GetInt32(3)), ClampConcurrentSweeps(reader.GetInt32(4)),
            NormalizePlanXmlCompression(reader.GetString(5)),
            reader.GetBoolean(6), reader.GetInt32(7),
            reader.GetBoolean(8), reader.GetInt32(9),
            ClampPlanContentRetentionDays(reader.GetInt32(10)),
            ClampComposeStatementTimeoutSeconds(reader.GetInt32(11)), ClampQueryStoreFetchTopN(reader.GetInt32(12)),
            reader.IsDBNull(13) ? null : reader.GetBoolean(13), reader.IsDBNull(14) ? null : reader.GetBoolean(14), reader.GetInt64(15));
    }

    private static async Task<(AlertsConfig Alerts, AnalysisConfig Analysis)> ReadAlertSettingsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
SELECT enabled, cpu_enabled, cpu_threshold_percent, cpu_mode, blocking_enabled, blocking_count_threshold,
       deadlock_enabled, deadlock_count_threshold, poison_wait_enabled, poison_wait_threshold_ms,
       long_running_query_enabled, long_running_query_threshold_minutes, tempdb_space_enabled,
       tempdb_space_threshold_percent, low_disk_enabled, low_disk_threshold_percent, low_disk_threshold_gb,
       long_running_job_enabled, long_running_job_multiplier, failed_job_enabled, failed_job_lookback_minutes,
       cooldown_minutes, excluded_databases, analysis_enabled, analysis_interval_minutes,
       analysis_notifications_enabled, analysis_notify_severity, delivery_mode, per_event_max,
       long_running_query_max_results, long_running_query_exclude_sp_server_diagnostics,
       long_running_query_exclude_wait_for, long_running_query_exclude_backups,
       long_running_query_exclude_misc_waits, long_running_query_exclude_cdc, notify_connection_changes,
       notify_connection_down_at_startup, connection_refire_minutes,
       notify_ag_health, ag_lag_alert_seconds, ag_redo_queue_alert_kb,
       ag_disconnect_refire_minutes, blocking_wait_seconds_threshold, pvs_enabled, pvs_threshold_percent,
       pvs_floor_gb, database_state_enabled,
       self_disk_free_warn_percent, collection_stale_minutes, collection_failure_threshold,
       disk_critical_free_percent, disk_critical_free_gb, analysis_notify_cooldown_minutes,
       store_job_cadence_warn_percent,
       file_growth_enabled, file_growth_rise_mb, file_growth_volume_percent, file_growth_lookback_minutes,
       retention_hold_warn_ratio, retention_hold_critical_ratio,
       deadlock_warn_per_hour, deadlock_critical_per_hour,
       pg_deadlock_count_threshold, pg_blocking_count_threshold,
       fleet_sweep_enabled, fleet_sweep_interval_minutes,
       self_disk_free_warn_gb,
       long_running_query_excluded_program_name_prefixes, long_running_query_excluded_logins,
       analysis_uncorroborated_route,
       runnable_queue_enabled, runnable_queue_warning_per_scheduler, runnable_queue_critical_per_scheduler,
       client_timeouts_enabled, client_timeouts_warning_per_minute, client_timeouts_critical_per_minute,
       excluded_volumes,
       client_timeouts_warning_multiple, client_timeouts_critical_multiple,
       agent_alert_gaps_enabled, backup_overdue_enabled, log_backup_overdue_enabled, checkdb_overdue_enabled,
       identity_capacity_enabled, identity_capacity_warning_percent, identity_capacity_critical_percent,
       blocking_warn_per_hour, blocking_critical_per_hour, blocking_warn_wait_seconds, blocking_critical_wait_seconds,
       blocking_warn_snapshot_wait_seconds, blocking_critical_snapshot_wait_seconds,
       daily_report_enabled, daily_report_send_at, daily_report_time_zone, daily_report_title,
       backup_overdue_threshold_hours, log_backup_overdue_threshold_minutes, checkdb_overdue_threshold_hours,
       tempdb_log_space_enabled, tempdb_log_space_threshold_percent,
       tempdb_growth_fit_enabled,
       instance_restarted_enabled, memory_dumps_enabled,
       self_store_growth_enabled, self_store_growth_floor_gb, self_store_growth_object_floor_gb,
       severe_error_enabled,
       wait_pileup_enabled, wait_pileup_warning_requests, wait_pileup_critical_requests, wait_pileup_window_minutes,
       long_running_job_max_minutes,
       report_failure_enabled, report_failure_lookback_minutes
FROM config_alert_settings WHERE id = 1", connection) { CommandTimeout = ServiceCommandDeadlines.SerialLoopSeconds };
        using var reader = await command.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
        {
            return (new AlertsConfig(), new AnalysisConfig());
        }

        var alerts = new AlertsConfig
        {
            Enabled = reader.GetBoolean(0),
            CpuEnabled = reader.GetBoolean(1),
            CpuThresholdPercent = reader.GetInt32(2),
            CpuMode = reader.GetString(3),
            BlockingEnabled = reader.GetBoolean(4),
            BlockingCountThreshold = reader.GetInt32(5),
            DeadlockEnabled = reader.GetBoolean(6),
            DeadlockCountThreshold = reader.GetInt32(7),
            PoisonWaitEnabled = reader.GetBoolean(8),
            PoisonWaitThresholdMs = reader.GetInt32(9),
            LongRunningQueryEnabled = reader.GetBoolean(10),
            LongRunningQueryThresholdMinutes = reader.GetInt32(11),
            TempDbSpaceEnabled = reader.GetBoolean(12),
            TempDbSpaceThresholdPercent = reader.GetInt32(13),
            LowDiskEnabled = reader.GetBoolean(14),
            LowDiskThresholdPercent = reader.GetInt32(15),
            LowDiskThresholdGb = reader.GetInt32(16),
            LongRunningJobEnabled = reader.GetBoolean(17),
            LongRunningJobMultiplier = reader.GetInt32(18),
            FailedJobEnabled = reader.GetBoolean(19),
            FailedJobLookbackMinutes = reader.GetInt32(20),
            CooldownMinutes = reader.GetInt32(21),
            ExcludedDatabases = ReadTextArray(reader, 22),
            /* delivery_mode/per_event_max appended (V18) so ordinals 0–26 stay pinned; a store row from before
               V18 can't reach here (the column is NOT NULL DEFAULT), but ParseDeliveryMode fails safe to Summary. */
            DeliveryMode = ParseDeliveryMode(reader.IsDBNull(27) ? null : reader.GetString(27)),
            PerEventMax = reader.GetInt32(28),
            /* long-running-query read shape appended (V20) at ordinals 29–34; NOT NULL DEFAULT so a pre-V20
               store row can't reach here without the columns present. */
            LongRunningQueryMaxResults = reader.GetInt32(29),
            LongRunningQueryExcludeSpServerDiagnostics = reader.GetBoolean(30),
            LongRunningQueryExcludeWaitFor = reader.GetBoolean(31),
            LongRunningQueryExcludeBackups = reader.GetBoolean(32),
            LongRunningQueryExcludeMiscWaits = reader.GetBoolean(33),
            LongRunningQueryExcludeCdc = reader.GetBoolean(34),
            /* connection-change notify gate appended (V20) at ordinal 35. */
            NotifyConnectionChanges = reader.GetBoolean(35),
            /* #1659 opt-ins appended (V33) at ordinals 36–37; NOT NULL DEFAULT so a pre-V33 row can't
               reach here without the columns present. */
            NotifyConnectionDownAtStartup = reader.GetBoolean(36),
            ConnectionRefireMinutes = reader.GetInt32(37),
            /* #991 AG knobs appended (V35) at ordinals 38–40; NOT NULL DEFAULT so a pre-V35 row can't reach
               here without the columns present. */
            NotifyAgHealth = reader.GetBoolean(38),
            AgLagAlertSeconds = reader.GetInt32(39),
            AgRedoQueueAlertKb = reader.GetInt64(40),
            /* #1696 AG disconnect re-fire appended (V37) at ordinal 41. */
            AgDisconnectRefireMinutes = reader.GetInt32(41),
            /* #1839 total-blocked-wait gate appended (V40) at ordinal 42. This read is what makes the
               setting REACHABLE at all: ApplyToConfig replaces config.Alerts wholesale with what the
               store returned, so a column missing here would reset the knob to 0 on every worker start
               and the alert could never fire, whatever darling.json said. */
            BlockingWaitSecondsThreshold = reader.GetInt32(42),
            /* #1984 PVS-pressure knobs appended (V48) at ordinals 43–45; NOT NULL DEFAULT so a pre-V48
               row can't reach here without the columns present. Same reachability rule as V40's note:
               ApplyToConfig replaces config.Alerts wholesale, so a column missing here would silently
               reset the knob on every worker start. */
            PvsEnabled = reader.GetBoolean(43),
            PvsThresholdPercent = reader.GetInt32(44),
            PvsFloorGb = reader.GetInt32(45),
            /* database-state alert master switch appended (V49) at ordinal 46; NOT NULL DEFAULT true so a
               pre-V49 row can't reach here without the column present. */
            DatabaseStateEnabled = reader.GetBoolean(46),
            /* #2107 threshold knobs appended (V55) at ordinals 47–52; NOT NULL DEFAULTs are the
               constants they replace, so a pre-V55 row can't reach here without the columns present
               and the wholesale ApplyToConfig replacement never resets a knob. */
            SelfDiskFreeWarnPercent = reader.GetInt32(47),
            CollectionStaleMinutes = reader.GetInt32(48),
            CollectionFailureThreshold = reader.GetInt32(49),
            DiskCriticalFreePercent = reader.GetInt32(50),
            DiskCriticalFreeGb = reader.GetInt32(51),
            AnalysisNotifyCooldownMinutes = reader.GetInt32(52),
            /* #2136 cadence-warn knob appended (V57) at ordinal 53; NOT NULL DEFAULT 25, and the same
               reachability rule as every appended knob above: ApplyToConfig replaces config.Alerts
               wholesale, so a column missing here would silently reset the knob on every worker start. */
            StoreJobCadenceWarnPercent = reader.GetInt32(53),

            /* #2349 file-growth knobs appended (V79) at ordinals 54-57, with the same reachability rule as
               every appended knob above: ApplyToConfig replaces config.Alerts wholesale, so a column read
               here but not selected -- or selected but not read -- silently resets the knob on every worker
               start rather than failing. */
            FileGrowthEnabled = reader.GetBoolean(54),
            FileGrowthRiseMb = reader.GetInt32(55),
            FileGrowthVolumePercent = reader.GetInt32(56),
            FileGrowthLookbackMinutes = reader.GetInt32(57),

            /* #3297 Retention Held tiers appended (V119) at ordinals 58-59, double precision like
               analysis_notify_severity. Same reachability rule as every appended knob above: ApplyToConfig
               replaces config.Alerts wholesale, so a column selected but not read here -- or read but not
               selected -- would silently reset the tier to the shipped default on every worker start, which
               is precisely the "the setting did not stick" reading this issue exists to remove. */
            RetentionHoldWarnRatio = reader.GetDouble(58),
            RetentionHoldCriticalRatio = reader.GetDouble(59),

            /* #3368 deadlock-rate band tiers appended (V120) at ordinals 60-61, double precision like the
               pair above. Same reachability rule as every appended knob: ApplyToConfig replaces
               config.Alerts wholesale, so a column selected but not read here -- or read but not selected --
               would silently reset the tier to the shipped default on every worker start. */
            DeadlockWarnPerHour = reader.GetDouble(60),
            DeadlockCriticalPerHour = reader.GetDouble(61),

            /* #3444 PostgreSQL count knobs appended (V122) at ordinals 62-63, integer like their SQL
               Server twins rather than the double the two pairs above use. Same reachability rule as
               every appended knob: ApplyToConfig replaces config.Alerts wholesale, so a column selected
               but not read here -- or read but not selected -- would silently reset the threshold to the
               shipped default on every worker start. */
            PgDeadlockCountThreshold = reader.GetInt32(62),
            PgBlockingCountThreshold = reader.GetInt32(63),

            /* #3466 fleet-sweep cadence knobs appended (V124) at ordinals 64-65. Same reachability rule
               as every appended knob: ApplyToConfig replaces config.Alerts wholesale, so a column selected
               but not read here -- or read but not selected -- would silently reset the knob to the shipped
               default on every worker start. */
            FleetSweepEnabled = reader.GetBoolean(64),
            FleetSweepIntervalMinutes = reader.GetInt32(65),

            /* #3528 store-disk-warn GB floor appended (V126) at ordinal 66. Same reachability rule as
               every appended knob: ApplyToConfig replaces config.Alerts wholesale, so a column selected
               but not read here -- or read but not selected -- would silently reset the floor to the
               shipped default on every worker start. */
            SelfDiskFreeWarnGb = reader.GetInt32(66),

            /* #3653 (A5, Q5) Long-Running Query opt-out lists appended at ordinals 67-68 (V135), text[] NOT
               NULL, DEFAULT the two seeded lists (NOT '{}' like excluded_databases: the seeds are what a row
               that never held the key should read as, and an operator's cleared list is stored as an explicit
               '{}', which is honoured). Same reachability rule as every appended knob: ApplyToConfig
               replaces config.Alerts wholesale, so a column selected but not read here -- or read but not
               selected -- would silently reset the knob on every worker start, and the sessions an
               operator excluded would page again while get_alert_settings still showed the list. */
            LongRunningQueryExcludedProgramNamePrefixes = ReadTextArray(reader, 67),
            LongRunningQueryExcludedLogins = ReadTextArray(reader, 68),
            /* #5641 (V177): the Runnable Queue switch and its two bars, appended after the route knob at ordinals 70-72.
               Same reachability rule as every appended knob: ApplyToConfig replaces config.Alerts wholesale, so a column
               selected but not read here -- or read but not selected -- would reset the knob on every worker start. */
            RunnableQueueEnabled = reader.GetBoolean(70),
            RunnableQueueWarningPerScheduler = reader.GetInt32(71),
            RunnableQueueCriticalPerScheduler = reader.GetInt32(72),
            /* #5640 (V179): the Client Timeouts switch and its two bars, appended after the Runnable Queue pair at ordinals
               73-75. Same reachability rule as every appended knob: ApplyToConfig replaces config.Alerts wholesale, so a
               column selected but not read here -- or read but not selected -- would reset the knob on every worker start. */
            ClientTimeoutsEnabled = reader.GetBoolean(73),
            ClientTimeoutsWarningPerMinute = reader.GetInt32(74),
            ClientTimeoutsCriticalPerMinute = reader.GetInt32(75),
            /* #6098 (V200): the Volume Free Space alert's excluded mount points, appended last at ordinal 76. Same
               reachability rule as every appended knob: ApplyToConfig replaces config.Alerts wholesale, so a column
               selected but not read here -- or read but not selected -- would reset the list on every worker start
               and a volume an operator excluded would page again while get_alert_settings still showed it. */
            ExcludedVolumes = ReadTextArray(reader, 76),
            /* #5736 (V211): the relative Client Timeouts bars' multiples, appended at 77-78 (same reachability rule as every appended knob). */
            ClientTimeoutsWarningMultiple = reader.GetInt32(77),
            ClientTimeoutsCriticalMultiple = reader.GetInt32(78),
            /* #6874 (V222): the Agent Alert Gaps switch at 79 (same reachability rule as every appended knob). */
            AgentAlertGapsEnabled = reader.GetBoolean(79),
            /* #6873 (V223): the three database protection alert switches at 80-82 (same reachability rule as every appended knob). */
            BackupOverdueEnabled = reader.GetBoolean(80),
            LogBackupOverdueEnabled = reader.GetBoolean(81),
            CheckDbOverdueEnabled = reader.GetBoolean(82),
            /* #6875 (V224): the Identity Capacity switch and its two bars at 83-85 (same reachability rule as every appended knob). */
            IdentityCapacityEnabled = reader.GetBoolean(83),
            IdentityCapacityWarningPercent = reader.GetInt32(84),
            IdentityCapacityCriticalPercent = reader.GetInt32(85),
            /* #6927 (V228): the four blocking band tiers at 86-89 (same reachability rule as every appended knob). */
            BlockingWarnPerHour = reader.GetDouble(86),
            BlockingCriticalPerHour = reader.GetDouble(87),
            BlockingWarnWaitSeconds = reader.GetDouble(88),
            BlockingCriticalWaitSeconds = reader.GetDouble(89),
            /* #7028 (V230): the two blocking band snapshot wait tiers at 90-91. */
            BlockingWarnSnapshotWaitSeconds = reader.GetDouble(90),
            BlockingCriticalSnapshotWaitSeconds = reader.GetDouble(91),
            /* #7041 (V232): the Daily Health Report switch, send time, zone and title at 92-95 (same reachability rule as every appended knob). The time arrives as a TimeSpan and is carried as "HH:mm". */
            DailyReportEnabled = reader.GetBoolean(92),
            DailyReportSendAt = Reports.DailyHealthReportSettings.FormatSendAt(TimeOnly.FromTimeSpan(reader.GetTimeSpan(93))),
            DailyReportTimeZone = reader.IsDBNull(94) ? null : reader.GetString(94),
            DailyReportTitle = reader.IsDBNull(95) ? null : reader.GetString(95),
            BackupOverdueThresholdHours = reader.GetInt32(96),
            LogBackupOverdueThresholdMinutes = reader.GetInt32(97),
            CheckDbOverdueThresholdHours = reader.GetInt32(98),
            /* #8881 (V269): the TempDB Log Space switch and bar at 99-100. */
            TempDbLogSpaceEnabled = reader.GetBoolean(99),
            TempDbLogSpaceThresholdPercent = reader.GetInt32(100),
            /* #8882 (V270): the TempDB Growth Fit switch at 101 (same reachability rule as every appended knob: ApplyToConfig replaces config.Alerts wholesale, so a column selected but not read here would reset the switch to on at every worker start). */
            TempDbGrowthFitEnabled = reader.GetBoolean(101),
            /* #8884 (V271): the Instance Restarted and Memory Dumps switches at 102-103. */
            InstanceRestartedEnabled = reader.GetBoolean(102),
            MemoryDumpsEnabled = reader.GetBoolean(103),
            /* #9000 (V276): the Store Growth switch and its two floors at 104-106. */
            SelfStoreGrowthEnabled = reader.GetBoolean(104),
            SelfStoreGrowthFloorGb = reader.GetInt32(105),
            SelfStoreGrowthObjectFloorGb = reader.GetInt32(106),
            /* #8890: the Severe Error switch at 107. */
            SevereErrorEnabled = reader.GetBoolean(107),
            /* #10153 (V342): the Wait Pile-up switch, its two bars and its window at 108-111. */
            WaitPileupEnabled = reader.GetBoolean(108),
            WaitPileupWarningRequests = reader.GetInt32(109),
            WaitPileupCriticalRequests = reader.GetInt32(110),
            WaitPileupWindowMinutes = reader.GetInt32(111),
            LongRunningJobMaxMinutes = reader.GetInt32(112),
            /* #1119 (V363): the Report Failure switch and its lookback at 113-114. */
            ReportFailureEnabled = reader.GetBoolean(113),
            ReportFailureLookbackMinutes = reader.GetInt32(114),
        };
        var analysis = new AnalysisConfig
        {
            Enabled = reader.GetBoolean(23),
            IntervalMinutes = reader.GetInt32(24),
            NotificationsEnabled = reader.GetBoolean(25),
            NotifySeverity = reader.GetDouble(26),

            /* #3712 (V137): the route knob's STORE half appended at ordinal 69 -- nullable text under a CHECK, no
               DEFAULT, and NULL is a value ("not set in the store; darling.json's analysis.uncorroboratedRoute
               governs"), so the DBNull arm is the EXPECTED reading on every store the morning after the upgrade
               and on every fresh seed, not a mid-migration guard. Read into its own member, never folded into
               UncorroboratedRoute (the file half, which LoadViewAsync carries across the swap): the resolver on
               DarlingAlertSettings needs both to say which one decided, and an operator clearing the column
               back to NULL needs the file's value still to be there. Same reachability rule as every appended
               knob: ApplyToConfig replaces config.Analysis wholesale, so a column selected but not read here --
               or read but not selected -- would silently reset the store half to NULL on every worker start,
               and a route an operator set to PAGE in the Viewer would read as the file's digest while
               get_alert_settings (which reads the row directly) still showed page. */
            StoreUncorroboratedRoute = reader.IsDBNull(69) ? null : reader.GetString(69),
        };
        return (alerts, analysis);
    }

    /// <summary>
    /// How far the database's clock is ahead of this machine's, read once (#5998). The previous signing key's window end is written
    /// on the database's clock, so the send compares it on that clock: the reader adds this to its own now. The read is timed around
    /// its own round trip, so the midpoint is the instant the database answered.
    /// </summary>
    internal static async Task<TimeSpan> ReadDatabaseClockAheadAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var before = DateTime.UtcNow;
        using var command = new NpgsqlCommand("SELECT now()", connection) { CommandTimeout = ServiceCommandDeadlines.SerialLoopSeconds };
        var databaseNow = (DateTime)(await command.ExecuteScalarAsync(ct))!;
        var after = DateTime.UtcNow;
        return databaseNow.ToUniversalTime() - (before + (after - before) / 2);
    }

    private static async Task<(SmtpConfig Smtp, WebhooksConfig Webhooks)> ReadNotificationAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var clockAhead = await ReadDatabaseClockAheadAsync(connection, ct);
        using var command = new NpgsqlCommand(@"
SELECT smtp_host, smtp_port, smtp_use_ssl, smtp_username, smtp_encrypted_password, smtp_from_address,
       smtp_recipients, email_cooldown_minutes, teams_url, teams_proxy, slack_url, slack_proxy,
       generic_url, generic_headers, generic_body_template, generic_proxy,
       pagerduty_routing_key, pagerduty_use_eu_region, pagerduty_proxy, pagerduty_auto_resolve,
       slack_send_resolutions, teams_send_resolutions, generic_send_resolutions, email_send_resolutions,
       signing_key, previous_signing_key, previous_signing_key_until, slack_bot_token, slack_app_token
FROM config_notification WHERE id = 1", connection) { CommandTimeout = ServiceCommandDeadlines.SerialLoopSeconds };
        using var reader = await command.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
        {
            return (new SmtpConfig(), new WebhooksConfig());
        }

        var smtp = new SmtpConfig
        {
            Host = reader.GetString(0),
            Port = reader.GetInt32(1),
            UseSsl = reader.GetBoolean(2),
            Username = reader.IsDBNull(3) ? null : reader.GetString(3),
            EncryptedPassword = reader.IsDBNull(4) ? null : reader.GetString(4),
            From = reader.GetString(5),
            To = reader.GetString(6),
            EmailCooldownMinutes = reader.GetInt32(7),
            /* V187 (#5825): appended after V166's column, like it. */
            SendResolutions = reader.GetBoolean(23),
        };
        var webhooks = new WebhooksConfig
        {
            TeamsUrl = reader.GetString(8),
            TeamsProxy = reader.GetString(9),
            SlackUrl = reader.GetString(10),
            SlackProxy = reader.GetString(11),
            GenericUrl = reader.GetString(12),
            GenericHeaders = reader.GetString(13),
            GenericBodyTemplate = reader.GetString(14),
            GenericProxy = reader.GetString(15),
            PagerDutyRoutingKey = reader.GetString(16),
            PagerDutyUseEuRegion = reader.GetBoolean(17),
            PagerDutyProxy = reader.GetString(18),
            /* V166: appended last — the only addition that cannot re-map an existing column's ordinal. */
            PagerDutyAutoResolve = reader.GetBoolean(19),
            SlackSendResolutions = reader.GetBoolean(20),
            TeamsSendResolutions = reader.GetBoolean(21),
            GenericSendResolutions = reader.GetBoolean(22),
            /* V193 (#5998): the generic URL's signing keys, sealed. DarlingWebhookSecrets.Open opens them. */
            GenericSigning = new WebhookSigningKeys(
                reader.GetString(24), reader.GetString(25), reader.IsDBNull(26) ? null : reader.GetFieldValue<DateTime>(26),
                clockAhead),
            /* V252 (#7656): the Slack bot's tokens, sealed. Appended last, like every addition to this row. */
            SlackBotToken = reader.GetString(27),
            SlackAppToken = reader.GetString(28),
        };
        return (smtp, webhooks);
    }

    /// <summary>Internal, not private (#4214): <c>--validate-config</c>'s registry-based pre-flight calls this
    /// directly with its own connection, rather than the file's darling.json list, so it tests the servers the
    /// store will actually collect from. <paramref name="pinsWaiting"/> is whether the one-time pin step is waiting to run (#9749); a caller
    /// that has no worker behind it leaves it false, so an old-format password with no pin is a refusal that needs an operator.</summary>
    internal static async Task<IReadOnlyList<MonitoredServer>> ReadMonitoredServersAsync(
        NpgsqlConnection connection, DarlingConfig bootstrap, CancellationToken ct,
        IReadOnlyDictionary<(int ServerId, string Slot), LegacyPin>? pins = null, ISet<int>? disabledServerIds = null, bool pinsWaiting = false)
    {
        pins ??= await ReadLegacyPinsAsync(connection, ct);
        var servers = new List<MonitoredServer>();
        /* server_id is LAST rather than first (#2218): every ordinal in BuildServerFromRow is positional, so
           appending is the only addition that cannot silently re-map an existing column onto the wrong
           property. It was absent entirely before this — the registry's own PRIMARY KEY was read past, and
           twelve downstream sites re-derived it from the mutable columns instead. */
        using var command = new NpgsqlCommand(@"
SELECT name, host, database, auth, username, encrypted_password, encrypt_mode, trust_server_certificate,
       read_only_intent, multi_subnet_failover, excluded_databases, monthly_cost_usd, alert_delivery_mode_override,
       engine, port, server_id, plan_force_bot_enabled, remediation_username, remediation_encrypted_password,
       aws_role_arn, aws_external_id, hypothetical_index_username, hypothetical_index_encrypted_password,
       query_store_replica, capture_plans, xe_session_databases, is_enabled, azure_resource_id, estimated_plans_enabled
FROM config_monitored_servers WHERE is_enabled = TRUE OR $1
ORDER BY name", connection) { CommandTimeout = ServiceCommandDeadlines.SerialLoopSeconds };
        /* Only a caller that hands in a set (--set-login-password, #9689) gets the disabled rows, and its set names them. The
           service and every other caller read the enabled servers alone. */
        command.Parameters.AddWithValue(disabledServerIds is not null);
        using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var server = BuildServerFromRow(reader, bootstrap);
            servers.Add(server);
            if (!reader.GetBoolean(26))
            {
                disabledServerIds?.Add(server.ServerId);
            }
        }

        /* #5366: the pins taken when this service was upgraded, matched to each server by id and slot. */
        foreach (var server in servers)
        {
            server.SecretPin = pins.GetValueOrDefault((server.ServerId, "server"));
            server.RemediationPin = pins.GetValueOrDefault((server.ServerId, "remediation"));
            server.SecretPinWaiting = pinsWaiting;
        }

        return servers;
    }

    /// <summary>
    /// The pins in <c>config.legacy_secret_pin</c>, read on the store owner's connection (row-level security hides every
    /// row from any other role, so a different role finds none and an old-format value is then not opened). SMTP is
    /// server id 0. A store that has no such table yet, or a role that may not read it, has none.
    /// </summary>
    internal static async Task<IReadOnlyDictionary<(int ServerId, string Slot), LegacyPin>> ReadLegacyPinsAsync(
        NpgsqlConnection connection, CancellationToken ct)
    {
        var pins = new Dictionary<(int ServerId, string Slot), LegacyPin>();
        try
        {
            using var command = new NpgsqlCommand(
                "SELECT server_id, slot, value_sha256, binding_sha256 FROM config.legacy_secret_pin", connection)
            { CommandTimeout = ServiceCommandDeadlines.SerialLoopSeconds };
            using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                pins[(reader.GetInt32(0), reader.GetString(1))] = new LegacyPin((byte[])reader[2], (byte[])reader[3]);
            }
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.InsufficientPrivilege)
        {
            pins.Clear();
        }

        return pins;
    }

    /// <summary>
    /// Marks the SMTP slot when darling.json declares the same text for the same SMTP connection (host, port, TLS and
    /// username), the <see cref="MarkSlotsTheFileDeclares"/> rule for the one slot that has no server id (#5366).
    /// </summary>
    internal static void MarkSmtpTheFileDeclares(SmtpConfig smtp, DarlingConfig bootstrap)
    {
        var declared = bootstrap.Smtp;
        if (declared is not null
            && declared.EncryptedPasswordDeclaredByFile
            && DarlingSecrets.DeclaresSecretText(smtp.EncryptedPassword)
            && string.Equals(declared.EncryptedPassword, smtp.EncryptedPassword, StringComparison.Ordinal)
            && string.Equals(declared.Host, smtp.Host, StringComparison.Ordinal)
            && declared.Port == smtp.Port
            && declared.UseSsl == smtp.UseSsl
            && string.Equals(declared.Username ?? "", smtp.Username ?? "", StringComparison.Ordinal))
        {
            smtp.EncryptedPasswordDeclaredByFile = true;
        }
    }

    /// <summary>
    /// The line logged when saved passwords have to be entered again, or null when none do. While the one-time pin step
    /// is waiting to run (<paramref name="waiting"/>) the old-format values are not lost yet, so the line says to wait.
    /// </summary>
    internal static string? ReenterLine(int count, bool waiting)
    {
        if (count <= 0)
        {
            return null;
        }

        if (waiting)
        {
            return count == 1
                ? "1 saved old-format password waits for the one-time pin step. Do not enter it again yet."
                : $"{count} saved old-format passwords wait for the one-time pin step. Do not enter them again yet.";
        }

        return count == 1
            ? "1 saved password needs to be entered again. It is in the old format and cannot be opened here, or it no longer matches its server's connection settings"
            : $"{count} saved passwords need to be entered again. They are in the old format and cannot be opened here, or they no longer match their server's connection settings";
    }

    /// <summary>
    /// How many saved old-format passwords this service cannot open and the operator must enter again: a value in a
    /// server slot, a remediation slot or the SMTP slot that is not a reference or a sealed value, on a machine that cannot
    /// open it or with no declaration or matching pin (#5366).
    /// </summary>
    internal static int CountPasswordsToEnterAgain(IEnumerable<MonitoredServer> servers, SmtpConfig? smtp, LegacyDpapi dpapi)
    {
        var count = 0;
        foreach (var server in servers)
        {
            if (server.RequiresResolvedSecret && DarlingSecrets.IsLegacyDpapi(server.EncryptedPassword)
                && !DarlingSecrets.LegacyValueUsable(server.EncryptedPassword!, server.EncryptedPasswordDeclaredByFile, server.SecretPin, () => server.SecretBinding, dpapi))
            {
                count++;
            }

            if (server.HasRemediationCredential && DarlingSecrets.IsLegacyDpapi(server.RemediationEncryptedPassword)
                && !DarlingSecrets.LegacyValueUsable(server.RemediationEncryptedPassword!, server.RemediationEncryptedPasswordDeclaredByFile, server.RemediationPin, () => server.RemediationBinding, dpapi))
            {
                count++;
            }
        }

        if (smtp is not null && DarlingSecrets.IsLegacyDpapi(smtp.EncryptedPassword)
            && !DarlingSecrets.LegacyValueUsable(smtp.EncryptedPassword!, smtp.EncryptedPasswordDeclaredByFile, smtp.SecretPin, () => smtp.SecretBinding, dpapi))
        {
            count++;
        }

        return count;
    }

    /// <summary>
    /// Reconstructs a <see cref="MonitoredServer"/> from a store row, backfilling the SQL-auth secret from
    /// the in-memory bootstrap config when the store row carries no DPAPI blob — this is how a darling.json
    /// plaintext dev password (never stored) still drives the connect path. The bootstrap match is on the
    /// FULL identity (exact storage name + auth kind + username), NOT the derived <c>server_id</c> alone:
    /// <see cref="ServerIdHelper.GetDeterministicHashCode"/> is a 32-bit hash whose collisions are craftable,
    /// so matching on the id alone would let a config-write principal cross-wire another server's plaintext
    /// secret onto an attacker-chosen host. The secret is copied only when EXACTLY ONE bootstrap server
    /// matches the full identity.
    /// </summary>
    private static MonitoredServer BuildServerFromRow(NpgsqlDataReader reader, DarlingConfig bootstrap)
    {
        var server = new MonitoredServer
        {
            Name = reader.GetString(0),
            Host = reader.GetString(1),
            Database = reader.IsDBNull(2) ? null : reader.GetString(2),
            Auth = reader.GetString(3),
            Username = reader.IsDBNull(4) ? null : reader.GetString(4),
            EncryptedPassword = reader.IsDBNull(5) ? null : reader.GetString(5),
            EncryptMode = reader.GetString(6),
            TrustServerCertificate = reader.GetBoolean(7),
            ReadOnlyIntent = reader.GetBoolean(8),
            MultiSubnetFailover = reader.GetBoolean(9),
            ExcludedDatabases = ReadTextArray(reader, 10),
            MonthlyCostUsd = reader.GetDecimal(11),
            /* #1236: the per-server delivery override (null = inherit the global), available at delivery time. */
            AlertDeliveryModeOverride = ParseDeliveryOverride(reader.IsDBNull(12) ? null : reader.GetString(12)),
            /* V68. Without this the registry — which is authoritative once seeded — silently downgraded every
               PostgreSQL target to the "sqlserver" property default, and the service opened a SqlConnection to
               port 5432. NOT NULL DEFAULT in both columns means the DBNull guards are belt-and-braces for a
               store mid-migration, not an expected path. */
            Engine = reader.IsDBNull(13) ? "sqlserver" : reader.GetString(13),
            Port = reader.IsDBNull(14) ? 0 : reader.GetInt32(14),
            /* #2218: the row's OWN primary key, which this read used to discard. NOT NULL in the table, so
               the DBNull guard is for a store mid-migration rather than an expected path — and a null there
               falls back to the derivation, which is exactly what it did before this column was read at all. */
            StoredServerId = reader.IsDBNull(15) ? null : reader.GetInt32(15),
            /* V107 (#2138): write-gate 2 for the force-plan bot. NOT NULL DEFAULT FALSE in the table, so the
               DBNull guard is for a store mid-migration — and it reads as NOT opted in, because a write
               authorization must fail CLOSED when the store cannot answer. */
            PlanForceBotEnabled = !reader.IsDBNull(16) && reader.GetBoolean(16),
            /* V113 (#2138 phase 1): the per-server remediation credential. Nullable in the table with no
               default, so DBNull is the EXPECTED reading for every server nobody has armed — which is
               every server until an operator types one in. A null here is not a degraded state to warn
               about; it is the shipped state, and it means this server has no phase-1 surface. */
            RemediationUsername = reader.IsDBNull(17) ? null : reader.GetString(17),
            RemediationEncryptedPassword = reader.IsDBNull(18) ? null : reader.GetString(18),
            /* V169 (#5452): the AWS role and its external ID. Nullable with no default: NULL is every server nobody
               has pointed at a role, and it means the process's own credentials. */
            AwsRoleArn = reader.IsDBNull(19) ? null : reader.GetString(19),
            AwsExternalId = reader.IsDBNull(20) ? null : reader.GetString(20),
            /* V203 (#6170): the hypothetical-index login. Nullable with no default: NULL is the shipped state and means the check is refused. */
            HypotheticalIndexUsername = reader.IsDBNull(21) ? null : reader.GetString(21),
            HypotheticalIndexEncryptedPassword = reader.IsDBNull(22) ? null : reader.GetString(22),
            /* V213 (#6254): the Query Store replica. Nullable with no default: NULL is the shipped state and reads from the server itself. */
            QueryStoreReplica = reader.IsDBNull(23) ? null : reader.GetString(23),
            /* #6771: the per-server plan-capture setting. Nullable with no default: NULL is every server nobody has set, and it means
               the service-wide setting. Read through IsDBNull, never GetBoolean alone, so NULL does not become false. */
            CapturePlans = reader.IsDBNull(24) ? null : reader.GetBoolean(24),
            /* V247 (#7639): the databases that get Extended Events sessions on Azure SQL Database. text[] NOT NULL DEFAULT '{}': empty is every database. */
            XeSessionDatabases = ReadTextArray(reader, 25),
            /* V390 (#12299): the Azure resource id. Nullable with no default: NULL is every server nobody set one on, and no Azure Monitor read runs. */
            AzureResourceId = reader.IsDBNull(27) ? null : reader.GetString(27),
            /* V393 (#12361): the estimated-plan opt-in. NOT NULL DEFAULT false, and a NULL (a store mid-migration) reads as off, because it gates a read run as the hypothetical-index login. */
            EstimatedPlansEnabled = !reader.IsDBNull(28) && reader.GetBoolean(28),
        };

        /* #5366: the identity a sealed password is bound to is the row's own text, read through the one raw-row mapping
           (a NULL column is not given the property's default here). */
        server.StoredIdentity = ServerConnectionIdentity.FromStoredColumns(
            reader.GetString(1), reader.IsDBNull(14) ? null : reader.GetInt32(14), reader.IsDBNull(13) ? null : reader.GetString(13),
            reader.IsDBNull(2) ? null : reader.GetString(2), reader.GetBoolean(8), reader.GetString(3),
            reader.IsDBNull(4) ? null : reader.GetString(4), reader.GetString(6), reader.GetBoolean(7), reader.GetBoolean(9),
            reader.IsDBNull(23) ? null : reader.GetString(23));

        BackfillSecretFromFile(server, bootstrap);
        MarkSlotsTheFileDeclares(server, bootstrap);
        return server;
    }

    /// <summary>The connection settings of a server definition, mapped the way a stored row is (<see cref="ServerConnectionIdentity.FromStoredColumns"/>).</summary>
    internal static ServerConnectionIdentity ConnectionIdentityOf(MonitoredServer server) =>
        ServerConnectionIdentity.FromStoredColumns(
            server.Host, server.Port, server.Engine, server.Database, server.ReadOnlyIntent, server.Auth, server.Username,
            server.EncryptMode, server.TrustServerCertificate, server.MultiSubnetFailover, server.QueryStoreReplica);

    /// <summary>
    /// Copies the darling.json secret into a server built from a store row that carries none, when exactly one file entry
    /// holds the same connection: the storage name and username, and all ten connection settings plus engine
    /// (<see cref="ServerConnectionIdentity.Differ"/>, authentication compared ignoring case). A row that differs in any
    /// of them is left without the file's secret.
    /// </summary>
    internal static void BackfillSecretFromFile(MonitoredServer server, DarlingConfig bootstrap)
    {
        if (!server.RequiresResolvedSecret || !string.IsNullOrWhiteSpace(server.EncryptedPassword))
        {
            return;
        }

        /* Service principal keeps its client secret in the same EncryptedPassword slot as a SQL password,
           so the bootstrap backfill (store row minted without the secret) covers it identically. #3484. */
        var rowSettings = ConnectionIdentityOf(server);
        var matches = bootstrap.Servers.Where(s =>
            s is not null
            && s.RequiresResolvedSecret
            && string.Equals(s.StorageName, server.StorageName, StringComparison.OrdinalIgnoreCase)
            && string.Equals(s.Username, server.Username, StringComparison.Ordinal)
            && !ServerConnectionIdentity.Differ(ConnectionIdentityOf(s), rowSettings)).ToList();

        if (matches.Count == 1)
        {
            server.EncryptedPassword = matches[0].EncryptedPassword;
            server.Password = matches[0].Password;
        }
    }

    /// <summary>
    /// #5240: marks a secret slot of a server built from a store row when darling.json itself declares that same
    /// reference, in that same slot, for the same server id, which is the one case where an owned reference may resolve
    /// (<see cref="DarlingSecrets.ResolvePassword"/>). Nothing in the row can set a mark: it takes a file entry (itself
    /// marked when the file was read) with this server's id and exactly this text. A store row for another server id, or a
    /// row whose slot was changed to another reference, finds no such entry and is left unmarked. The row must also agree with
    /// the entry on all ten connection settings plus engine (the edit core's own rule, authentication compared ignoring case), so a
    /// reference the file declares for one connection is never sent to another: an operator who moves a file server updates its darling.json entry too (the file
    /// then declares the reference for the new address), or uses a reference that is not owned.
    /// </summary>
    internal static void MarkSlotsTheFileDeclares(MonitoredServer server, DarlingConfig bootstrap)
    {
        foreach (var declared in bootstrap.Servers)
        {
            /* A null element is skipped, as DarlingConfig.Parse's own loop skips it (#5240). */
            if (declared is null)
            {
                continue;
            }

            if (ServerConnectionIdentity.Differ(ConnectionIdentityOf(declared), ConnectionIdentityOf(server)))
            {
                /* #9693: the file declares this same reference for this server (by id, or by name when a changed host or database
                   gave the entry another id) with other connection settings. The reference stays unused, and the mark below
                   only lets the refusal say that the settings differ instead of that the reference is the service's own. */
                if ((declared.ServerId == server.ServerId || string.Equals(declared.DisplayName, server.DisplayName, StringComparison.OrdinalIgnoreCase))
                    && declared.EncryptedPasswordDeclaredByFile
                    && DarlingSecrets.DeclaresSecretText(server.EncryptedPassword)
                    && string.Equals(declared.EncryptedPassword, server.EncryptedPassword, StringComparison.Ordinal))
                {
                    server.EncryptedPasswordDeclaredForOtherSettings = true;
                }

                continue;
            }

            if (declared.ServerId != server.ServerId)
            {
                continue;
            }

            if (declared.EncryptedPasswordDeclaredByFile
                && DarlingSecrets.DeclaresSecretText(server.EncryptedPassword)
                && string.Equals(declared.EncryptedPassword, server.EncryptedPassword, StringComparison.Ordinal))
            {
                server.EncryptedPasswordDeclaredByFile = true;
            }

            /* #5366: a remediation reference is declared for one remediation login, so the row must name that same login (null as empty). */
            if (declared.RemediationEncryptedPasswordDeclaredByFile
                && string.Equals(declared.RemediationUsername ?? string.Empty, server.RemediationUsername ?? string.Empty, StringComparison.Ordinal)
                && DarlingSecrets.DeclaresSecretText(server.RemediationEncryptedPassword)
                && string.Equals(declared.RemediationEncryptedPassword, server.RemediationEncryptedPassword, StringComparison.Ordinal))
            {
                server.RemediationEncryptedPasswordDeclaredByFile = true;
            }

            /* #6170: the same rule for the hypothetical-index login: the row must name the login the file declared the reference for. */
            if (declared.HypotheticalIndexEncryptedPasswordDeclaredByFile
                && string.Equals(declared.HypotheticalIndexUsername ?? string.Empty, server.HypotheticalIndexUsername ?? string.Empty, StringComparison.Ordinal)
                && DarlingSecrets.DeclaresSecretText(server.HypotheticalIndexEncryptedPassword)
                && string.Equals(declared.HypotheticalIndexEncryptedPassword, server.HypotheticalIndexEncryptedPassword, StringComparison.Ordinal))
            {
                server.HypotheticalIndexEncryptedPasswordDeclaredByFile = true;
            }
        }
    }

    /// <summary>The routes SELECT, public-const so the viewer's writer and the tests can pin column parity
    /// against it the way <c>NotificationColumns</c> is pinned against <see cref="ReadNotificationAsync"/>.
    /// Ordered by <c>route_id</c> so "first matching route wins" in the resolver is a statement about the
    /// table rather than about row order. The scope columns (V181, #5750) come last: they are stored as written and
    /// expanded to a server set by <see cref="ReadNotificationRoutesAsync"/>, never by SQL. The agent channel's five columns
    /// (V184, #5632) follow them: the level <see cref="NotificationRouter.ResolveAgent"/> reads, and the route's limits.</summary>
    public const string NotificationRoutesSelectSql =
        "SELECT route_id, metric_match, teams_url, slack_url, generic_url, pagerduty_routing_key, smtp_recipients, enabled, scope_server_id, scope_tag_id, "
        + "agent_level, agent_max_per_hour, agent_max_per_day, agent_lease_minutes, agent_expiry_minutes, send_resolutions, "
        + NotificationRouteSigningColumns + ", fallback_route_id, severities, report_notice, action_approval, approval_single_person, slack_bot_channel, slack_bot_channel_set_at "
        + "FROM config_notification_routes ORDER BY route_id";

    /// <summary>A route's signing key columns (V193, #5998), last in both the service's and the viewer's route SELECT.</summary>
    public const string NotificationRouteSigningColumns = "signing_key, previous_signing_key, previous_signing_key_until";

    /// <summary>The registry's server ids: every server a route's scope can name (#5750). The desired-state table, whose
    /// <c>server_id</c> is the key an alert carries as <c>AlertOutcome.ServerKey</c>.</summary>
    public const string RouteScopeServersSql = TagThresholdResolver.ServersSql;

    /// <summary>The tag tree (#5750): every tag and its parent (NULL for a root).</summary>
    public const string RouteScopeTagsSql = TagThresholdResolver.TagsSql;

    /// <summary>The server-to-tag assignments (#5750).</summary>
    public const string RouteScopeTagMapSql = TagThresholdResolver.TagMapSql;

    /// <summary>
    /// The three inputs <see cref="NotificationRouteScopeExpander.Expand"/> needs, read from the store (#5750): the known server ids,
    /// the tag parent map and the server-to-tags map. <see cref="ReadRouteScopeInputsAsync"/> is the single read of them, so a parity
    /// pin can call it directly. <see cref="TagsReadable"/> is false when the tag tables could not be read: the tag maps are then
    /// empty and <see cref="ExpandRoutes"/> leaves a tag-scoped route unexpanded (it matches nothing).
    /// </summary>
    public sealed record RouteScopeInputs(
        IReadOnlyCollection<int> KnownServerIds,
        IReadOnlyDictionary<int, int?> TagParents,
        IReadOnlyDictionary<int, IReadOnlyCollection<int>> ServerTags,
        bool TagsReadable);

    /// <summary>
    /// Reads <see cref="RouteScopeInputs"/>. A failed server read propagates (the whole view load already shares that failure
    /// handling). A failed tag read is caught and logged and reported through <see cref="RouteScopeInputs.TagsReadable"/>:
    /// the tag tables are a side read, and a transient failure there must narrow what a route matches, never widen it.
    /// </summary>
    public static async Task<RouteScopeInputs> ReadRouteScopeInputsAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken ct)
    {
        var known = new HashSet<int>();
        using (var command = new NpgsqlCommand(RouteScopeServersSql, connection) { CommandTimeout = ServiceCommandDeadlines.SerialLoopSeconds })
        using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                known.Add(reader.GetInt32(0));
            }
        }

        var parents = new Dictionary<int, int?>();
        var serverTags = new Dictionary<int, HashSet<int>>();
        try
        {
            using (var command = new NpgsqlCommand(RouteScopeTagsSql, connection) { CommandTimeout = ServiceCommandDeadlines.SerialLoopSeconds })
            using (var reader = await command.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    parents[reader.GetInt32(0)] = reader.IsDBNull(1) ? null : reader.GetInt32(1);
                }
            }

            using (var command = new NpgsqlCommand(RouteScopeTagMapSql, connection) { CommandTimeout = ServiceCommandDeadlines.SerialLoopSeconds })
            using (var reader = await command.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    var serverId = reader.GetInt32(0);
                    if (!serverTags.TryGetValue(serverId, out var tags))
                    {
                        serverTags[serverId] = tags = new HashSet<int>();
                    }

                    tags.Add(reader.GetInt32(1));
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning("Could not read the server tags — tag-scoped notification routes match nothing until the next config reload: {Message}", ex.Message);
            return new RouteScopeInputs(known, new Dictionary<int, int?>(), new Dictionary<int, IReadOnlyCollection<int>>(), false);
        }

        return new RouteScopeInputs(known, parents, serverTags.ToDictionary(p => p.Key, p => (IReadOnlyCollection<int>)p.Value), true);
    }

    /// <summary>
    /// Expands the stored routes with the given inputs (#5750). When the tag tables were unreadable, a tag-scoped route is returned
    /// unexpanded (so it matches nothing: fail closed, and not marked orphaned, since the tag may still exist).
    /// </summary>
    public static IReadOnlyList<NotificationRoute> ExpandRoutes(IReadOnlyList<NotificationRoute> routes, RouteScopeInputs inputs) =>
        NotificationRouteScopeExpander.Expand(routes, inputs.KnownServerIds, inputs.TagParents, inputs.ServerTags, inputs.TagsReadable);

    internal static async Task<IReadOnlyList<NotificationRoute>> ReadNotificationRoutesAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken ct)
    {
        var routes = new List<NotificationRoute>();
        var clockAhead = await ReadDatabaseClockAheadAsync(connection, ct);
        using (var command = new NpgsqlCommand(NotificationRoutesSelectSql, connection) { CommandTimeout = ServiceCommandDeadlines.SerialLoopSeconds })
        using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                routes.Add(new NotificationRoute(
                    reader.GetInt32(0),
                    reader.GetString(1),
                    reader.GetString(2),
                    reader.GetString(3),
                    reader.GetString(4),
                    reader.GetString(5),
                    reader.GetString(6),
                    reader.GetBoolean(7))
                {
                    ScopeServerId = reader.IsDBNull(8) ? null : reader.GetInt32(8),
                    ScopeTagId = reader.IsDBNull(9) ? null : reader.GetInt32(9),
                    AgentLevel = reader.IsDBNull(10) ? null : reader.GetInt16(10),
                    AgentMaxPerHour = reader.GetInt32(11),
                    AgentMaxPerDay = reader.GetInt32(12),
                    AgentLeaseMinutes = reader.GetInt32(13),
                    AgentExpiryMinutes = reader.GetInt32(14),
                    /* V187 (#5825): null follows the channel's setting. */
                    SendResolutions = reader.IsDBNull(15) ? null : reader.GetBoolean(15),
                    /* V193 (#5998): the route's own generic URL's signing keys, sealed. */
                    GenericSigning = new WebhookSigningKeys(
                        reader.GetString(16), reader.GetString(17), reader.IsDBNull(18) ? null : reader.GetFieldValue<DateTime>(18),
                        clockAhead),
                    /* V193 (#6003, D8): where an unclaimed, expired investigation request goes instead. */
                    FallbackRouteId = reader.IsDBNull(19) ? null : reader.GetInt32(19),
                    /* V229 (#6928): the severity filter; a word this build does not know reads as both. */
                    Severities = NotificationRouteKinds.NormalizeSeverities(reader.GetString(20)),
                    /* V233 (#6979): the report notice setting; a word this build does not know reads as off. */
                    ReportNotice = NotificationRouteKinds.NormalizeReportNotice(reader.GetString(21)),
                    /* V238 (#7109): the approval setting; a word this build does not know reads as required. */
                    ActionApproval = NotificationRouteKinds.NormalizeActionApproval(reader.GetString(22)),
                    ApprovalSinglePerson = reader.GetBoolean(23),
                    /* V252 (#7656): the bot channel id the route's request threads go to; blank is none. The stamp says when the route got it,
                       and the thread pass posts a request's parent only when the request opened at or after it. */
                    SlackBotChannel = reader.GetString(24),
                    SlackBotChannelSetAt = reader.IsDBNull(25) ? null : DateTime.SpecifyKind(reader.GetFieldValue<DateTime>(25), DateTimeKind.Utc),
                });
            }
        }

        return await ExpandIfScopedAsync(connection, routes, logger, ct);
    }

    /// <summary>
    /// #5750: a scoped route that is never expanded matches nothing, so every route a loader returns goes through the expander.
    /// A store with no scoped route skips the three extra reads: the fleet-wide routes come back as they are.
    /// </summary>
    private static async Task<IReadOnlyList<NotificationRoute>> ExpandIfScopedAsync(
        NpgsqlConnection connection, List<NotificationRoute> routes, ILogger? logger, CancellationToken ct)
    {
        if (!routes.Exists(r => r.IsScoped))
        {
            return routes;
        }

        return ExpandRoutes(routes, await ReadRouteScopeInputsAsync(connection, logger, ct));
    }

    /// <summary>
    /// The columns of <c>config_notification_routes</c> the agent action gate reads (#9728): match, scope, enabled, the agent channel's level, limits,
    /// lease and expiry, and the route's severities, approval and fallback settings. Every one is a column the managed <c>mcp</c> role may SELECT:
    /// the destination and signing key columns are bearer secrets that role is refused on purpose (#6231, #6394), so the gate must not name one.
    /// A test holds this list against <see cref="DarlingManagedRoles.ViewerRestrictedConfigTables"/>.
    /// </summary>
    public static readonly IReadOnlyList<string> NotificationRoutesAgentColumns = new[]
    {
        "route_id", "metric_match", "smtp_recipients", "enabled", "scope_server_id", "scope_tag_id",
        "agent_level", "agent_max_per_hour", "agent_max_per_day", "agent_lease_minutes", "agent_expiry_minutes",
        "send_resolutions", "fallback_route_id", "severities", "report_notice", "action_approval", "approval_single_person",
        "slack_bot_channel", "slack_bot_channel_set_at",
    };

    /// <summary>The select over <see cref="NotificationRoutesAgentColumns"/>, ordered by <c>route_id</c> like <see cref="NotificationRoutesSelectSql"/>.</summary>
    public static readonly string NotificationRoutesAgentSelectSql =
        "SELECT " + string.Join(", ", NotificationRoutesAgentColumns) + " FROM config_notification_routes ORDER BY route_id";

    /// <summary>
    /// The routes as the agent action gate needs them (#9728): <see cref="ReadNotificationRoutesAsync"/> without the destination and signing
    /// key columns, which the <c>mcp</c> role (the gate's connection) cannot read. The destination fields of a returned route are empty and
    /// it holds no signing keys, so the routes are for <see cref="NotificationRouter.ResolveAgent"/> and the gate's reads of a route's agent
    /// settings, never for delivery. Scope is expanded the same way.
    /// </summary>
    internal static async Task<IReadOnlyList<NotificationRoute>> ReadNotificationRoutesForAgentAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken ct)
    {
        var routes = new List<NotificationRoute>();
        using (var command = new NpgsqlCommand(NotificationRoutesAgentSelectSql, connection) { CommandTimeout = ServiceCommandDeadlines.SerialLoopSeconds })
        using (var reader = await command.ExecuteReaderAsync(ct))
        {
            var id = reader.GetOrdinal("route_id");
            var metric = reader.GetOrdinal("metric_match");
            var smtp = reader.GetOrdinal("smtp_recipients");
            var enabled = reader.GetOrdinal("enabled");
            var scopeServer = reader.GetOrdinal("scope_server_id");
            var scopeTag = reader.GetOrdinal("scope_tag_id");
            var level = reader.GetOrdinal("agent_level");
            var perHour = reader.GetOrdinal("agent_max_per_hour");
            var perDay = reader.GetOrdinal("agent_max_per_day");
            var lease = reader.GetOrdinal("agent_lease_minutes");
            var expiry = reader.GetOrdinal("agent_expiry_minutes");
            var resolutions = reader.GetOrdinal("send_resolutions");
            var fallback = reader.GetOrdinal("fallback_route_id");
            var severities = reader.GetOrdinal("severities");
            var notice = reader.GetOrdinal("report_notice");
            var approval = reader.GetOrdinal("action_approval");
            var singlePerson = reader.GetOrdinal("approval_single_person");
            var botChannel = reader.GetOrdinal("slack_bot_channel");
            var botChannelSetAt = reader.GetOrdinal("slack_bot_channel_set_at");
            while (await reader.ReadAsync(ct))
            {
                routes.Add(new NotificationRoute(
                    reader.GetInt32(id), reader.GetString(metric), "", "", "", "", reader.GetString(smtp), reader.GetBoolean(enabled))
                {
                    ScopeServerId = reader.IsDBNull(scopeServer) ? null : reader.GetInt32(scopeServer),
                    ScopeTagId = reader.IsDBNull(scopeTag) ? null : reader.GetInt32(scopeTag),
                    AgentLevel = reader.IsDBNull(level) ? null : reader.GetInt16(level),
                    AgentMaxPerHour = reader.GetInt32(perHour),
                    AgentMaxPerDay = reader.GetInt32(perDay),
                    AgentLeaseMinutes = reader.GetInt32(lease),
                    AgentExpiryMinutes = reader.GetInt32(expiry),
                    SendResolutions = reader.IsDBNull(resolutions) ? null : reader.GetBoolean(resolutions),
                    FallbackRouteId = reader.IsDBNull(fallback) ? null : reader.GetInt32(fallback),
                    Severities = NotificationRouteKinds.NormalizeSeverities(reader.GetString(severities)),
                    ReportNotice = NotificationRouteKinds.NormalizeReportNotice(reader.GetString(notice)),
                    ActionApproval = NotificationRouteKinds.NormalizeActionApproval(reader.GetString(approval)),
                    ApprovalSinglePerson = reader.GetBoolean(singlePerson),
                    SlackBotChannel = reader.GetString(botChannel),
                    SlackBotChannelSetAt = reader.IsDBNull(botChannelSetAt) ? null : DateTime.SpecifyKind(reader.GetFieldValue<DateTime>(botChannelSetAt), DateTimeKind.Utc),
                });
            }
        }

        return await ExpandIfScopedAsync(connection, routes, logger, ct);
    }

    /// <summary>
    /// The sparse schedule rows, with the collectors' run times layered onto them (#4938). The run times are read from
    /// their own table, <c>config.config_collector_run_times</c>, and not from a column here: the viewer's schedule Save
    /// deletes a scope's rows in <c>config_collector_schedules</c> and inserts them again with a fixed column list, so a
    /// run time kept on these rows would be cleared by every Save from a viewer that does not know it. The rows are read
    /// and closed before the run-time read starts, because one connection cannot hold two open readers.
    /// </summary>
    private static async Task<IReadOnlyList<ScheduleOverride>> ReadScheduleOverridesAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken ct)
    {
        var overrides = await ReadScheduleRowsAsync(connection, ct);
        var runTimes = await ReadRunTimesAsync(connection, logger, ct);
        return MergeRunTimes(overrides, runTimes);
    }

    private static async Task<List<ScheduleOverride>> ReadScheduleRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var overrides = new List<ScheduleOverride>();
        using var command = new NpgsqlCommand(
            "SELECT server_id, collector_name, frequency_minutes, retention_days, enabled, databases FROM config_collector_schedules", connection) { CommandTimeout = ServiceCommandDeadlines.SerialLoopSeconds };
        using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            overrides.Add(new ScheduleOverride(
                reader.IsDBNull(0) ? null : reader.GetInt32(0),
                reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetInt32(2),
                reader.IsDBNull(3) ? null : reader.GetInt32(3),
                /* V206 (#6227): NULL = inherit (the fleet row, then the shipped default); ScheduleOverride.Enabled is already nullable. */
                reader.IsDBNull(4) ? null : reader.GetBoolean(4),
                /* V125 (#3477): NULL and an empty array are DIFFERENT readings here and both must
                   survive the round trip — NULL falls through the layering, an explicit empty array
                   is "no scope at this level" and stops it. Collapsing them at read time would make
                   a server's opt-out of a fleet scope silently re-inherit that scope. */
                reader.IsDBNull(5) ? null : reader.GetFieldValue<string[]>(5)));
        }

        return overrides;
    }

    /// <summary>The run-time SELECT (#4938): one row per fleet-wide or per-server run time, fleet-wide first so the order is
    /// a statement about the table. Schema-qualified, so a 42P01 from it can only mean the table itself is missing.</summary>
    public const string RunTimesSelectSql =
        "SELECT server_id, collector_name, run_at_minute FROM config.config_collector_run_times ORDER BY server_id NULLS FIRST, collector_name";

    /// <summary>
    /// Reads every run time (#4938). A store still at version 159 has no such table: that is "no run times", which is what
    /// every collector had before the table existed, and not a failed load, so the 42P01 is answered with an empty list
    /// and one debug line (the load runs once per configuration change, not per sweep). Any other error is the load's
    /// to fail on, as for every other read in the view.
    /// </summary>
    private static async Task<IReadOnlyList<RunTimeOverride>> ReadRunTimesAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken ct)
    {
        var rows = new List<RunTimeOverride>();
        try
        {
            using var command = new NpgsqlCommand(RunTimesSelectSql, connection) { CommandTimeout = ServiceCommandDeadlines.SerialLoopSeconds };
            using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                rows.Add(new RunTimeOverride(
                    reader.IsDBNull(0) ? null : reader.GetInt32(0),
                    reader.GetString(1),
                    reader.GetInt16(2)));
            }
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
        {
            logger?.LogDebug("The collector run-time table does not exist in this store yet (below schema version 160): no run times are set.");
            return Array.Empty<RunTimeOverride>();
        }

        return rows;
    }

    /// <summary>
    /// Layers the run-time rows onto the schedule rows (#4938), one entry per scope and collector. A run time for a scope
    /// and collector that has a schedule row is carried on that row. One without a schedule row gets an entry of its own
    /// that sets nothing else: no frequency, no retention, no database scope, and no enabled state (a null
    /// <see cref="ScheduleOverride.Enabled"/>), so the collector's enabled state still comes from the other levels or its
    /// default and the entry cannot switch a collector on or off. Pure. The collector name matches without regard to case,
    /// as the resolver does.
    /// </summary>
    public static IReadOnlyList<ScheduleOverride> MergeRunTimes(IReadOnlyList<ScheduleOverride> schedules, IReadOnlyList<RunTimeOverride> runTimes)
    {
        if (runTimes is null || runTimes.Count == 0)
        {
            return schedules;
        }

        var merged = new List<ScheduleOverride>(schedules);
        foreach (var runTime in runTimes)
        {
            var carried = false;
            for (var i = 0; i < merged.Count; i++)
            {
                if (merged[i].ServerId == runTime.ServerId
                    && string.Equals(merged[i].CollectorName, runTime.CollectorName, StringComparison.OrdinalIgnoreCase))
                {
                    merged[i] = merged[i] with { RunAtMinute = runTime.RunAtMinute };
                    carried = true;
                }
            }

            if (!carried)
            {
                merged.Add(new ScheduleOverride(runTime.ServerId, runTime.CollectorName, null, null, null, null, runTime.RunAtMinute));
            }
        }

        return merged;
    }

    /* ---------------- apply (view -> held config, in place) ---------------- */

    /// <summary>
    /// Swaps the held <see cref="DarlingConfig"/>'s <c>.Alerts/.Analysis/.Smtp/.Webhooks/.CapturePlans/.Mcp/.Web</c>
    /// to the store view IN PLACE — the by-reference <see cref="DarlingAlertSettings"/> seam and the runner's
    /// capture-plans provider read the new values on their next use, no reconstruction needed. Pure (no I/O),
    /// so it is unit-testable without a live store.
    /// </summary>
    public static void ApplyToConfig(DarlingConfig config, StoreConfigView view)
    {
        if (config is null)
        {
            throw new ArgumentNullException(nameof(config));
        }

        if (view is null)
        {
            throw new ArgumentNullException(nameof(view));
        }

        config.Alerts = view.Alerts;
        config.Analysis = view.Analysis;
        config.Smtp = view.Smtp;
        config.Webhooks = view.Webhooks;
        /* #3598: the routes swap with the row they layer over, so DarlingAlertSettings.NotificationRoutes
           reads the new list by reference on the next firing — the hot-reload path the V131 trigger bumps. */
        config.NotificationRoutes = view.NotificationRoutes;
        config.CapturePlans = view.CapturePlans;
        config.QueryStoreBackfillEnabled = view.QueryStoreBackfillEnabled;
        config.QueryStoreTextBudgetMb = view.QueryStoreTextBudgetMb;
        config.PlanContentRetentionDays = view.PlanContentRetentionDays;
        /* #6211: provider-read each cycle by the runner, so a store change reaches the next run without a restart. */
        config.QueryStoreFetchTopN = view.QueryStoreFetchTopN;
        /* #8978: the store halves of the trigram index options, NULL when darling.json governs. The file values stay as loaded, so a column
           set back to NULL resolves to the file again; the passes read the resolved values at their next pass. */
        config.QueryTextTrigramIndexStoreValue = view.QueryTextTrigramIndexStoreValue;
        config.QueryStoreTextTrigramIndexStoreValue = view.QueryStoreTextTrigramIndexStoreValue;
        /* #2357's effective timeout is NOT taken from here: startup role provisioning reads
           config_service.compose_statement_timeout_seconds straight out of the store and bakes it into
           ALTER ROLE viewer/mcp SET statement_timeout, so a change reaches the live roles on the next
           service start. Since #2918 a reload also re-asserts it on a managed or compose store (see
           ReloadFromStoreAsync); any other store's roles are the operator's. The assignment is still required: it is the only scalar in
           StoreConfigView with a same-named DarlingConfig property, and leaving it out left the held
           value pinned to darling.json forever while the store said otherwise -- a future reader of
           config.ComposeStatementTimeoutSeconds would have silently gotten the file value. */
        config.ComposeStatementTimeoutSeconds = view.ComposeStatementTimeoutSeconds;
        config.MaxConcurrentSweeps = view.MaxConcurrentSweeps;
        config.PlanXmlCompression = view.PlanXmlCompression;
        config.Mcp.Enabled = view.McpEnabled;
        config.Mcp.Port = view.McpPort;
        config.Web.Enabled = view.WebEnabled;
        config.Web.Port = view.WebPort;
    }

    /* ---------------- schedule resolution (pure) ---------------- */

    /// <summary>The value of a run time that means "no fixed time on this server": it stops a fleet-wide time.</summary>
    private const int NoFixedRunTime = -1;

    /// <summary>The last minute of the day, the top of the run-time table's CHECK.</summary>
    private const int LastRunAtMinute = 1439;

    /// <summary>A stored run time, or null when there is none at that level or it holds a value the table's CHECK would
    /// refuse (a store whose CHECK was dropped by hand): either way it counts as not set at that level and falls through.
    /// This runs every sweep and stays silent; <see cref="LogDroppedRunTimes"/> names such a value once per load.</summary>
    private static int? ValidRunAt(int? minute) =>
        minute is >= NoFixedRunTime and <= LastRunAtMinute ? minute : null;

    /// <summary>
    /// #4938: every configured run time that resolves to none because the collector's effective interval is not a whole
    /// number of days, one entry per enabled server it was configured for. Judged per server and not per row, because a
    /// per-server frequency override changes the effective interval: a fleet-wide run time can be fine on one server and
    /// refused on another. A collector the server's engine never runs is skipped. Pure.
    /// </summary>
    public static IReadOnlyList<DroppedRunTime> FindDroppedRunTimes(IReadOnlyList<MonitoredServer> servers, IReadOnlyList<ScheduleOverride> overrides)
    {
        var dropped = new List<DroppedRunTime>();
        if (servers is null || overrides is null)
        {
            return dropped;
        }

        var collectors = overrides
            .Where(o => o.RunAtMinute is >= 0 && CollectorScheduleDefaults.All.ContainsKey(o.CollectorName))
            .Select(o => o.CollectorName)
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .ToList();

        foreach (var name in collectors)
        {
            var definition = CollectorCatalog.Find(name);
            foreach (var server in servers)
            {
                if (definition is not null && definition.TargetEngine != server.TargetEngine)
                {
                    continue;
                }

                var schedule = ResolveScheduleCore(name, server.ServerId, overrides, out var droppedRunAt, out var fromServerRow);
                if (droppedRunAt is int minute)
                {
                    dropped.Add(new DroppedRunTime(
                        name, server.ServerId, server.DisplayName, minute,
                        CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(schedule.FrequencyMinutes), fromServerRow));
                }
            }
        }

        return dropped;
    }

    /// <summary>
    /// #4938: warns once for each run time <see cref="FindDroppedRunTimes"/> finds, naming the collector, the server and
    /// the reason, and once for each stored value outside the range the table's CHECK allows, naming the collector, the
    /// scope and the value. The second cannot happen through SQL (the CHECK refuses it), but a store whose CHECK was dropped
    /// by hand can hold one, and <see cref="ResolveSchedule"/> then treats it as not set, so the operator is told here
    /// instead of finding the collector on its old schedule with no word why. Called once per load of the schedules (see
    /// <see cref="LoadViewAsync"/>), never per sweep.
    /// </summary>
    public static void LogDroppedRunTimes(ILogger? logger, IReadOnlyList<MonitoredServer> servers, IReadOnlyList<ScheduleOverride> overrides)
    {
        if (logger is null)
        {
            return;
        }

        foreach (var d in FindDroppedRunTimes(servers, overrides))
        {
            logger.LogWarning(
                "Collector run time ignored: collector '{Collector}' on server '{Server}' (id {ServerId}), {Scope} run time {RunAt}. {Reason}",
                d.CollectorName, d.ServerName, d.ServerId, d.FromServerRow ? "server" : "fleet-wide",
                CollectorRunTime.Format(d.RunAtMinute), CollectorRunTime.IntervalRefusalMessage(d.CollectorName, d.IntervalMinutes));
        }

        if (overrides is null)
        {
            return;
        }

        foreach (var o in overrides)
        {
            if (o.RunAtMinute is int stored && ValidRunAt(stored) is null)
            {
                logger.LogWarning(
                    "Collector run time ignored: collector '{Collector}', {Scope} run time value {Value} is outside 0 to 1439 minutes after midnight (or -1 on a server), so it counts as not set.",
                    o.CollectorName, o.ServerId is int serverId ? "server id " + serverId.ToString(System.Globalization.CultureInfo.InvariantCulture) : "fleet-wide", stored);
            }
        }
    }

    /// <summary>
    /// The effective schedule for one collector on one server: a per-server override wins over a fleet-wide
    /// override (<c>server_id</c> NULL) wins over the <see cref="CollectorScheduleDefaults"/> code default,
    /// per column (a NULL override column falls through to the next level). Pure — unit-testable without a store.
    ///
    /// <para>#4938: the run time layers the same way, with one more rule. It comes from the run-time table, merged onto the
    /// rows by <see cref="MergeRunTimes"/> when the schedules load. The server's run time wins when it has one, else the
    /// fleet's, else none; -1 is "no fixed time" and, on the server's, stops the fleet's value. A value then applies only
    /// if the collector's effective interval is a whole number of days
    /// (<see cref="CollectorRunTime.AllowsRunAt"/>, on <see cref="CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes"/>
    /// so an on-load collector counts as daily); otherwise it resolves to none. That refusal is silent here because this
    /// runs every sweep: the warning is <see cref="LogDroppedRunTimes"/>, raised once per load.</para>
    /// </summary>
    public static EffectiveSchedule ResolveSchedule(string collectorName, int serverId, IReadOnlyList<ScheduleOverride> overrides) =>
        ResolveScheduleCore(collectorName, serverId, overrides, out _, out _);

    private static EffectiveSchedule ResolveScheduleCore(
        string collectorName, int serverId, IReadOnlyList<ScheduleOverride>? overrides, out int? droppedRunAt, out bool droppedFromServerRow)
    {
        var def = CollectorScheduleDefaults.All[collectorName];

        /* #4999: the rows are picked where every collection-health surface picks them, so a surface that judges a
           collector against its interval cannot pick a different row than the one this schedules it by. */
        var (perServer, fleet) = CollectorScheduleDefaults.SelectScheduleOverrides(collectorName, serverId, overrides);

        /* Sanitize operator-supplied overrides before they drive scheduling / a destructive purge: a
           negative frequency, a retention < 1 (0 would invert the purge cutoff and wipe the table), or a
           delta-family cadence past the gap-policy cap (#3532 — every cycle would exceed
           CollectorDeltaCalculator.DefaultMaxGapSeconds, re-baseline, and store a zero delta forever) is
           treated as "no override" and falls through to the next level. Defense in depth with the
           V17 CHECK constraints, the viewer editor's ValidateSchedule, and the DarlingRetention sink clamp. */
        /* #3896: the frequency rule lives in CollectorScheduleDefaults so the analysis pass bounds its
           latest-value reads by exactly the cadence this schedules the collector at. */
        /* #11009: a server_config row that sets a run time and no frequency resolves to on-load (daily), as it did before the
           default became hourly, so its run time is not dropped below. */
        var frequency = CollectorScheduleDefaults.ResolveScheduledFrequencyMinutes(collectorName, perServer, fleet);
        var retention = ValidRetention(perServer?.RetentionDays) ?? ValidRetention(fleet?.RetentionDays) ?? def.RetentionDays;
        /* No override row falls back to the collector's shared default enabled state — true for nearly
           every collector, but false for an opt-in one like long_query_completions (#1496). Falling back
           to def.DefaultEnabled (not a bare true) is what makes "reset to defaults" — which DELETES the
           override rows — return a default-off collector to OFF instead of silently re-enabling it. */
        var enabled = perServer?.Enabled ?? fleet?.Enabled ?? def.DefaultEnabled;

        var layered = ValidRunAt(perServer?.RunAtMinute);
        var fromServerRow = layered is not null;
        layered ??= ValidRunAt(fleet?.RunAtMinute);
        int? runAt = layered is >= 0 ? layered : null;
        droppedRunAt = null;
        droppedFromServerRow = false;
        if (runAt is not null && !CollectorRunTime.AllowsRunAt(CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(frequency)))
        {
            droppedRunAt = runAt;
            droppedFromServerRow = fromServerRow;
            runAt = null;
        }

        return new EffectiveSchedule(frequency, retention, enabled, runAt);
    }

    /// <summary>
    /// The effective FLEET-WIDE retention horizon for a collector (a per-server override can't apply to a
    /// shared-table purge): the fleet override (<c>server_id</c> NULL) <c>retention_days</c> if set, else the
    /// <see cref="CollectorScheduleDefaults"/> default. Pure. Feeds <see cref="DarlingRetention"/>.
    /// <para>#3653: this locates the fleet row; the RULE (valid override else default, where valid is the same
    /// <see cref="ValidRetention"/> bound) is <see cref="DarlingRetentionHorizons.ResolveFleetRetentionDays"/>
    /// in Storage, so the viewer's Performance Calendar — which cannot see this assembly — judges a day against
    /// the horizon this purge enforces rather than a re-derivation of it. One fleet row per collector exists
    /// (<c>ux_config_collector_schedules_fleet</c>), so first-match is the match.</para>
    /// </summary>
    public static int ResolveFleetRetentionDays(string collectorName, IReadOnlyList<ScheduleOverride> overrides)
    {
        int? fleetOverrideDays = null;
        if (overrides is not null)
        {
            foreach (var o in overrides)
            {
                if (o.ServerId is null
                    && string.Equals(o.CollectorName, collectorName, StringComparison.OrdinalIgnoreCase))
                {
                    fleetOverrideDays = o.RetentionDays;
                    break;
                }
            }
        }

        return DarlingRetentionHorizons.ResolveFleetRetentionDays(collectorName, fleetOverrideDays);
    }

    /// <summary>
    /// The effective per-collector database scope (#3477) for one collector on one server: the
    /// per-server row's <c>databases</c> if the column is NOT NULL, else the fleet row's, else
    /// unscoped — the same per-column layering <see cref="ResolveSchedule"/> applies, with the one
    /// array-specific reading layered on top: a NULL column falls through, an explicit EMPTY array is
    /// "no scope at this level" and STOPS the fall-through, which is how one server opts back out of
    /// a fleet-wide scope without naming every database it has. Returns the sanitized allow-list;
    /// empty = every database the server enumerates (today's behavior). Pure — unit-testable without
    /// a store. <c>excludedDatabases</c> is deliberately NOT consulted here: the exclusion wins
    /// downstream, inside the same enumeration statements, where the ENGINE compares both lists'
    /// names under one collation reality (<see cref="PerformanceMonitor.Collectors.DatabaseScopeFilter"/>).
    /// </summary>
    public static IReadOnlyList<string> ResolveDatabaseScope(string collectorName, int serverId, IReadOnlyList<ScheduleOverride>? overrides)
    {
        /* #8784: object_inventory and object_dependencies run under index_object_stats's scope, so the object list, the dependency list and the
           usage counters cover the same databases. */
        collectorName = PerformanceMonitor.Collectors.DatabaseScopeFilter.ScopeOwner(collectorName);

        ScheduleOverride? perServer = null;
        ScheduleOverride? fleet = null;
        if (overrides is not null)
        {
            foreach (var o in overrides)
            {
                if (!string.Equals(o.CollectorName, collectorName, StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                if (o.ServerId == serverId)
                {
                    perServer = o;
                }
                else if (o.ServerId is null)
                {
                    fleet = o;
                }
            }
        }

        var scope = perServer?.Databases ?? fleet?.Databases;
        if (scope is null || scope.Count == 0)
        {
            return Array.Empty<string>();
        }

        /* Sanitize the ValidRetention way: blank entries are hand-edit noise, not databases, and a
           list that sanitizes to nothing degrades to "no scope" — the direction that keeps
           collecting rather than silently collecting nothing on a row full of whitespace. */
        var names = new List<string>(scope.Count);
        foreach (var name in scope)
        {
            if (!string.IsNullOrWhiteSpace(name))
            {
                names.Add(name.Trim());
            }
        }

        return names;
    }

    /// <summary>A retention override is honored only when &gt;= 1 day; 0/negative would invert the purge
    /// cutoff and delete everything, so it degrades to "no override" (fall through to the default).</summary>
    private static int? ValidRetention(int? days) => days is int v && v >= 1 ? Math.Min(v, CollectorScheduleDefaults.MaxRetentionDays) : null;

    /* ---------------- helpers ---------------- */

    /// <summary>Npgsql rejects Kind=Utc against `timestamp`; store all timestamps naive-UTC.</summary>
    private static DateTime Naive(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    /// <summary>Parses the <c>delivery_mode</c>/<c>alert_delivery_mode_override</c> text ("Summary"/"PerEvent")
    /// to the enum; an unknown or empty value fails safe to <see cref="AlertNotificationMode.Summary"/>.</summary>
    private static AlertNotificationMode ParseDeliveryMode(string? value) =>
        Enum.TryParse<AlertNotificationMode>(value, ignoreCase: true, out var mode) ? mode : AlertNotificationMode.Summary;

    /// <summary>Parses a nullable per-server delivery override; null/empty = "inherit the global" (returns null).</summary>
    private static AlertNotificationMode? ParseDeliveryOverride(string? value) =>
        string.IsNullOrWhiteSpace(value) ? null : ParseDeliveryMode(value);

    private static void AddNullableText(NpgsqlCommand command, string? value) =>
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)value ?? DBNull.Value });

    private static void AddTextArray(NpgsqlCommand command, IEnumerable<string>? values) =>
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text,
            Value = (values ?? Enumerable.Empty<string>()).ToArray(),
        });

    private static List<string> ReadTextArray(NpgsqlDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? new List<string>() : reader.GetFieldValue<string[]>(ordinal).ToList();
}

/// <summary>One sparse <c>config_collector_schedules</c> row — NULL <c>ServerId</c> = fleet-wide.
/// <see cref="Databases"/> is the V125 per-collector allow-list (#3477): null = the column was NULL
/// (no scope at this level, fall through), an empty list = the EXPLICIT "no scope" that stops the
/// fall-through; the null/empty distinction is load-bearing and <see cref="StoreConfigProvider.ResolveDatabaseScope"/>
/// documents it. Defaulted so every pre-V125 construction reads as "no scope column written". <see cref="RunAtMinute"/>
/// is the V160 run time (#4938), carried here from <c>config_collector_run_times</c> by
/// <see cref="StoreConfigProvider.MergeRunTimes"/> and not read from this table: minutes after midnight on the server's
/// clock, -1 = no fixed time at this level (it stops a fleet-wide time), null = no run time at this level, which falls
/// through; defaulted for the same reason. <see cref="Enabled"/> is null only on the entry a run time makes for a scope and
/// collector that has no schedule row: such an entry sets no enabled state, so it falls through like the other nulls.</summary>
public sealed record ScheduleOverride(int? ServerId, string CollectorName, int? FrequencyMinutes, int? RetentionDays, bool? Enabled, IReadOnlyList<string>? Databases = null, int? RunAtMinute = null) : IScheduleFrequencyOverride;

/// <summary>One row of <c>config_collector_run_times</c> (#4938): a run time for a collector, fleet-wide when
/// <see cref="ServerId"/> is null. <see cref="RunAtMinute"/> is minutes after midnight on the server's clock, or -1 on a
/// server's row for "no fixed time on this server".</summary>
public sealed record RunTimeOverride(int? ServerId, string CollectorName, int RunAtMinute);

/// <summary>The resolved per-collector schedule (override layered on <see cref="CollectorScheduleDefaults"/>).
/// <see cref="RunAtMinute"/> is the collector's run time in minutes after midnight on the server's clock, or null when it
/// has none (#4938); a value is present only where the effective interval is a whole number of days.</summary>
public sealed record EffectiveSchedule(int FrequencyMinutes, int RetentionDays, bool Enabled, int? RunAtMinute = null);

/// <summary>One configured run time that resolves to none for a server, because the collector's effective interval there is
/// not a whole number of days (#4938). <see cref="FromServerRow"/> says which row set it: the server's or the fleet-wide one.</summary>
public sealed record DroppedRunTime(string CollectorName, int ServerId, string ServerName, int RunAtMinute, int IntervalMinutes, bool FromServerRow);

/// <summary>
/// The in-memory snapshot of the <c>config.*</c> tables the worker applies on a reload. Sub-configs are
/// fresh instances (not the darling.json ones), so <see cref="StoreConfigProvider.ApplyToConfig"/> can swap
/// them into the held <see cref="DarlingConfig"/> by reference.
/// </summary>
public sealed class StoreConfigView
{
    public long ConfigVersion { get; init; }

    /// <summary>
    /// The service-pause flag. Surfaced from config_service for completeness but NOT enforced in Stage 1 —
    /// gating the collection loop on it is Stage 2 (the command plane), where pause/resume becomes reachable.
    /// Nothing writes it in Stage 1 (no viewer/command path), so there is no operator-facing dormant toggle.
    /// </summary>
    public bool Paused { get; init; }

    public bool CapturePlans { get; init; }

    /// <summary>The #2167 backfill off switch (config_service, V58) — worker reads it live each backfill cycle.</summary>
    public bool QueryStoreBackfillEnabled { get; init; } = true;

    /// <summary>The #2164 per-database query_store text budget in MB (config_service, V59), already clamped.</summary>
    public int QueryStoreTextBudgetMb { get; init; } = 64;

    /// <summary>The V75 plan-content horizon (#2316): days a stored plan XML outlives its last sighting.
    /// 0 = disabled (the fact-coupled dimension horizon stands alone).</summary>
    public int PlanContentRetentionDays { get; init; } = 21;

    /// <summary>
    /// #6211: plans per database-hour and metric whose Query Store text and plan XML are fetched (config_service, V209), already clamped.
    /// 0 = every new plan, the behaviour before the setting.
    /// </summary>
    public int QueryStoreFetchTopN { get; init; } = QueryStoreFetchSelection.DefaultTopN;

    /// <summary>#8978: <c>config_service.query_text_trigram_index_enabled</c> (V274). NULL means darling.json's <c>queryTextTrigramIndexEnabled</c> governs.</summary>
    public bool? QueryTextTrigramIndexStoreValue { get; init; }

    /// <summary>#8978: <c>config_service.query_store_text_trigram_index_enabled</c> (V274). NULL means darling.json's <c>queryStoreTextTrigramIndexEnabled</c> governs.</summary>
    public bool? QueryStoreTextTrigramIndexStoreValue { get; init; }

    /// <summary>
    /// The per-session <c>statement_timeout</c> for the viewer and mcp roles, in seconds (#2357). Read
    /// clamped to [5,600]; 15 reproduces the constant it replaced. The provisioning DDL applies it, and that
    /// DDL re-runs on every managed start, so a change here reaches an existing install on its next restart.
    /// </summary>
    public int ComposeStatementTimeoutSeconds { get; init; } = 60;

    /// <summary>
    /// The #2171 plan-XML storage codec (config_service, V62), already normalized to 'gzip' or 'none'.
    /// 'gzip' (the default, unchanged behavior): the plan dim stores gzip bytes in query_plan_gz,
    /// 14.0x measured, and only the apps/MCP can read plans back. 'none': plain text into
    /// query_plan_xml - lz4 TOAST compresses at ~8.9x and any direct-SQL consumer (Grafana, report
    /// tooling) reads the column bare, no extension, no UDF. Existing rows are untouched either way;
    /// the readers' text-first-else-gz resolution covers every mix of eras and modes.
    /// </summary>
    public string PlanXmlCompression { get; init; } = "gzip";

    /// <summary>The #2170 fleet sweep width (config_service, V59), already clamped.</summary>
    public int MaxConcurrentSweeps { get; init; } = 4;

    public bool McpEnabled { get; init; }
    public int McpPort { get; init; }
    public bool WebEnabled { get; init; }
    public int WebPort { get; init; } = 5153;
    public AlertsConfig Alerts { get; init; } = new();
    public AnalysisConfig Analysis { get; init; } = new();
    public SmtpConfig Smtp { get; init; } = new();
    public WebhooksConfig Webhooks { get; init; } = new();

    /// <summary>#3598 (V131): the sparse notification routes, ordered by <c>route_id</c>. Empty on every store
    /// that has not authored one, which resolves every firing to the parent row exactly.</summary>
    public IReadOnlyList<NotificationRoute> NotificationRoutes { get; init; } = Array.Empty<NotificationRoute>();

    public IReadOnlyList<MonitoredServer> EnabledServers { get; init; } = Array.Empty<MonitoredServer>();
    public IReadOnlyList<ScheduleOverride> ScheduleOverrides { get; init; } = Array.Empty<ScheduleOverride>();
}
