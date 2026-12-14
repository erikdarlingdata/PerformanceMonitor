/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// One Agent job tagged as maintenance for PerfCast (#10527): its kind and the server-local time it must finish by.
/// </summary>
/// <param name="Id">The row id.</param>
/// <param name="ServerId">The server the job runs on.</param>
/// <param name="JobName">The Agent job name as the user typed it, matched to job history without case.</param>
/// <param name="Kind">What the job does.</param>
/// <param name="MustFinishBy">The time of day on the server's local clock the job must finish by.</param>
/// <param name="CreatedBy">Who tagged it, from the caller's token identity.</param>
/// <param name="CreatedAt">When it was tagged (UTC).</param>
/// <param name="ModifiedBy">Who last changed it.</param>
/// <param name="ModifiedAt">When it was last changed (UTC).</param>
public sealed record PerfCastMaintenanceJob(
    long Id,
    int ServerId,
    string JobName,
    MaintenanceJobKind Kind,
    TimeOnly MustFinishBy,
    string CreatedBy,
    DateTime CreatedAt,
    string ModifiedBy,
    DateTime ModifiedAt)
{
    /// <summary>The engine's tag for this row.</summary>
    public MaintenanceJobTag ToTag() => new(JobName, Kind, MustFinishBy);
}

/// <summary>
/// V339 (#10527): <c>config.perfcast_maintenance_jobs</c>, per-server user configuration for PerfCast's maintenance
/// windows, and the one copy of the SQL over it. It mirrors <c>config.identity_capacity_exclusions</c>: an identity key,
/// a cascade on the server, a <c>lower()</c> unique index and the caller's identity on every write. No retention: a row
/// lives until it is removed or its server is.
///
/// <para>The key is the job name without case, because a job id changes when a deploy script drops and recreates the job.
/// A job dropped and recreated under the same name keeps its tag. An older build never reads the table, so rolling back
/// past this rung loses the tags and nothing else.</para>
/// </summary>
public static class PerfCastMaintenanceJobStore
{
    /// <summary>The store schema version that has the table.</summary>
    public const int Version = 339;

    /// <summary>The table, and the viewer probe's sentinel.</summary>
    public const string Table = "config.perfcast_maintenance_jobs";

    /// <summary>The longest job name a row holds: a SQL Server <c>sysname</c>.</summary>
    public const int MaxJobNameLength = 128;

    /// <summary>The kinds the table holds, as stored.</summary>
    public static readonly IReadOnlyList<string> KindNames = ["backup", "integrity_check", "index_maintenance", "other"];

    /// <summary>The DDL of the rung.</summary>
    public const string MigrationSql = """
CREATE TABLE IF NOT EXISTS config.perfcast_maintenance_jobs
(
    id bigint GENERATED ALWAYS AS IDENTITY,
    server_id integer NOT NULL,
    job_name text NOT NULL,
    job_kind text NOT NULL,
    must_finish_by time NOT NULL,
    created_by text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    modified_by text NOT NULL,
    modified_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT pk_perfcast_maintenance_jobs PRIMARY KEY (id),
    CONSTRAINT fk_perfcast_maintenance_jobs_server FOREIGN KEY (server_id)
        REFERENCES config.config_monitored_servers (server_id) ON DELETE CASCADE,
    CONSTRAINT ck_perfcast_maintenance_jobs_job_name CHECK (btrim(job_name) <> ''),
    CONSTRAINT ck_perfcast_maintenance_jobs_job_kind CHECK (job_kind IN ('backup', 'integrity_check', 'index_maintenance', 'other')),
    CONSTRAINT ck_perfcast_maintenance_jobs_created_by CHECK (btrim(created_by) <> ''),
    CONSTRAINT ck_perfcast_maintenance_jobs_modified_by CHECK (btrim(modified_by) <> '')
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_perfcast_maintenance_jobs_name
    ON config.perfcast_maintenance_jobs (server_id, lower(job_name));
""";

    private const string Columns =
        "j.id, j.server_id, j.job_name, j.job_kind, j.must_finish_by, j.created_by, j.created_at, j.modified_by, j.modified_at";

    /// <summary>A server's tags, by name. $1 server_id.</summary>
    public const string ReadSql = "SELECT " + Columns + " FROM config.perfcast_maintenance_jobs AS j WHERE j.server_id = $1 ORDER BY lower(j.job_name), j.id";

    /// <summary>The tag a name has, matched without case the way the unique index matches it. $1 server_id, $2 job name.</summary>
    public const string FindSql = "SELECT " + Columns + " FROM config.perfcast_maintenance_jobs AS j WHERE j.server_id = $1 AND lower(j.job_name) = lower($2)";

    /// <summary>Sets a job's tag: inserts it, or replaces the kind, the finish time and the name's spelling of the row the
    /// name already has. $1 server_id, $2 job name, $3 kind, $4 must finish by, $5 who.</summary>
    public const string UpsertSql = """
INSERT INTO config.perfcast_maintenance_jobs AS j (server_id, job_name, job_kind, must_finish_by, created_by, modified_by)
VALUES ($1, $2, $3, $4, $5, $5)
ON CONFLICT (server_id, lower(job_name)) DO UPDATE
SET job_name = EXCLUDED.job_name,
    job_kind = EXCLUDED.job_kind,
    must_finish_by = EXCLUDED.must_finish_by,
    modified_by = EXCLUDED.modified_by,
    modified_at = now()
RETURNING j.id, j.server_id, j.job_name, j.job_kind, j.must_finish_by, j.created_by, j.created_at, j.modified_by, j.modified_at
""";

    /// <summary>Removes a job's tag. $1 server_id, $2 job name, matched without case.</summary>
    public const string DeleteSql = "DELETE FROM config.perfcast_maintenance_jobs WHERE server_id = $1 AND lower(job_name) = lower($2)";

    /// <summary><see cref="FindSql"/> with the row locked to the end of the transaction, so the row a set replaces is the
    /// row it read (#10632). $1 server_id, $2 job name.</summary>
    public const string FindForUpdateSql = FindSql + " FOR UPDATE";

    /// <summary>Inserts a tag for a name that has none, and returns no row when the name has one. $1 server_id, $2 job
    /// name, $3 kind, $4 must finish by, $5 who.</summary>
    public const string InsertSql = """
INSERT INTO config.perfcast_maintenance_jobs AS j (server_id, job_name, job_kind, must_finish_by, created_by, modified_by)
VALUES ($1, $2, $3, $4, $5, $5)
ON CONFLICT (server_id, lower(job_name)) DO NOTHING
RETURNING j.id, j.server_id, j.job_name, j.job_kind, j.must_finish_by, j.created_by, j.created_at, j.modified_by, j.modified_at
""";

    /// <summary>Replaces one row's kind, finish time and the name's spelling. $1 id, $2 job name, $3 kind, $4 must finish
    /// by, $5 who.</summary>
    public const string UpdateByIdSql = """
UPDATE config.perfcast_maintenance_jobs AS j
SET job_name = $2,
    job_kind = $3,
    must_finish_by = $4,
    modified_by = $5,
    modified_at = now()
WHERE j.id = $1
RETURNING j.id, j.server_id, j.job_name, j.job_kind, j.must_finish_by, j.created_by, j.created_at, j.modified_by, j.modified_at
""";

    /// <summary>Removes a job's tag and returns the removed row. $1 server_id, $2 job name, matched without case.</summary>
    public const string DeleteReturningSql =
        "DELETE FROM config.perfcast_maintenance_jobs AS j WHERE j.server_id = $1 AND lower(j.job_name) = lower($2) RETURNING " + Columns;

    /// <summary>How many times <see cref="SetWithPreviousAsync"/> reads the name again when another set inserts it between
    /// the locking read and the insert.</summary>
    public const int MaxSetAttempts = 3;

    /// <summary>The stored text of a kind.</summary>
    public static string KindName(MaintenanceJobKind kind) => kind switch
    {
        MaintenanceJobKind.Backup => "backup",
        MaintenanceJobKind.IntegrityCheck => "integrity_check",
        MaintenanceJobKind.IndexMaintenance => "index_maintenance",
        _ => "other",
    };

    /// <summary>The kind a stored or typed text names, or null.</summary>
    public static MaintenanceJobKind? ParseKind(string? text) => text?.Trim().ToLowerInvariant() switch
    {
        "backup" => MaintenanceJobKind.Backup,
        "integrity_check" => MaintenanceJobKind.IntegrityCheck,
        "index_maintenance" => MaintenanceJobKind.IndexMaintenance,
        "other" => MaintenanceJobKind.Other,
        _ => null,
    };

    /// <summary>Why a typed job name cannot be stored, or null when it can: empty, longer than
    /// <see cref="MaxJobNameLength"/>, or holding a control character.</summary>
    public static string? JobNameProblem(string? jobName)
    {
        var name = jobName?.Trim();
        if (string.IsNullOrEmpty(name)) return "job_name is required.";
        if (name.Length > MaxJobNameLength)
            return string.Create(CultureInfo.InvariantCulture, $"job_name is {name.Length} characters, and an Agent job name holds at most {MaxJobNameLength}.");
        if (name.Any(char.IsControl)) return "job_name holds a control character, which an Agent job name cannot.";
        return null;
    }

    /// <summary>The time a typed "HH:mm" names, or null.</summary>
    public static TimeOnly? ParseFinishBy(string? text) =>
        TimeOnly.TryParseExact(text?.Trim(), "HH:mm", CultureInfo.InvariantCulture, DateTimeStyles.None, out var time) ? time : null;

    /// <summary>A server's tags.</summary>
    public static async Task<List<PerfCastMaintenanceJob>> ReadAsync(
        NpgsqlDataSource postgres, int serverId, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(ReadSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        return await ReadRowsAsync(command, cancellationToken);
    }

    /// <summary>The tag a name has on a server, or null. The name is trimmed and matched without case.</summary>
    public static async Task<PerfCastMaintenanceJob?> FindAsync(
        NpgsqlDataSource postgres, int serverId, string jobName, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(FindSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = (jobName ?? "").Trim() });
        return (await ReadRowsAsync(command, cancellationToken)).SingleOrDefault();
    }

    /// <summary>Sets a job's tag and returns the stored row. The name is trimmed. <paramref name="who"/> is the caller's
    /// token identity.</summary>
    public static async Task<PerfCastMaintenanceJob> SetAsync(
        NpgsqlDataSource postgres, int serverId, string jobName, MaintenanceJobKind kind, TimeOnly mustFinishBy, string who,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var problem = JobNameProblem(jobName);
        if (problem is not null) throw new ArgumentException(problem, nameof(jobName));
        ArgumentException.ThrowIfNullOrWhiteSpace(who);
        await using var command = postgres.CreateCommand(UpsertSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = jobName.Trim() });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = KindName(kind) });
        command.Parameters.Add(new NpgsqlParameter<TimeOnly> { TypedValue = mustFinishBy });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = who.Trim() });
        return (await ReadRowsAsync(command, cancellationToken)).Single();
    }

    /// <summary>
    /// Sets a job's tag and returns the stored row, the row it replaced (null when it inserted) and whether it wrote
    /// (#10632). The name is trimmed. <paramref name="who"/> is the caller's token identity. The name's row is read under
    /// its lock in the write's own transaction, so a set racing this one waits, and the row returned as replaced is the one
    /// this write replaced. A row that already holds the kind, finish time and spelling is not written.
    /// </summary>
    public static async Task<(PerfCastMaintenanceJob Stored, PerfCastMaintenanceJob? Previous, bool Changed)> SetWithPreviousAsync(
        NpgsqlDataSource postgres, int serverId, string jobName, MaintenanceJobKind kind, TimeOnly mustFinishBy, string who,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var problem = JobNameProblem(jobName);
        if (problem is not null) throw new ArgumentException(problem, nameof(jobName));
        ArgumentException.ThrowIfNullOrWhiteSpace(who);
        var name = jobName.Trim();
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        for (var attempt = 1; ; attempt++)
        {
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
            PerfCastMaintenanceJob? previous;
            await using (var find = Command(connection, transaction, FindForUpdateSql, commandTimeoutSeconds, serverId, name))
            {
                previous = (await ReadRowsAsync(find, cancellationToken)).SingleOrDefault();
            }

            if (previous is null)
            {
                PerfCastMaintenanceJob? inserted;
                await using (var insert = Command(connection, transaction, InsertSql, commandTimeoutSeconds, serverId, name, KindName(kind), mustFinishBy, who.Trim()))
                {
                    inserted = (await ReadRowsAsync(insert, cancellationToken)).SingleOrDefault();
                }

                if (inserted is not null)
                {
                    await transaction.CommitAsync(cancellationToken);
                    return (inserted, null, true);
                }

                /* Another set inserted the name after the locking read found none: read it again, locked. */
                await transaction.RollbackAsync(cancellationToken);
                if (attempt >= MaxSetAttempts)
                {
                    throw new InvalidOperationException(string.Create(CultureInfo.InvariantCulture,
                        $"The tag for job '{name}' changed under {MaxSetAttempts} attempts to set it. Nothing was changed."));
                }
                continue;
            }

            if (previous.Kind == kind && previous.MustFinishBy == mustFinishBy && string.Equals(previous.JobName, name, StringComparison.Ordinal))
            {
                await transaction.CommitAsync(cancellationToken);
                return (previous, previous, false);
            }

            PerfCastMaintenanceJob updated;
            await using (var update = Command(connection, transaction, UpdateByIdSql, commandTimeoutSeconds, previous.Id, name, KindName(kind), mustFinishBy, who.Trim()))
            {
                updated = (await ReadRowsAsync(update, cancellationToken)).Single();
            }

            await transaction.CommitAsync(cancellationToken);
            return (updated, previous, true);
        }
    }

    /// <summary>Removes a job's tag and returns the removed row, or null when the name has no tag (#10632). The name is
    /// trimmed and matched without case.</summary>
    public static async Task<PerfCastMaintenanceJob?> RemoveReturningAsync(
        NpgsqlDataSource postgres, int serverId, string jobName, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(DeleteReturningSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = (jobName ?? "").Trim() });
        return (await ReadRowsAsync(command, cancellationToken)).SingleOrDefault();
    }

    private static NpgsqlCommand Command(NpgsqlConnection connection, NpgsqlTransaction transaction, string sql, int timeout, params object[] values)
    {
        var command = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = timeout };
        foreach (var value in values)
        {
            NpgsqlParameter parameter = value switch
            {
                int i => new NpgsqlParameter<int> { TypedValue = i },
                long l => new NpgsqlParameter<long> { TypedValue = l },
                TimeOnly t => new NpgsqlParameter<TimeOnly> { TypedValue = t },
                string s => new NpgsqlParameter<string> { TypedValue = s },
                _ => throw new ArgumentException("Unsupported parameter type " + value.GetType().Name, nameof(values)),
            };
            command.Parameters.Add(parameter);
        }
        return command;
    }

    /// <summary>Removes a job's tag; true when a row was removed.</summary>
    public static async Task<bool> RemoveAsync(
        NpgsqlDataSource postgres, int serverId, string jobName, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(DeleteSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = (jobName ?? "").Trim() });
        return await command.ExecuteNonQueryAsync(cancellationToken) > 0;
    }

    private static async Task<List<PerfCastMaintenanceJob>> ReadRowsAsync(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        var rows = new List<PerfCastMaintenanceJob>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PerfCastMaintenanceJob(
                reader.GetInt64(0),
                reader.GetInt32(1),
                reader.GetString(2),
                ParseKind(reader.GetString(3)) ?? MaintenanceJobKind.Other,
                reader.GetFieldValue<TimeOnly>(4),
                reader.GetString(5),
                reader.GetFieldValue<DateTime>(6),
                reader.GetString(7),
                reader.GetFieldValue<DateTime>(8)));
        }
        return rows;
    }
}
