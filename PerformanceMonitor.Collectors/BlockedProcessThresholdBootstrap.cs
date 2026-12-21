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
using System.Data.Common;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>What <see cref="BlockedProcessThresholdBootstrap.RunAsync"/> did for one ensure of the blocked-process session (#9743).</summary>
public enum BlockedProcessThresholdOutcome
{
    /// <summary>This server already refused the batch under these connection settings in this process. Nothing was sent to it.</summary>
    AlreadyRefused,

    /// <summary>The server read 0 and the batch set the threshold to 5 seconds.</summary>
    Configured,

    /// <summary>The server already had a threshold. The batch changed nothing.</summary>
    AlreadySet,

    /// <summary>The server answered the batch with a refusal (the login lacks ALTER SETTINGS, or the platform has no sp_configure for it, see <see cref="BlockedProcessThresholdBootstrap.IsRefusal"/>). It is not asked again under these connection settings.</summary>
    Refused,

    /// <summary>The batch failed with anything that is not the server's refusal: a timeout, a dropped connection, a deadlock victim, a lock timeout. That says nothing about the server's answer, so it is asked again on the next ensure.</summary>
    Transient,
}

/// <summary>The outcome of one <see cref="BlockedProcessThresholdBootstrap.RunAsync"/>, with the server's error when it was refused.</summary>
public readonly record struct BlockedProcessThresholdResult(BlockedProcessThresholdOutcome Outcome, DbException? Refusal = null);

/// <summary>
/// The refusal memory behind the blocked process threshold bootstrap, shared by Lite and Darling (#9743). The ensure sends
/// <c>sp_configure 'blocked process threshold (s)'</c> to a server that reads 0. A server that refuses it (AWS RDS, or a login
/// without ALTER SETTINGS) is asked and logged once per process, and once more after its connection settings change. A server
/// that did not refuse is read on every run, because the server behind an unchanged connection string can change under it
/// (an availability group listener that fails over to a replica whose threshold is 0).
///
/// <para>Only the server's own answer is remembered. <see cref="IsRefusal"/> lists those SQL Server error numbers: the permission
/// denials <see cref="SqlServerPermissionErrors.IsPermissionDenied"/> reads (15247 from sp_configure without ALTER SETTINGS, 229,
/// 262, 297, 300, 916 and 8189), 5812 (RECONFIGURE refused), 15123 (the option does not exist or is not advanced) and 2812
/// (sp_configure not found). AWS RDS answers with 15247 and 5812. Any other error (a deadlock victim 1205, a lock timeout 1222,
/// a command timeout, a dropped connection such as SNI 64 or 121) is retried on the next run, because remembering it would
/// switch blocked process reports off until the process restarts.</para>
/// </summary>
public sealed class BlockedProcessThresholdBootstrap
{
    private readonly ConcurrentDictionary<int, string> _refusedSettings = new();

    /// <summary>
    /// True when the SQL Server error number is the server's answer that it will not take the batch, not a fault of the moment.
    /// The permission denials come from <see cref="SqlServerPermissionErrors.IsPermissionDenied"/>, so the list cannot drift;
    /// 5812, 15123 and 2812 are specific to sp_configure and RECONFIGURE.
    /// </summary>
    public static bool IsRefusal(int sqlErrorNumber)
        => SqlServerPermissionErrors.IsPermissionDenied(sqlErrorNumber) || sqlErrorNumber is 5812 or 15123 or 2812;

    /// <summary>
    /// Sends the bootstrap batch unless the server already refused it with these connection settings. <paramref name="sendBatch"/>
    /// returns the threshold the server read before the batch ran, and 0 means the batch set it to 5 seconds. A server that
    /// answers is not recorded. An error that <see cref="IsRefusal"/> lists returns
    /// <see cref="BlockedProcessThresholdOutcome.Refused"/> and the server is not asked again. Any other database error is
    /// <see cref="BlockedProcessThresholdOutcome.Transient"/> and records nothing. This project has no SqlClient, so
    /// <paramref name="errorNumbersOf"/> is each host's reader of the error numbers. A non-database error propagates.
    /// </summary>
    public async Task<BlockedProcessThresholdResult> RunAsync(
        int serverId, string connectionSettings, Func<Task<int>> sendBatch, Func<DbException, IEnumerable<int>> errorNumbersOf)
    {
        var settingsKey = KeyOf(connectionSettings);
        if (_refusedSettings.TryGetValue(serverId, out var refused) && string.Equals(refused, settingsKey, StringComparison.Ordinal))
        {
            return new(BlockedProcessThresholdOutcome.AlreadyRefused);
        }

        try
        {
            var threshold = await sendBatch();
            return new(threshold == 0 ? BlockedProcessThresholdOutcome.Configured : BlockedProcessThresholdOutcome.AlreadySet);
        }
        catch (DbException ex) when (errorNumbersOf(ex).Any(IsRefusal))
        {
            _refusedSettings[serverId] = settingsKey;
            return new(BlockedProcessThresholdOutcome.Refused, ex);
        }
        catch (DbException)
        {
            return new(BlockedProcessThresholdOutcome.Transient);
        }
    }

    /// <summary>Forgets a server's refusal, so its next ensure sends the batch again. Called when the server is removed, so a re-added server is tried again.</summary>
    public void Forget(int serverId) => _refusedSettings.TryRemove(serverId, out _);

    /// <summary>
    /// The line logged when a server refuses the bootstrap: what failed, then the platform's remedy. AWS RDS has no sp_configure
    /// for this setting, so its remedy is the parameter group. Elsewhere the login lacks ALTER SETTINGS. Azure SQL Database never
    /// reaches the bootstrap, because its session is database-scoped. <paramref name="serverMessages"/> are the server's error
    /// messages in the order sent, which each host reads off its own exception (#9818).
    /// </summary>
    public static string RefusalMessage(CollectorTargetInfo target, IEnumerable<string> serverMessages)
    {
        var remedy = target.IsAwsRds
            ? "AWS RDS does not allow sp_configure for this setting: set 'blocked process threshold (s)' to 5 in the DB parameter group of the instance."
            : "Run sp_configure 'blocked process threshold (s)', 5 and RECONFIGURE on the server as a sysadmin (the grant script's threshold block does this), or grant the monitoring login ALTER SETTINGS so the service sets it itself.";

        return "Could not set 'blocked process threshold (s)' to 5 seconds, so blocked process reports are not raised and the blocked-process XE session stays empty. "
            + remedy
            + " Blocking is still captured by the DMV blocking snapshot. This is logged once per server until the service restarts or the server's connection settings change."
            + $" Detail: {RefusalDetail(serverMessages)}";
    }

    /// <summary>
    /// The server's answer as one line (#9818). A SqlException joins every error of the batch, and AWS RDS refuses sp_configure and
    /// RECONFIGURE twice, so the text carries the same two messages twice. Each distinct message is named once in the order sent,
    /// and a line break inside a message becomes a space.
    /// </summary>
    private static string RefusalDetail(IEnumerable<string> serverMessages)
    {
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var detail = new List<string>();
        foreach (var message in serverMessages)
        {
            var line = string.Join(' ', message.Split(LineBreaks, StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries));
            if (line.Length > 0 && seen.Add(line))
            {
                detail.Add(line);
            }
        }

        return string.Join(' ', detail);
    }

    private static readonly char[] LineBreaks = ['\r', '\n'];

    /* A connection string can carry a password, so the settings are kept as a hash. */
    private static string KeyOf(string connectionSettings) =>
        Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(connectionSettings)));
}
