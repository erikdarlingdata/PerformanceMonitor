/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using System.Xml;
using System.Xml.Linq;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// What each marked agent login ran (#14086), from the files of this install's own event session (<see cref="AgentActivityXeSession"/>).
/// A read resumes after the last buffer an earlier read finished.
/// </summary>
public sealed partial class AgentActivityCollector : CollectorDefinitionBase<AgentActivityCollector.Row>
{
    public static AgentActivityCollector Instance { get; } = new();

    private AgentActivityCollector()
    {
    }

    /// <summary>The state key of the <see cref="AgentActivityReplicas"/>. One value holds a position and what it depends on, so they are saved together.</summary>
    public const string ReplicasStateKey = "replicas";

    /// <summary>The state key of the filter the last run left the session with. Empty when no login is marked.</summary>
    public const string FilterStateKey = "session_filter";

    /// <summary>The state key of the newest <see cref="AgentActivityFinding"/>, which the self-alert reads.</summary>
    public const string FindingStateKey = "session_finding";

    /// <summary>The state key of the instance the last run left the session on. A listener can take a connection to another one.</summary>
    public const string InstanceStateKey = "session_instance";

    /// <summary>
    /// The state key of the name and start time of the instance the last run reached (#14115). Not <see cref="ServerEpoch.IdentityStateKey"/>,
    /// which readers of instance restarts take from every collector.
    /// </summary>
    public const string StampStateKey = "instance_stamp";

    /// <summary>The count of events the running session has dropped since it started.</summary>
    public const string DroppedEventsMeasurement = "dropped_events_since_session_start";

    /// <summary>Set on a run that ends while the session's files hold events that no read has reached (#14164).</summary>
    public const string HasMoreMeasurement = "agent_events_not_read_yet";

    /// <summary>The most events one run reads. More than one 4096 KB session's buffer can hold, so a full read always finishes a buffer.</summary>
    public const int MaxEventsPerRun = 10_000;

    private const string PoolReset = "sp_reset_connection";

    public sealed record Row(
        long IdentityId,
        DateTime EventTime,
        string EventType,
        string? DatabaseName,
        string? ClientAppName,
        string? ClientHostName,
        string? RequestTag,
        int? SessionId,
        string? ServerPrincipalName,
        string? SessionLoginName,
        string? ObjectName,
        string? StatementText,
        long? RowCount,
        long? DurationMicroseconds);

    /// <summary>A position in the session's files: <c>&lt;offset&gt;|&lt;file path&gt;</c>.</summary>
    public readonly record struct Bookmark(string File, long Offset)
    {
        public override string ToString() => Offset.ToString(CultureInfo.InvariantCulture) + "|" + File;

        public static Bookmark? Parse(string? value)
        {
            var bar = value?.IndexOf('|', StringComparison.Ordinal) ?? -1;
            return bar > 0
                && bar < value!.Length - 1
                && long.TryParse(value.AsSpan(0, bar), NumberStyles.None, CultureInfo.InvariantCulture, out var offset)
                    ? new Bookmark(value[(bar + 1)..], offset)
                    : null;
        }
    }

    public override string Name => "agent_activity";

    public override string TargetTable => "agent_activity";

    /// <summary>A plain table: only the marked logins' own statements, for the days its retention keeps.</summary>
    public override bool StaysPlainTable => true;

    /// <summary>Darling stores the identities and their activity. Lite has no twin.</summary>
    public override bool IsDarlingOnly => true;

    /// <summary>Each run reads the session's files on from the position kept for the instance it reached (#14144).</summary>
    public override bool ResumesFromStoredPosition => true;

    public override IReadOnlyList<string> StateKeys { get; } = [ReplicasStateKey, FilterStateKey, FindingStateKey, InstanceStateKey, StampStateKey];

    /// <summary>
    /// Not Azure SQL Database, where a session is database scoped, and not Managed Instance, where an event_file target takes only a
    /// blob container: https://learn.microsoft.com/sql/relational-databases/extended-events/targets-for-extended-events-in-sql-server
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target)
    {
        ArgumentNullException.ThrowIfNull(target);
        return !target.IsAzureSqlDb && !target.IsAzureManagedInstance && CollectorTargetInfo.XeSessionSupported(target);
    }

    /* 25717 is a bookmark whose file is gone, and 25722 one whose offset is no buffer's. Both are raised before a row is returned. */
    private const string ReadSql = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

BEGIN TRY
    SELECT /* PerformanceMonitorLite */ TOP (@max_events)
        x.file_name,
        x.file_offset,
        x.event_data,
        is_resumed =
            CONVERT
            (
                bit,
                CASE
                    WHEN @bookmark_file IS NULL
                    THEN 0
                    ELSE 1
                END
            )
    FROM sys.fn_xe_file_target_read_file
    (
        @file_pattern,
        NULL,
        @bookmark_file,
        @bookmark_offset
    ) AS x
    OPTION(RECOMPILE);
END TRY
BEGIN CATCH
    IF  @bookmark_file IS NULL
    OR  ERROR_NUMBER() NOT IN (25717, 25722)
    BEGIN
        THROW;
    END;

    SELECT /* PerformanceMonitorLite */ TOP (@max_events)
        x.file_name,
        x.file_offset,
        x.event_data,
        is_resumed = CONVERT(bit, 0)
    FROM sys.fn_xe_file_target_read_file
    (
        @file_pattern,
        NULL,
        NULL,
        NULL
    ) AS x
    OPTION(RECOMPILE);
END CATCH;";

    private const string NothingToReadSql = @"
SELECT /* PerformanceMonitorLite */
    file_name = CONVERT(nvarchar(260), NULL),
    file_offset = CONVERT(bigint, NULL),
    event_data = CONVERT(nvarchar(max), NULL),
    is_resumed = CONVERT(bit, NULL)
WHERE 1 = 0;";

    /// <summary>The file read, or with no marked login the drop of a session that an earlier mark left.</summary>
    public override CollectorQuery BuildQuery(CollectorContext context)
    {
        ArgumentNullException.ThrowIfNull(context);

        if (context.AgentLogins.Count == 0)
        {
            var drop = context.AlwaysOnSessionName is { } own ? AgentActivityXeSession.BuildDropIfExistsSql(own) + "\n" : string.Empty;
            return new CollectorQuery(drop + NothingToReadSql, new List<CollectorParameter>());
        }

        var stem = AgentActivityXeSession.FileStem(
            context.AlwaysOnSessionName ?? throw new InvalidOperationException(AgentActivityXeSession.NoSessionNameMessage),
            context.Target.IsAwsRds);
        var bookmark = Bookmark.Parse(context.AgentActivityReplicas.Current.Bookmark);
        return new CollectorQuery(ReadSql, new List<CollectorParameter>
        {
            new("@file_pattern", stem + "*.xel", CollectorParameterType.NVarChar260),
            new("@bookmark_file", bookmark?.File, CollectorParameterType.NVarChar260),
            new("@bookmark_offset", bookmark?.Offset, CollectorParameterType.BigInt),
            new("@max_events", MaxEventsPerRun, CollectorParameterType.BigInt),
        });
    }

    /// <summary>Changes what this run knows about the instance it reached, and stages it for the transaction of the run's rows.</summary>
    public static void StageReplica(CollectorContext context, AgentActivityReplica replica)
    {
        ArgumentNullException.ThrowIfNull(context);
        context.AgentActivityReplicas = context.AgentActivityReplicas.WithCurrent(replica);
        context.StagedItemState[ReplicasStateKey] = context.AgentActivityReplicas.Serialize();
    }

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("identity_id", CollectorColumnType.BigInt),
        new CollectorColumn("event_time", CollectorColumnType.Timestamp),
        new CollectorColumn("event_type", CollectorColumnType.Varchar),
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("client_app_name", CollectorColumnType.Varchar),
        new CollectorColumn("client_host_name", CollectorColumnType.Varchar),
        new CollectorColumn("request_tag", CollectorColumnType.Varchar),
        new CollectorColumn("session_id", CollectorColumnType.Integer),
        new CollectorColumn("server_principal_name", CollectorColumnType.Varchar),
        new CollectorColumn("session_login_name", CollectorColumnType.Varchar),
        new CollectorColumn("object_name", CollectorColumnType.Varchar),
        new CollectorColumn("statement_text", CollectorColumnType.Varchar),
        new CollectorColumn("row_count", CollectorColumnType.BigInt),
        new CollectorColumn("duration_microseconds", CollectorColumnType.BigInt),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(reader);
        ArgumentNullException.ThrowIfNull(context);

        var rows = new List<Row>();
        var scrub = context.BeginStatementScrub();
        Bookmark? finished = null;
        Bookmark? current = null;
        var rowsBeforeCurrent = 0;
        var events = 0;
        AgentActivityLeft? left = null;
        var files = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var replica = context.AgentActivityReplicas.Current;
        var start = Bookmark.Parse(replica.Bookmark);
        if (start is { } resumed)
        {
            files.Add(resumed.File);
        }

        IReadOnlyList<AgentLogin> logins = context.AgentLogins;
        (string File, int Period)? mapped = null;

        IReadOnlyList<AgentLogin> LoginsAt(string file, DateTime eventTime)
        {
            var at = (file, AgentLoginPeriod.IndexFor(replica.Periods, file, eventTime));
            if (at != mapped)
            {
                mapped = at;
                logins = AgentLoginPeriod.LoginsFor(replica.Periods, at.Item2, file, context.AgentLogins, context.AgentActivityOtherPeriods);
            }

            return logins;
        }

        /* A refused bookmark leaves an empty result set in front of the one that holds the events. */
        do
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                events++;
                var position = new Bookmark(reader.GetString(0), reader.GetInt64(1));
                if (position != current)
                {
                    finished = current;
                    current = position;
                    rowsBeforeCurrent = rows.Count;
                    files.Add(position.File);
                }

                /* A read that did not resume can return events an earlier one stored. The stored rows tell, because an unread event can be as
                   old as a stored one (#14167). */
                if (!reader.GetBoolean(3) && replica.RereadTo is null)
                {
                    replica = replica with { RereadTo = replica.Bookmark };
                }

                var row = Parse(
                    reader.GetString(2), time => LoginsAt(position.File, time), scrub.Text,
                    onStoredElsewhere: () => left ??= replica.Left ?? new((finished ?? start)?.ToString(), string.Empty, []));
                if (row is not null)
                {
                    rows.Add(row);
                }
            }
        }
        while (await reader.NextResultAsync(cancellationToken));

        /* The cap can stop inside a buffer, and a bookmark skips whole buffers, so the next run reads that buffer from its start. */
        var hasMore = events >= MaxEventsPerRun;
        if (hasMore && finished is not null)
        {
            rows.RemoveRange(rowsBeforeCurrent, rows.Count - rowsBeforeCurrent);
            current = finished;
        }

        if (current is { } reached)
        {
            StageReplica(context, replica with
            {
                Bookmark = reached.ToString(),
                Periods = AgentLoginPeriod.From(replica.Periods, reached.File, files),
                Left = left is null ? replica.Left
                    : left with { To = reached.ToString(), ServerIds = left.ServerIds.Union(context.AgentActivityReaders).ToList() },
                HasMore = hasMore,
            });
        }
        else if (replica.HasMore && context.AgentLogins.Count > 0)
        {
            /* With no login to read, the run reads no file, so the mark stays (#14167). */
            StageReplica(context, replica with { HasMore = false });
        }

        if (context.AgentActivityReplicas.HasMore)
        {
            context.Measure(HasMoreMeasurement, 1);
        }

        return rows;
    }

    /// <summary>One event as a row, or null for a connection pool reset, a login with no mark and one that another registration stores.</summary>
    public static Row? Parse(
        string eventXml, Func<DateTime, IReadOnlyList<AgentLogin>> loginsAt, Func<string, string?> scrub, Action? onStoredElsewhere = null)
    {
        ArgumentNullException.ThrowIfNull(loginsAt);
        ArgumentNullException.ThrowIfNull(scrub);

        /* Statement text can hold control characters, which SQL Server writes as references that a checking reader refuses. */
        using var xml = XmlReader.Create(new StringReader(eventXml), new XmlReaderSettings { CheckCharacters = false, DtdProcessing = DtdProcessing.Prohibit });
        var root = XElement.Load(xml);
        var values = root.Elements()
            .Where(static e => e.Attribute("name") is not null)
            .GroupBy(static e => (Kind: e.Name.LocalName, Name: e.Attribute("name")!.Value))
            .ToDictionary(static g => g.Key, static g => g.First().Element("value")?.Value.Replace("\0", string.Empty, StringComparison.Ordinal));
        string? Read(string kind, string name) => values.TryGetValue((kind, name), out var value) && !string.IsNullOrEmpty(value) ? value : null;
        long? Number(string kind, string name) => long.TryParse(Read(kind, name), NumberStyles.Integer, CultureInfo.InvariantCulture, out var number) ? number : null;

        var objectName = Read("data", "object_name");
        var loginName = Read("action", "session_server_principal_name");
        var eventTime = DateTime.SpecifyKind(
            DateTimeOffset.Parse(root.Attribute("timestamp")!.Value, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal).UtcDateTime,
            DateTimeKind.Unspecified);
        var logins = loginsAt(eventTime);
        var login = logins.FirstOrDefault(l => string.Equals(l.LoginName, loginName, StringComparison.Ordinal))
            ?? logins.FirstOrDefault(l => string.Equals(l.LoginName, loginName, StringComparison.OrdinalIgnoreCase));
        if (login is null || string.Equals(objectName, PoolReset, StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }

        if (login.StoredElsewhere)
        {
            onStoredElsewhere?.Invoke();
            return null;
        }

        var appName = Read("action", "client_app_name");
        var text = root.Attribute("name")!.Value == AgentActivityXeSession.ErrorEvent
            ? $"Error {Number("data", "error_number")}, severity {Number("data", "severity")}, state {Number("data", "state")}: {Read("data", "message")}"
            : Read("data", "batch_text") ?? Read("data", "statement");

        /* The filter for sensitive statements reads the whole text, so the cut comes after it. */
        var stored = text is null ? null : scrub(text);
        return new Row(
            login.IdentityId,
            eventTime,
            EventTypeOf(root.Attribute("name")!.Value),
            Read("action", "database_name"),
            appName,
            Read("action", "client_hostname"),
            RequestTagIn(appName),
            (int?)Number("action", "session_id"),
            Read("action", "server_principal_name"),
            loginName,
            objectName,
            stored is null ? null : Capped(stored),
            Number("data", "row_count"),
            Number("data", "duration"));
    }

    /// <summary>The stored <c>event_type</c> of a session event: batch, rpc or error.</summary>
    private static string EventTypeOf(string eventName) => eventName switch
    {
        AgentActivityXeSession.BatchEvent => "batch",
        AgentActivityXeSession.RpcEvent => "rpc",
        AgentActivityXeSession.ErrorEvent => "error",
        _ => eventName,
    };

    /* A cut inside a surrogate pair leaves half a character, which the store refuses. */
    private static string Capped(string text) =>
        text.Length <= AttentionCollector.MaxStatementTextLength ? text
        : text[..(AttentionCollector.MaxStatementTextLength - (char.IsHighSurrogate(text[AttentionCollector.MaxStatementTextLength - 1]) ? 1 : 0))];

    /// <summary>The investigation request id an agent puts in its application name as <c>request:42</c> or <c>request=42</c>, or null.</summary>
    public static string? RequestTagIn(string? applicationName) =>
        applicationName is not null && RequestTag().Match(applicationName) is { Success: true } match ? match.Groups[1].Value : null;

    [GeneratedRegex(@"\brequest[:=]([0-9]{1,19})\b", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex RequestTag();

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        ArgumentNullException.ThrowIfNull(row);
        ArgumentNullException.ThrowIfNull(writer);

        writer
            .Value(row.IdentityId)
            .Value(row.EventTime)
            .Value(row.EventType)
            .Value(row.DatabaseName)
            .Value(row.ClientAppName)
            .Value(row.ClientHostName)
            .Value(row.RequestTag)
            .Value(row.SessionId)
            .Value(row.ServerPrincipalName)
            .Value(row.SessionLoginName)
            .Value(row.ObjectName)
            .Value(row.StatementText)
            .Value(row.RowCount)
            .Value(row.DurationMicroseconds);
    }
}
