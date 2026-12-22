/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The T-SQL fragments every ring-buffer collector reads its target through (#5948). SQL Server writes <c>objectname</c> and
/// <c>indexname</c> of a <c>keylock</c> in an <c>xml_deadlock_report</c> WITHOUT escaping <c>&amp;</c>, so one deadlock on a name
/// like <c>a&amp;x</c> makes the whole ring buffer unparseable and a plain <c>TRY_CAST(target_data AS xml)</c> gives NULL.
/// <see cref="ParseSql"/> casts plainly, and on NULL protects the five named entities, escapes every other <c>&amp;</c> and
/// casts again. A numeric character reference becomes literal text under that pass. A buffer that still fails raises an error.
/// Usage: emit <see cref="ResolveAddressSql"/> once per batch, <see cref="DeclareSql"/> where the read runs, read
/// <c>@ring_text</c> and <c>@ring_session</c> through <see cref="TargetFromSql"/>, then <see cref="ParseSql"/>. No fragment
/// holds a brace, so each is safe in an interpolated string and a <c>string.Format</c> template.
/// </summary>
internal static class RingBufferXml
{
    /// <summary>
    /// #9517. Finds the session once per batch: <c>@xe_address</c> and <c>@xe_name</c>, both NULL when no session by that name
    /// runs. <paramref name="sessionName"/> is a literal already safe inside <c>N'...'</c>.
    /// </summary>
    public static string ResolveAddressSql(bool databaseScoped, string sessionName)
    {
        var sessions = databaseScoped ? "sys.dm_xe_database_sessions" : "sys.dm_xe_sessions";

        return $@"DECLARE
    @xe_address varbinary(8),
    @xe_name sysname;

SELECT
    @xe_address = xes.address,
    @xe_name = xes.name
FROM {sessions} AS xes
WHERE xes.name = N'{sessionName}'
OPTION(RECOMPILE);";
    }

    /// <summary>
    /// #9517. The <c>FROM ... WHERE</c> of one target read, by the address <see cref="ResolveAddressSql"/> found, with alias
    /// <c>xet</c>. An equality on <c>event_session_address</c> with a variable builds only that session's target rows. A name
    /// filter on a joined <c>sys.dm_xe_sessions</c> builds every running session's <c>target_data</c> first. A session not found
    /// or recreated since matches no row.
    /// </summary>
    public static string TargetFromSql(bool databaseScoped, string targetName)
    {
        var targets = databaseScoped ? "sys.dm_xe_database_session_targets" : "sys.dm_xe_session_targets";

        return $@"FROM {targets} AS xet
WHERE xet.event_session_address = @xe_address
AND   xet.target_name = N'{targetName}'";
    }

    /// <summary>The variables <see cref="ParseSql"/> reads (<c>@ring_text</c>, <c>@ring_session</c>) and the one it fills (<c>@ring_xml</c>).</summary>
    public const string DeclareSql = @"DECLARE
    @ring_text nvarchar(max),
    @ring_session sysname,
    @ring_xml xml;";

    /// <summary>
    /// Parses <c>@ring_text</c> into <c>@ring_xml</c>, escaping stray ampersands when the plain cast fails, and throws when
    /// the text still is not XML. <c>@ring_xml</c> stays NULL only when <c>@ring_text</c> is NULL (no such session target).
    /// </summary>
    public const string ParseSql = @"DECLARE
    @ring_characters bigint = LEN(@ring_text),
    @ring_parse_error nvarchar(1000),
    @ring_message nvarchar(2048);

SET @ring_xml = TRY_CAST(@ring_text AS xml);

/* #5948: SQL Server writes the objectname and indexname of a keylock in a deadlock graph without escaping
   an ampersand, so a table or index named a&x makes the whole buffer unparseable. Protect the five named entities,
   escape every other ampersand, restore the five, and cast again. A numeric character reference (&#...;) becomes
   literal text here, which changes the text but not the parse. */
IF  @ring_xml IS NULL
AND @ring_text IS NOT NULL
BEGIN
    SET @ring_text = REPLACE(@ring_text COLLATE Latin1_General_BIN2, N'&amp;', N'@@pm5948amp@@');
    SET @ring_text = REPLACE(@ring_text COLLATE Latin1_General_BIN2, N'&lt;', N'@@pm5948lt@@');
    SET @ring_text = REPLACE(@ring_text COLLATE Latin1_General_BIN2, N'&gt;', N'@@pm5948gt@@');
    SET @ring_text = REPLACE(@ring_text COLLATE Latin1_General_BIN2, N'&quot;', N'@@pm5948quot@@');
    SET @ring_text = REPLACE(@ring_text COLLATE Latin1_General_BIN2, N'&apos;', N'@@pm5948apos@@');
    SET @ring_text = REPLACE(@ring_text COLLATE Latin1_General_BIN2, N'&', N'&amp;');
    SET @ring_text = REPLACE(@ring_text COLLATE Latin1_General_BIN2, N'@@pm5948amp@@', N'&amp;');
    SET @ring_text = REPLACE(@ring_text COLLATE Latin1_General_BIN2, N'@@pm5948lt@@', N'&lt;');
    SET @ring_text = REPLACE(@ring_text COLLATE Latin1_General_BIN2, N'@@pm5948gt@@', N'&gt;');
    SET @ring_text = REPLACE(@ring_text COLLATE Latin1_General_BIN2, N'@@pm5948quot@@', N'&quot;');
    SET @ring_text = REPLACE(@ring_text COLLATE Latin1_General_BIN2, N'@@pm5948apos@@', N'&apos;');

    SET @ring_xml = TRY_CAST(@ring_text AS xml);

    IF @ring_xml IS NULL
    BEGIN
        /* TRY_CAST hides the reason, so ask for it once more with a plain CONVERT inside a TRY block. */
        BEGIN TRY
            SET @ring_xml = CONVERT(xml, @ring_text);
        END TRY
        BEGIN CATCH
            SET @ring_parse_error = LEFT(ERROR_MESSAGE(), 1000);
        END CATCH;

        IF @ring_xml IS NULL
        BEGIN
            SET @ring_message =
                CONCAT
                (
                    N'The ',
                    @ring_session,
                    N' ring buffer (',
                    @ring_characters,
                    N' characters) is not XML SQL Server can parse: ',
                    COALESCE(@ring_parse_error, N'no parse error was returned'),
                    N' No event can be read from it until the buffer clears; restarting the session clears it.'
                );

            THROW 50000, @ring_message, 1;
        END;
    END;
END;";

    /// <summary>
    /// #6441. Reads the truncation SQL Server writes on the parsed buffer, right after <see cref="ParseSql"/>, from the same
    /// <c>@ring_xml</c>. SQL Server cuts the target's XML at about 4 MB, marks <c>RingBufferTarget</c> <c>truncated="1"</c> and
    /// keeps the OLDEST events, so a watermarked read of a busy session stores 0 rows and records SUCCESS.
    /// </summary>
    public const string TruncationSql = @"DECLARE
    @ring_truncated bit,
    @ring_event_count bigint,
    @ring_events_visible bigint,
    @ring_newest_visible datetime2(7);

IF @ring_xml.exist('RingBufferTarget[@truncated = 1]') = 1
BEGIN
    SELECT
        @ring_truncated = 1,
        @ring_event_count = @ring_xml.value('(RingBufferTarget/@eventCount)[1]', 'bigint');

    SELECT
        @ring_events_visible = COUNT_BIG(*),
        @ring_newest_visible = MAX(rbe.evt.value('(@timestamp)[1]', 'datetime2(7)'))
    FROM @ring_xml.nodes('RingBufferTarget/event') AS rbe(evt);
END;";

    /// <summary>
    /// The three columns <see cref="MeasureTruncation"/> reads, as a select-list fragment (no leading comma). Safe where
    /// <see cref="TruncationSql"/> never ran (a gated branch): every value is NULL then and reads as not truncated.
    /// </summary>
    public const string TruncationColumnsSql = @"ring_truncated = CONVERT(bit, ISNULL(@ring_truncated, 0)),
    ring_events_hidden =
        CASE
            WHEN @ring_event_count > ISNULL(@ring_events_visible, 0)
            THEN @ring_event_count - ISNULL(@ring_events_visible, 0)
            ELSE CONVERT(bigint, 0)
        END,
    newest_visible_event_age_s =
        CASE
            WHEN @ring_newest_visible IS NULL THEN CONVERT(bigint, NULL)
            ELSE CONVERT(bigint, DATEDIFF(SECOND, @ring_newest_visible, SYSUTCDATETIME()))
        END";

    /// <summary>A trailing one-row result carrying <see cref="TruncationColumnsSql"/>, for a collector with no gate row to add them to.</summary>
    public const string TruncationSelectSql = @"SELECT
    " + TruncationColumnsSql + ";";

    /// <summary>
    /// #8146. Declares what the ring-buffer position reads fill. The collector assigns <c>@ring_position_session</c> from its
    /// session-name literal before the session fragments run.
    /// </summary>
    public const string PositionDeclareSql = @"DECLARE
    @ring_total bigint,
    @ring_held bigint,
    @ring_created datetime2(7),
    @ring_dropped bigint,
    @ring_limit bigint,
    @ring_position_session sysname;";

    /// <summary>
    /// #8146. Reads the target header off the parsed <c>@ring_xml</c>, right after <see cref="TruncationSql"/>. A NULL
    /// <c>@ring_xml</c> leaves both NULL. Needs <see cref="PositionDeclareSql"/>.
    /// </summary>
    public const string HeaderSql = @"SELECT
    @ring_total = @ring_xml.value('(RingBufferTarget/@totalEventsProcessed)[1]', 'bigint'),
    @ring_held = @ring_xml.value('(RingBufferTarget/@eventCount)[1]', 'bigint');";

    /// <summary>
    /// #8146. The session row for a server-scoped session named <c>@ring_position_session</c>. <c>max_events_limit</c> is 1000
    /// when the session carries no such field. Needs <see cref="PositionDeclareSql"/>.
    /// </summary>
    public const string SessionPositionServerSql = @"SELECT
    @ring_created = xes.create_time,
    @ring_dropped = xes.dropped_event_count
FROM sys.dm_xe_sessions AS xes
WHERE xes.name = @ring_position_session
OPTION(RECOMPILE);

SET @ring_limit = 1000;

SELECT
    @ring_limit = ISNULL(TRY_CONVERT(bigint, sesf.value), 1000)
FROM sys.server_event_sessions AS ses
JOIN sys.server_event_session_targets AS sest
  ON sest.event_session_id = ses.event_session_id
JOIN sys.server_event_session_fields AS sesf
  ON  sesf.event_session_id = sest.event_session_id
  AND sesf.object_id = sest.target_id
WHERE ses.name = @ring_position_session
AND   sest.name = N'ring_buffer'
AND   sesf.name = N'max_events_limit'
OPTION(RECOMPILE);";

    /// <summary>
    /// #8146. <see cref="SessionPositionServerSql"/> for a database-scoped session (Azure SQL Database), from the
    /// <c>sys.dm_xe_database_sessions</c> and <c>sys.database_event_session*</c> views.
    /// </summary>
    public const string SessionPositionDatabaseSql = @"SELECT
    @ring_created = xes.create_time,
    @ring_dropped = xes.dropped_event_count
FROM sys.dm_xe_database_sessions AS xes
WHERE xes.name = @ring_position_session
OPTION(RECOMPILE);

SET @ring_limit = 1000;

SELECT
    @ring_limit = ISNULL(TRY_CONVERT(bigint, sesf.value), 1000)
FROM sys.database_event_sessions AS ses
JOIN sys.database_event_session_targets AS sest
  ON sest.event_session_id = ses.event_session_id
JOIN sys.database_event_session_fields AS sesf
  ON  sesf.event_session_id = sest.event_session_id
  AND sesf.object_id = sest.target_id
WHERE ses.name = @ring_position_session
AND   sest.name = N'ring_buffer'
AND   sesf.name = N'max_events_limit'
OPTION(RECOMPILE);";

    /// <summary>
    /// The columns <see cref="RingBufferObservation.Read"/> reads, as a select-list fragment (no leading comma). Every value but
    /// the read time is NULL where the header or session fragments never ran.
    /// </summary>
    public const string PositionColumnsSql = @"ring_total = @ring_total,
    ring_held = @ring_held,
    ring_created = @ring_created,
    ring_dropped = @ring_dropped,
    ring_events_limit = @ring_limit,
    ring_read_at = SYSUTCDATETIME()";

    /* The labels the health reads parse back (PerformanceMonitor.Common.RingBufferTruncationNote holds the same three). These stay
       string literals, not aliases of the Common constants: CollectorMeasurementSeamTests resolves each Measure( label to a
       `const string NAME = "..."` in this file and cannot follow a reference to another type. RingBufferTruncationSignalTests
       asserts each equals its Common constant, and renders a note from these and parses it with the Common reader. */
    internal const string TruncatedMeasurement = "ring_buffer_truncated";
    internal const string EventsHiddenMeasurement = "ring_buffer_events_hidden";
    internal const string NewestVisibleAgeMeasurement = "newest_visible_event_age_s";

    /// <summary>
    /// Records the truncation columns at <paramref name="firstOrdinal"/> through <see cref="CollectorContext.Measure"/>.
    /// Writes nothing for a whole buffer. A reader with fewer columns is read as not truncated.
    /// </summary>
    public static void MeasureTruncation(System.Data.Common.DbDataReader reader, int firstOrdinal, CollectorContext context)
    {
        if (reader.FieldCount < firstOrdinal + 3
            || reader.IsDBNull(firstOrdinal)
            || !reader.GetBoolean(firstOrdinal))
        {
            return;
        }

        context.Measure(TruncatedMeasurement, 1);
        context.Measure(
            EventsHiddenMeasurement,
            reader.IsDBNull(firstOrdinal + 1) ? 0 : System.Math.Max(0, reader.GetInt64(firstOrdinal + 1)));
        context.Measure(
            NewestVisibleAgeMeasurement,
            reader.IsDBNull(firstOrdinal + 2) ? 0 : System.Math.Max(0, reader.GetInt64(firstOrdinal + 2)));
    }
}
