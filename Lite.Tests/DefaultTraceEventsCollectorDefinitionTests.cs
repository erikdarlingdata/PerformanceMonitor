/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Lite.Tests.Helpers;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// Pins the cross-SKU parity contract of the shared default_trace_events collector definition (the built-in
/// Default Trace read via sys.fn_trace_gettable): the server-side rollover-file read with the base-path
/// normalization, the CURATED event set and its must-handles — the config-change event CLASSES dropped
/// (Darling's config-snapshot diff owns WHAT changed) while the sp_configure ErrorLog line (msg 15457) is
/// kept outside every database predicate (the trace's StartTime owns WHEN, #3740), the auto-grow/shrink
/// stall gate, the tempdb / _WA_ DDL exclusions — the event_time watermark with its all-history FIRST-run cutoff (NOT the XE collectors'
/// 10-minute fallback), the collect-everywhere-but-Azure-SQL-DB AppliesTo, the per-server excluded-database
/// splice, the 21-column payload, and the null-tolerant ReadAsync/WritePayload. An intentional change to any
/// of these must consciously update this test.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class DefaultTraceEventsCollectorDefinitionTests
{
    private static readonly RecordingCollectorDeltaCalculator s_deltas = new();

    private static CollectorContext MakeContext(
        bool isAzureSqlDb = false,
        bool isAzureManagedInstance = false,
        DateTime? watermark = null,
        DateTime? collectionTime = null,
        string[]? excludedDatabases = null,
        bool hasCollectedBefore = false,
        bool collectSchemaChanges = true,
        string? lastTraceFilePath = null)
        => new()
        {
            State = lastTraceFilePath is null
                ? CollectorContext.NoState
                : new Dictionary<string, string>(StringComparer.Ordinal)
                {
                    [DefaultTraceEventsCollector.LastTraceFilePathStateKey] = lastTraceFilePath,
                },
            ServerId = 42,
            ServerName = "test-server",
            CollectionTime = collectionTime ?? new DateTime(2026, 7, 9, 12, 0, 0, DateTimeKind.Utc),
            Deltas = s_deltas,
            Target = new CollectorTargetInfo { IsAzureSqlDb = isAzureSqlDb, IsAzureManagedInstance = isAzureManagedInstance },
            Watermark = watermark,
            HasCollectedBefore = hasCollectedBefore,
            ExcludedDatabases = excludedDatabases ?? Array.Empty<string>(),
            CollectSchemaChangeEvents = collectSchemaChanges,
        };

    [Fact]
    public void Identity_Pinned()
    {
        Assert.Equal("default_trace_events", DefaultTraceEventsCollector.Instance.Name);
        Assert.Equal("default_trace_events", DefaultTraceEventsCollector.Instance.TargetTable);
        Assert.Equal("default_trace_event_id", DefaultTraceEventsCollector.Instance.PrefixIdColumnName);
        Assert.Equal("event_time", DefaultTraceEventsCollector.Instance.WatermarkColumn);
    }

    [Fact]
    public void BuildQuery_ReadsDefaultTraceViaFnTraceGettable_ServerSide()
    {
        var text = DefaultTraceEventsCollector.Instance.BuildQuery(MakeContext()).Text;

        Assert.Contains("sys.traces", text, StringComparison.Ordinal);
        Assert.Contains("sys.fn_trace_gettable", text, StringComparison.Ordinal);
        Assert.Contains("sys.trace_events", text, StringComparison.Ordinal);
        /* Base-path normalization so ALL rollover files are read on the FALLBACK arm (strip _NN,
           re-append the extension) — over the captured @current_trace_path, not a second read of
           t.path, so the path stored for the next cycle is the file this read used (#1962). */
        Assert.Contains("REVERSE(@current_trace_path)", text, StringComparison.Ordinal);
        Assert.Contains("ELSE t.max_files", text, StringComparison.Ordinal);
        Assert.Contains("t.is_default = 1", text, StringComparison.Ordinal);
        Assert.Contains("t.status = 1", text, StringComparison.Ordinal);
        /* #5644 W6: the bound is CONVERTed to datetime so it compares like for like with ft.StartTime. A bare datetime2
           parameter holding 10:49:13.643 sits BELOW the trace's own 10:49:13.6433333 (datetime ticks in 1/300 s),
           so `>` held the newest stored event true on every poll and stored it again until a newer event came. The bound is
           `>=` so an event the trace flushes into the watermark's own tick after a poll is read; ReadAsync drops the stored
           rows of that tick by EventSequence (see the WatermarkTick tests). */
        Assert.Contains(
            "ft.StartTime >= CONVERT(datetime, COALESCE(@cutoff_time, DATEADD(HOUR, -24, SYSDATETIME())))",
            text, StringComparison.Ordinal);
        Assert.Contains("SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED", text, StringComparison.Ordinal);
        Assert.Contains("OPTION(RECOMPILE, MAXDOP 1)", text, StringComparison.Ordinal);
    }

    [Fact]
    public void ObjectDdl_KeepsTheCommitRowOnly_NotTheBeginAndCommitPair()
    {
        /* #5644 W6: SQL Server writes Object:Created/Altered/Deleted twice, EventSubClass 0 (Begin) and 1 (Commit). */
        var text = DefaultTraceEventsCollector.Instance.BuildQuery(MakeContext()).Text;
        var ddl = text.IndexOf("te.name IN (N'Object:Created', N'Object:Altered', N'Object:Deleted')", StringComparison.Ordinal);
        var subclass = text.IndexOf("AND ISNULL(ft.EventSubClass, 1) = 1", StringComparison.Ordinal);

        Assert.True(ddl > 0 && subclass > ddl, "the Commit-only predicate must follow the Object DDL names, inside the same arm");
    }

    [Fact]
    public void BuildQuery_RolloverPathStrip_FallsBackToBasePath_WhenNoUnderscore()
    {
        /* SQL Server on Linux names the initial trace file without a rollover suffix (log.trc, not
           log_1.trc). An unconditional strip finds no underscore, so LEFT takes the full path and
           the re-appended extension doubles it (log.trc.trc), and fn_trace_gettable errors on the
           nonexistent file. The CASE must fall back to the base t.path when CHARINDEX finds no underscore. */
        var text = DefaultTraceEventsCollector.Instance.BuildQuery(MakeContext()).Text;

        Assert.Contains("WHEN CHARINDEX(N'_', REVERSE(@current_trace_path)) > 0", text, StringComparison.Ordinal);
        Assert.Contains("ELSE @current_trace_path", text, StringComparison.Ordinal);
    }

    [Fact]
    public void BuildQuery_RolloverPathStrip_OnlyStripsUnderscoresInTheFilename()
    {
        /* A trace DIRECTORY containing an underscore with an unsuffixed file (#1636:
           /var/opt/my_sql/log/log.trc) must NOT strip — the last underscore has to sit AFTER the
           last path separator (either family, since targets are Windows and Linux) to count as a
           rollover suffix. Otherwise LEFT cuts at the directory underscore and produces a
           nonexistent path (/var/opt/my.trc → Msg 19049). */
        var text = DefaultTraceEventsCollector.Instance.BuildQuery(MakeContext()).Text;

        Assert.Contains(
            @"AND (CHARINDEX(N'\', REVERSE(@current_trace_path)) = 0 OR CHARINDEX(N'_', REVERSE(@current_trace_path)) < CHARINDEX(N'\', REVERSE(@current_trace_path)))",
            text, StringComparison.Ordinal);
        Assert.Contains(
            "AND (CHARINDEX(N'/', REVERSE(@current_trace_path)) = 0 OR CHARINDEX(N'_', REVERSE(@current_trace_path)) < CHARINDEX(N'/', REVERSE(@current_trace_path)))",
            text, StringComparison.Ordinal);
    }

    [Fact]
    public void BuildQuery_CapturesTheCuratedEventSet()
    {
        var text = DefaultTraceEventsCollector.Instance.BuildQuery(MakeContext()).Text;

        Assert.Contains("Server Memory Change", text, StringComparison.Ordinal);
        Assert.Contains("Data File Auto Grow", text, StringComparison.Ordinal);
        Assert.Contains("Log File Auto Grow", text, StringComparison.Ordinal);
        Assert.Contains("Data File Auto Shrink", text, StringComparison.Ordinal);
        Assert.Contains("Log File Auto Shrink", text, StringComparison.Ordinal);
        Assert.Contains("N'ErrorLog'", text, StringComparison.Ordinal);
        Assert.Contains("N'Object:Created'", text, StringComparison.Ordinal);
        Assert.Contains("N'Object:Altered'", text, StringComparison.Ordinal);
        Assert.Contains("N'Object:Deleted'", text, StringComparison.Ordinal);
        Assert.Contains("N'Audit Change Audit Event'", text, StringComparison.Ordinal);
        Assert.Contains("N'Audit DBCC Event'", text, StringComparison.Ordinal);
        Assert.Contains("N'Audit Server Alter Trace Event'", text, StringComparison.Ordinal);

        /* The auto-grow/shrink stall gate (over one second) and the noise exclusions. */
        Assert.Contains("ISNULL(ft.Duration, 0) > 1000000", text, StringComparison.Ordinal);
        Assert.Contains("ISNULL(ft.DatabaseID, 0) NOT IN (1, 3, 4)", text, StringComparison.Ordinal); /* master/model/msdb */
        Assert.Contains("< 32761", text, StringComparison.Ordinal);                                   /* AG system DBs */
        Assert.Contains("ISNULL(ft.DatabaseID, 0) <> 2", text, StringComparison.Ordinal);             /* tempdb DDL */
        Assert.Contains("NOT LIKE N'[_]WA[_]%'", text, StringComparison.Ordinal);                     /* auto-stats DDL */
    }

    [Fact]
    public void BuildQuery_DropsTheConfigChangeSlice_DarlingSnapshotDiffOwnsIt()
    {
        /* Must-handle: the config-change event CLASSES (Server / Database Configuration Change, Alter Database)
           the Dashboard collector included are DROPPED here so Darling's server/database/trace-flag change
           tracking (the config-snapshot diff) is not double-counted — the diff owns WHAT changed (the real
           old → new values). #3740 did not reopen that slice: the WHEN comes from the ErrorLog row the
           sp_configure line already produces, pinned separately below. */
        var text = DefaultTraceEventsCollector.Instance.BuildQuery(MakeContext()).Text;

        Assert.DoesNotContain("Configuration Change", text, StringComparison.Ordinal);
        Assert.DoesNotContain("Alter Database", text, StringComparison.Ordinal);
    }

    /// <summary>
    /// #3740: the sp_configure line (msg 15457, an ErrorLog write) is the one row in the store that saw a
    /// server-setting change HAPPEN — <c>server_config</c> is captured on connect and can only say when the
    /// new value was first observed — and the <c>CONFIG_CHANGED</c> attribution anchors on its StartTime. It
    /// has to survive the collector's database predicates, because the trace stamps an ErrorLog event with
    /// the SESSION's database context: measured on SQL Server 2022, <c>sp_configure</c> from <c>master</c>
    /// yields <c>DatabaseID = 1</c> (which the master/model/msdb exclusion dropped before this change) and from
    /// a user database yields that database's id (which the per-server excluded-database splice could drop).
    /// The keep is an OR arm ABOVE both predicates, keyed on the message number rather than the text —
    /// <c>Error = 15457</c> is populated on the row and is language-independent, while the TextData is the
    /// raw error-log line (timestamp, spid, then the message). The other categories still sit under both
    /// predicates: with a database excluded, its Object DDL is still dropped and its 15457 line is still kept.
    /// </summary>
    [Fact]
    public void BuildQuery_KeepsTheReconfigureLine_OutsideEveryDatabasePredicate()
    {
        var text = Lf(DefaultTraceEventsCollector.Instance.BuildQuery(
            MakeContext(excludedDatabases: new[] { "ReportingDB" })).Text);

        const string keep = "(te.name = N'ErrorLog' AND ft.Error = 15457)";
        Assert.Contains(keep, text, StringComparison.Ordinal);

        /* The keep is the FIRST arm of the OR that follows the StartTime bound, and every database predicate
           sits AFTER it — inside the other arm — so none of them can reach the 15457 row. */
        var startTime = text.IndexOf("ft.StartTime >= CONVERT(datetime, ", StringComparison.Ordinal);
        var keepAt = text.IndexOf(keep, StringComparison.Ordinal);
        var systemDbs = text.IndexOf("ISNULL(ft.DatabaseID, 0) NOT IN (1, 3, 4)", StringComparison.Ordinal);
        var agDbs = text.IndexOf("ISNULL(ft.DatabaseID, 0) < 32761", StringComparison.Ordinal);
        var excluded = text.IndexOf("(ft.DatabaseName IS NULL OR ft.DatabaseName NOT IN (@excl_db_0))", StringComparison.Ordinal);
        var curatedErrorLog = text.IndexOf("(te.name = N'ErrorLog')", StringComparison.Ordinal);
        Assert.True(startTime > 0 && keepAt > startTime, "the 15457 keep must follow the StartTime bound");
        Assert.True(systemDbs > keepAt, "the master/model/msdb exclusion must sit after (inside the other arm of) the 15457 keep");
        Assert.True(agDbs > keepAt, "the contained-AG exclusion must sit after the 15457 keep");
        Assert.True(excluded > keepAt, "the per-server excluded-database splice must sit after the 15457 keep");
        Assert.True(curatedErrorLog > excluded, "the curated ErrorLog arm (all severities, database-gated) still exists under the predicates");

        /* The OR arm shape, byte-exact: the keep, then the predicate-gated curated set. */
        Assert.Contains(
            "    " + keep + "\n    OR\n    (\n"
            + "        ISNULL(ft.DatabaseID, 0) < 32761 /*exclude contained AG system databases*/\n"
            + "        AND (ft.DatabaseName IS NULL OR ft.DatabaseName NOT IN (@excl_db_0))\n"
            + "        AND\n        (\n"
            + "            ISNULL(ft.DatabaseID, 0) NOT IN (1, 3, 4) /*master, model, msdb*/\n",
            text, StringComparison.Ordinal);

        /* Exactly ONE 15457 arm: the keep is not also spliced into the curated set (which would make it
           database-gated again on that path and count the row twice in a reviewer's head). */
        Assert.Single(System.Text.RegularExpressions.Regex.Matches(text, System.Text.RegularExpressions.Regex.Escape("ft.Error = 15457")));
    }

    [Fact]
    public void BuildQuery_Watermark_AndFirstRunGuard_TrueFirstRunVsArchivalEmpty()
    {
        /* Steady state: the watermark is used verbatim. */
        var watermark = new DateTime(2026, 7, 9, 11, 55, 0, DateTimeKind.Utc);
        var withWatermark = DefaultTraceEventsCollector.Instance.BuildQuery(MakeContext(watermark: watermark));
        var cutoff = withWatermark.Parameters.Single(p => p.Name == "@cutoff_time");
        Assert.Equal(watermark, cutoff.Value);
        Assert.Equal(CollectorParameterType.DateTime2, cutoff.Type);

        var collectionTime = new DateTime(2026, 7, 9, 12, 0, 0, DateTimeKind.Utc);

        /* TRUE first run (no watermark, never succeeded): collect EVERYTHING still on disk — a far-past
           sentinel, NOT the XE collectors' collectionTime.AddMinutes(-10). */
        var firstRun = DefaultTraceEventsCollector.Instance.BuildQuery(
            MakeContext(collectionTime: collectionTime, hasCollectedBefore: false));
        var firstCutoff = (DateTime)firstRun.Parameters.Single(p => p.Name == "@cutoff_time").Value!;
        Assert.Equal(new DateTime(1900, 1, 1, 0, 0, 0, DateTimeKind.Utc), firstCutoff);
        Assert.NotEqual(collectionTime.AddMinutes(-10), firstCutoff);

        /* Archival-emptied hot store (no watermark, but HAS succeeded before): a BOUNDED recent window
           (24 h), NEVER all-history — so we don't re-scan .trc events already in the parquet archive, which
           v_default_trace_events (hot UNION parquet, no dedup) would double-count. The Dashboard's guard.

           The bound is NOT bound from the host: @cutoff_time is NULL on this branch and the query's COALESCE
           derives it from SYSDATETIME(), because ft.StartTime is the monitored server's local wall clock. A
           host-UTC bound here delivers 17 hours at UTC-7 and 34 at UTC+10 instead of 24 — a silent hole in
           trace history on one side and the very parquet double-count this branch exists to prevent on the
           other. Asserting NULL is what makes that non-negotiable: any host clock reintroduced here has to
           put a value back in this parameter. */
        var archivalEmpty = DefaultTraceEventsCollector.Instance.BuildQuery(
            MakeContext(collectionTime: collectionTime, hasCollectedBefore: true));
        var boundedCutoff = archivalEmpty.Parameters.Single(p => p.Name == "@cutoff_time");
        Assert.Null(boundedCutoff.Value);
        Assert.Equal(CollectorParameterType.DateTime2, boundedCutoff.Type);
        Assert.Contains(
            "COALESCE(@cutoff_time, DATEADD(HOUR, -24, SYSDATETIME()))",
            archivalEmpty.Text, StringComparison.Ordinal);

        /* And the other two branches still bind a value, so the COALESCE never reaches the server clock for
           them: the watermark is already server-local, and the first-run sentinel is far-past. */
        Assert.NotNull(withWatermark.Parameters.Single(p => p.Name == "@cutoff_time").Value);
        Assert.NotNull(firstRun.Parameters.Single(p => p.Name == "@cutoff_time").Value);
    }

    [Fact]
    public void BuildQuery_ExcludedDatabases_IsNullSafe_KeepsServerLevelEvents()
    {
        var noExclusion = DefaultTraceEventsCollector.Instance.BuildQuery(MakeContext());
        Assert.DoesNotContain("@excl_db_0", noExclusion.Text, StringComparison.Ordinal);
        Assert.Equal(5, noExclusion.Parameters.Count); /* @cutoff_time + @last_trace_path + @last_trace_start + @last_event_sequence + @include_object_ddl */

        var withExclusion = DefaultTraceEventsCollector.Instance.BuildQuery(
            MakeContext(excludedDatabases: new[] { "ReportingDB", "ScratchDB" }));

        /* NULL-safe: a server-level event with a NULL DatabaseName (Server Memory Change, server-scoped
           audit/ErrorLog) is KEPT — a bare `NOT IN` would evaluate NULL to UNKNOWN and silently drop the
           whole category whenever any database is excluded. */
        Assert.Contains(
            "AND (ft.DatabaseName IS NULL OR ft.DatabaseName NOT IN (@excl_db_0, @excl_db_1))",
            withExclusion.Text, StringComparison.Ordinal);
        Assert.DoesNotContain("AND ft.DatabaseName NOT IN", withExclusion.Text, StringComparison.Ordinal); /* never the bare form */
        Assert.Equal(7, withExclusion.Parameters.Count); /* the five above + two excluded names */
        Assert.Contains(withExclusion.Parameters, p => p.Name == "@excl_db_0" && (string?)p.Value == "ReportingDB");
        Assert.Contains(withExclusion.Parameters, p => p.Name == "@excl_db_1" && (string?)p.Value == "ScratchDB");
    }

    [Fact]
    public void BuildQuery_ObjectDdlGate_OnByDefault_SuppressedWhenFlagOff()
    {
        /* Default (CollectSchemaChangeEvents = true — Lite's unchanged behavior): the Object DDL slice is
           gated ON via a bound @include_object_ddl = 1, so Object:Created/Altered/Deleted events are collected. */
        var on = DefaultTraceEventsCollector.Instance.BuildQuery(MakeContext());
        Assert.Contains("@include_object_ddl = 1", on.Text, StringComparison.Ordinal);
        var onParameter = on.Parameters.Single(p => p.Name == "@include_object_ddl");
        Assert.Equal(1, onParameter.Value);
        Assert.Equal(CollectorParameterType.Int32, onParameter.Type);

        /* Flag off (Darling's darling.json collectSchemaChangeEvents = false on a noisy/benchmark box, the
           shared collector's equivalent of the Dashboard proc's @include_object_events): the SAME gate binds
           0, dropping the schema-DDL category. It is a bound parameter, not a text fork — so the generated SQL
           is byte-identical either way and the other curated categories are untouched. */
        var off = DefaultTraceEventsCollector.Instance.BuildQuery(MakeContext(collectSchemaChanges: false));
        Assert.Equal(0, off.Parameters.Single(p => p.Name == "@include_object_ddl").Value);
        Assert.Equal(on.Text, off.Text);
    }

    [Fact]
    public void AppliesTo_CollectsEverywhereExceptAzureSqlDb()
    {
        /* No default trace on Azure SQL DB; Managed Instance and on-prem / RDS have it. */
        Assert.False(DefaultTraceEventsCollector.Instance.AppliesTo(new CollectorTargetInfo { IsAzureSqlDb = true }));
        Assert.True(DefaultTraceEventsCollector.Instance.AppliesTo(new CollectorTargetInfo { IsAzureManagedInstance = true }));
        Assert.True(DefaultTraceEventsCollector.Instance.AppliesTo(new CollectorTargetInfo()));
    }

    [Fact]
    public void PayloadColumns_TwentyOneColumns_InAppendOrder()
    {
        var columns = DefaultTraceEventsCollector.Instance.PayloadColumns;

        Assert.Equal(new[]
        {
            "event_time", "event_name", "event_class", "spid", "database_name", "database_id",
            "login_name", "host_name", "application_name", "object_name", "filename",
            "integer_data", "integer_data_2", "text_data", "session_login_name",
            "error_number", "severity", "state", "event_sequence", "duration_us", "end_time",
        }, columns.Select(c => c.Name).ToArray());

        Assert.Equal(CollectorColumnType.Timestamp, columns.Single(c => c.Name == "event_time").Type);
        Assert.Equal(CollectorColumnType.Varchar, columns.Single(c => c.Name == "event_name").Type);
        Assert.Equal(CollectorColumnType.Integer, columns.Single(c => c.Name == "event_class").Type);
        Assert.Equal(CollectorColumnType.BigInt, columns.Single(c => c.Name == "integer_data").Type);
        Assert.Equal(CollectorColumnType.BigInt, columns.Single(c => c.Name == "duration_us").Type);
        Assert.Equal(CollectorColumnType.Timestamp, columns.Single(c => c.Name == "end_time").Type);
    }

    [Fact]
    public async Task ReadAsync_WritePayload_PinsTwentyOneColumnOrder_AndToleratesNulls()
    {
        var context = MakeContext();
        var eventTime = new DateTime(2026, 7, 9, 11, 58, 0, DateTimeKind.Utc);
        var endTime = new DateTime(2026, 7, 9, 11, 58, 1, DateTimeKind.Utc);

        var fullRow = new object[]
        {
            eventTime, "Data File Auto Grow", 92, 55, "SalesDB", 7, "app_login", "APPHOST",
            "SqlClient", (object)DBNull.Value, "S:\\data\\SalesDB.mdf", 128L, 0L, (object)DBNull.Value,
            "app_login", (object)DBNull.Value, (object)DBNull.Value, (object)DBNull.Value, 900001L, 1500000L, endTime,
        };
        var nullRow = Enumerable.Repeat((object)DBNull.Value, 21).ToArray();

        using var reader = new FakeCollectorDataReader(fullRow, nullRow);
        var rows = await DefaultTraceEventsCollector.Instance.ReadAsync(reader, context, CancellationToken.None);
        Assert.Equal(2, rows.Count);

        var writer = new RecordingCollectorRowWriter();
        DefaultTraceEventsCollector.Instance.WritePayload(rows[0], writer, context);

        Assert.Equal(21, writer.Values.Count);
        Assert.Equal(eventTime, writer.Values[0]);
        Assert.Equal("Data File Auto Grow", writer.Values[1]);
        Assert.Equal(92, writer.Values[2]);
        Assert.Equal(55, writer.Values[3]);
        Assert.Equal("SalesDB", writer.Values[4]);
        Assert.Equal(7, writer.Values[5]);
        Assert.Null(writer.Values[9]);         /* object_name NULL */
        Assert.Equal(128L, writer.Values[11]); /* integer_data (pages grown) */
        Assert.Equal(1500000L, writer.Values[19]); /* duration_us (a stall > 1 s) */
        Assert.Equal(endTime, writer.Values[20]);

        /* An all-NULL row still writes 21 values; capture is a point-in-time read with no delta interaction. */
        var nullWriter = new RecordingCollectorRowWriter();
        DefaultTraceEventsCollector.Instance.WritePayload(rows[1], nullWriter, context);
        Assert.Equal(21, nullWriter.Values.Count);
        Assert.All(nullWriter.Values, Assert.Null);
        Assert.Empty(s_deltas.Calls);

        /* A reader carrying only the payload (no trailing path set) records nothing rather than throwing. */
        Assert.False(context.PendingState.ContainsKey(DefaultTraceEventsCollector.LastTraceFilePathStateKey));
        /* ... but it does record the newest tick's EventSequence for the next cycle's at-or-after read (#5644 W6). */
        Assert.Equal(TickState(eventTime, "900001"), context.PendingState[DefaultTraceEventsCollector.WatermarkTickSequencesStateKey]);
    }

    /* ---- #1962: read the CURRENT rollover file in steady state, fall back when the trace moved ---- */

    /* Multi-line SQL fragments are asserted against LF text: the template is a verbatim string literal, so
       its line endings are whatever the source file carries (CRLF here) and a raw \n assertion would pass
       or fail on checkout settings rather than on the SQL. */
    private static string Lf(string text) => text.Replace("\r\n", "\n", StringComparison.Ordinal);

    [Fact]
    public void StateKeys_DeclaresTheTracePathTheTickSequencesAndTheTraceSequence_AndTheDeclaringSetIsPinned()
    {
        Assert.Equal(
            new[] { "last_trace_file_path", "watermark_tick_event_sequences", "trace_event_sequence" },
            DefaultTraceEventsCollector.Instance.StateKeys.ToArray());
        Assert.Equal("trace_event_sequence", DefaultTraceEventsCollector.TraceSequenceStateKey);
        Assert.Equal("watermark_tick_event_sequences", DefaultTraceEventsCollector.WatermarkTickSequencesStateKey);
        Assert.Equal("last_trace_file_path", DefaultTraceEventsCollector.LastTraceFilePathStateKey);

        /* Almost every collector's dedup IS derivable from its rows (a MAX() over the target table), so it
           declares no state and its host runs no state query. A collector appearing here is a real design
           decision — both hosts must load and persist its keys — not a silent addition.

           TWO declare state now. default_trace_events stores the trace FILE it last read (#1962). #3153
           had added pg_index_bloat's per-database rotation cursor -- whose absence is what made the
           collector re-measure its largest index every cycle forever while labelling the rest as merely
           deferred -- and #3234 retired it, because the statistics estimate covers every index in one
           statement and there is no position to resume from. pg_wait_sampling joined in #3604: the arm it
           ran (its instrument token) and, on the service-sampler arm, the cumulative tally the next cycle
           adds to -- which the table holds only as its last written value per key, so a MAX() cannot
           recover it. Ordered by name so this reads as a set rather than as an accident of catalog order.

           FOUR since #3653 A5, the twin of Darling.Tests' CollectorStateContractTests roster: cpu_utilization
           persists the SQL Server instance identity it already reads (sqlserver_start_time, @@SERVERNAME) and
           pg_statement_stats persists pg_stat_statements_info.stats_reset -- the pair each compares its next
           observation against to detect an identity epoch (ServerEpoch). A MAX() over their tables cannot
           recover either: neither value is a stored column, and the case that matters most is a target that
           restarted while the HOST was down, which only a prior that outlived the host's restart can catch.

           SIX since the two residues #3694 left were closed. wait_stats persists the SAME identity pair under
           its own name -- first in both hosts' order, so its observation forgets before any SQL Server delta
           family subtracts, where the CPU carrier (tenth) let five families fabricate an interval; the CPU
           carrier stays for the operator who disables wait_stats, each with its own prior because the load is
           by (server_id, collector_name). pg_wait_stats persists pg_postmaster_start_time(): Aurora's wait
           counters live in instance memory and stats_reset does not move on a clean restart, so the statements
           epoch could never speak for them. Same change-only discipline, no host code.

           EIGHT since #4200. blocked_process_report and deadlocks each persist the dedicated XE ring-buffer
           session's own execution_count (server-scoped, or per database via XeShredGate.KeyFor on Azure SQL
           DB) so the next cycle can tell "nothing arrived" from a stale watermark and skip the cast+shred.
           Also no host code: change-only, generic wiring.

           NINE with the attention collector (#5640): it keeps the prior event_counter value, the one reading that a
           MAX() over attention_events cannot recover (a quiet run writes no count row), so the next run can take the delta.

           TEN since #6441. system_health_events persists the (file, buffer offset) bookmark of the newest event it read from the
           session's event_file target, the one reading a MAX() over its rows cannot recover (a file offset is not a stored column).
           It is used only while its event time is not ahead of the stored watermark; no host code, generic wiring.

           ELEVEN since #8146. long_query_completions declares the ring-buffer position key (xe_ring_position) the loss accounting compares
           each run against; blocked_process_report and deadlocks gained the same key. Staged with the run, generic wiring, no host code.

           TWELVE since #8981. memory_pressure_events persists the raw ring-buffer position it has stored (confirmed and pending, with the
           instance start time) so the first read after a service restart skips by raw timestamp, not by a guess at the held record.
           A MAX() over its rows cannot recover it: a raw timestamp is not a stored column. Staged with the run, generic wiring, no host code.

           THIRTEEN since #8865. database_protection declares its per-instance marker and its remembered CHECKDB keys. Darling-only, so Lite's runner never loads it.

           FOURTEEN since #12302. pg_slru_stats declares the last sample it stored for each cache and the service run that stored it. Darling-only.
           FIFTEEN since #13489. running_jobs keeps the UTC offset each running job started under. */
        var declaring = CollectorCatalog.All
            .Where(c => c.StateKeys.Count > 0)
            .Select(c => c.Name)
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToArray();
        Assert.Equal(new[] { "attention", "blocked_process_report", "cpu_utilization", "database_protection", "deadlocks", "default_trace_events", "long_query_completions", "memory_pressure_events", "pg_deadlocks", "pg_log_events", "pg_plan_capture", "pg_slru_stats", "pg_statement_stats", "pg_wait_sampling", "pg_wait_stats", "running_jobs", "system_health_events", "wait_stats" }, declaring);
    }

    [Fact]
    public void BuildQuery_SteadyState_ReadsOnlyTheCurrentFile_WhenTheStoredPathStillMatches()
    {
        /* The whole point of #1962: fn_trace_gettable has no predicate pushdown, so handing it the base
           path + max_files materializes all 5 x 20 MB every cycle and the StartTime watermark filters
           AFTERWARDS. Measured 897 ms whole-set vs 178 ms current-file on the reporting fleet's apex box. */
        var text = Lf(DefaultTraceEventsCollector.Instance.BuildQuery(
            MakeContext(lastTraceFilePath: @"S:\MSSQL\Log\log_766.trc")).Text);

        /* The live path is captured ONCE and everything downstream reads that value — the arm decision,
           the file(s) read, and the path handed back for the next cycle. */
        Assert.Contains("@current_trace_path nvarchar(260)", text, StringComparison.Ordinal);
        Assert.Contains("@current_trace_path = t.path", text, StringComparison.Ordinal);

        /* Steady-state arm: the captured path itself, and ONE file. */
        Assert.Contains("WHEN @current_trace_path = @last_trace_path\n        AND  @trace_continues = 1\n        THEN @current_trace_path", text, StringComparison.Ordinal);
        Assert.Contains("WHEN @current_trace_path = @last_trace_path\n        AND  @trace_continues = 1\n        THEN 1", text, StringComparison.Ordinal);

        /* Fallback arm still reads the whole set, via the unchanged base-path normalization. */
        Assert.Contains("ELSE t.max_files", text, StringComparison.Ordinal);

        /* sys.traces stays in the FROM: its is_default/status predicate is what keeps fn_trace_gettable
           from being invoked at all when the default trace is off (a read-only collector must not error
           on a server that simply has it disabled), and max_files still comes from it. */
        Assert.Contains("FROM sys.traces AS t", text, StringComparison.Ordinal);
        Assert.Contains("t.is_default = 1", text, StringComparison.Ordinal);
        Assert.Contains("t.status = 1", text, StringComparison.Ordinal);
    }

    [Fact]
    public void BuildQuery_BindsTheStoredPath_AndBindsNullWhenThereIsNone()
    {
        /* Steady state: the path stored by the previous cycle is what the query compares against. */
        var stored = DefaultTraceEventsCollector.Instance.BuildQuery(
            MakeContext(lastTraceFilePath: @"S:\MSSQL\Log\log_766.trc"));
        var storedParameter = stored.Parameters.Single(p => p.Name == "@last_trace_path");
        Assert.Equal(@"S:\MSSQL\Log\log_766.trc", storedParameter.Value);

        /* THE FALLBACK TRIGGER. No stored path — a first run, a host that restarted before it could store
           one, a store upgraded onto this build, a previous cycle that failed — binds NULL, and NULL is
           never equal to anything in SQL, so the CASE cannot take the current-file arm and the whole
           rollover set is read. Not knowing what you missed is not the same as knowing you missed nothing:
           proven live on SQL2022, where a cutoff spanning a rollover returned 1,161 events from the
           current file against 4,497 from the whole set. */
        var firstRun = DefaultTraceEventsCollector.Instance.BuildQuery(MakeContext());
        Assert.Null(firstRun.Parameters.Single(p => p.Name == "@last_trace_path").Value);

        /* The arms are ONE text with a bound parameter, never a text fork — so the plan cache sees one
           statement and the two arms cannot drift apart. */
        Assert.Equal(stored.Text, firstRun.Text);

        /* nvarchar(260) matches sys.traces.path exactly. Binding at 128 would TRUNCATE a deep install
           path, and a truncated path never equals the live one — every cycle on precisely the servers
           with long paths would silently take the expensive fallback forever. */
        Assert.Equal(CollectorParameterType.NVarChar260, storedParameter.Type);
    }

    [Fact]
    public void BuildQuery_ReturnsTheReadPathAsATrailingResultSet_NotAPayloadColumn()
    {
        var text = Lf(DefaultTraceEventsCollector.Instance.BuildQuery(MakeContext()).Text);

        /* A SECOND result set, after the payload (#6381: read back from the table variable the retried read filled). It cannot be a payload column: the
           cycles that most need the path recorded are the ones that collect ZERO rows (a server whose
           trace churns through 20 MB files without producing curated events), and a row-derived path
           would never notice those rollovers — leaving the collector in the expensive fallback forever. */
        Assert.Contains("FROM @default_trace_events;\n\nSELECT /* PerformanceMonitorLite */\n    current_trace_path = @current_trace_path,\n    current_trace_start = @current_trace_start,\n    default_trace_enabled = @default_trace_enabled;", text, StringComparison.Ordinal);
        Assert.DoesNotContain("current_trace_path = ft.", text, StringComparison.Ordinal);
        Assert.DoesNotContain("trace_path", string.Join(",", DefaultTraceEventsCollector.Instance.PayloadColumns.Select(c => c.Name)), StringComparison.Ordinal);
    }

    /* #5644 W6: the read is at-or-after the watermark tick (a strict `>` lost an event the trace flushed into the
       watermark's own 3.33 ms tick after the poll), so the rows already stored for that tick come back and are
       dropped here by EventSequence. */
    private static readonly DateTime s_tick = new(2026, 7, 9, 10, 49, 13, 643, DateTimeKind.Unspecified);

    private static string TickState(DateTime tick, string sequences)
        => tick.Ticks.ToString(System.Globalization.CultureInfo.InvariantCulture) + ":" + sequences;

    private static object[] TraceRow(DateTime eventTime, long sequence)
    {
        var row = Enumerable.Repeat((object)DBNull.Value, 21).ToArray();
        row[0] = eventTime;
        row[18] = sequence;
        return row;
    }

    private static CollectorContext MakeTickContext(DateTime? watermark, string? tickState)
    {
        var context = MakeContext(watermark: watermark);
        if (tickState is null)
        {
            return context;
        }

        return new CollectorContext
        {
            State = new Dictionary<string, string>(StringComparer.Ordinal)
            {
                [DefaultTraceEventsCollector.WatermarkTickSequencesStateKey] = tickState,
            },
            ServerId = context.ServerId,
            ServerName = context.ServerName,
            CollectionTime = context.CollectionTime,
            Deltas = context.Deltas,
            Target = context.Target,
            Watermark = watermark,
            ExcludedDatabases = context.ExcludedDatabases,
            CollectSchemaChangeEvents = context.CollectSchemaChangeEvents,
        };
    }

    [Fact]
    public async Task ReadAsync_WatermarkTick_DropsTheStoredReRead_KeepsANewEventInTheSameTick_AndTheNextTick()
    {
        var context = MakeTickContext(s_tick, TickState(s_tick, "900,901"));
        using var reader = new FakeCollectorDataReader(
            TraceRow(s_tick.AddMilliseconds(10), 905),   /* next tick: kept */
            TraceRow(s_tick, 902),                       /* same tick, flushed after the last poll: kept */
            TraceRow(s_tick, 901),                       /* stored re-read: dropped */
            TraceRow(s_tick, 900));                      /* stored re-read: dropped */

        var rows = await DefaultTraceEventsCollector.Instance.ReadAsync(reader, context, CancellationToken.None);

        Assert.Equal(new long?[] { 905, 902 }, rows.Select(r => r.EventSequence).ToArray());
        /* The next cycle's watermark is the newer tick, so the state moves to it. */
        Assert.Equal(
            TickState(s_tick.AddMilliseconds(10), "905"),
            context.PendingState[DefaultTraceEventsCollector.WatermarkTickSequencesStateKey]);
    }

    [Fact]
    public async Task ReadAsync_WatermarkTick_WhenNothingNewerArrives_KeepsEveryStoredSequenceAndAddsTheNewOne()
    {
        var context = MakeTickContext(s_tick, TickState(s_tick, "900,901"));
        using var reader = new FakeCollectorDataReader(TraceRow(s_tick, 902), TraceRow(s_tick, 900));

        var rows = await DefaultTraceEventsCollector.Instance.ReadAsync(reader, context, CancellationToken.None);

        Assert.Equal(new long?[] { 902 }, rows.Select(r => r.EventSequence).ToArray());
        Assert.Equal(
            TickState(s_tick, "900,901,902"),
            context.PendingState[DefaultTraceEventsCollector.WatermarkTickSequencesStateKey]);
    }

    [Theory]
    [InlineData(null)]                 /* nothing recorded: a first run, an upgrade, a restarted host */
    [InlineData("not a state")]        /* malformed */
    [InlineData("1:900,x")]            /* malformed sequence list */
    [InlineData("1:900")]              /* recorded for a different tick than the watermark */
    public async Task ReadAsync_WatermarkTick_WithNoUsableState_DropsNothing(string? state)
    {
        var context = MakeTickContext(s_tick, state);
        using var reader = new FakeCollectorDataReader(TraceRow(s_tick, 900), TraceRow(s_tick, 901));

        var rows = await DefaultTraceEventsCollector.Instance.ReadAsync(reader, context, CancellationToken.None);

        Assert.Equal(2, rows.Count);
    }

    [Fact]
    public async Task ReadAsync_WatermarkTick_WithNoWatermark_KeepsEverythingAndRecordsTheNewestTick()
    {
        var context = MakeTickContext(null, TickState(s_tick, "900"));
        using var reader = new FakeCollectorDataReader(TraceRow(s_tick, 900), TraceRow(s_tick.AddMilliseconds(-10), 899));

        var rows = await DefaultTraceEventsCollector.Instance.ReadAsync(reader, context, CancellationToken.None);

        Assert.Equal(2, rows.Count);
        Assert.Equal(TickState(s_tick, "900"), context.PendingState[DefaultTraceEventsCollector.WatermarkTickSequencesStateKey]);
    }

    [Fact]
    public async Task ReadAsync_WatermarkTick_KeepsARowWithNoSequence_AndLeavesTheStateAloneOnAnEmptyRead()
    {
        var state = TickState(s_tick, "900");
        var noSequence = TraceRow(s_tick, 0);
        noSequence[18] = DBNull.Value;
        var context = MakeTickContext(s_tick, state);
        using var withRow = new FakeCollectorDataReader(noSequence);
        var rows = await DefaultTraceEventsCollector.Instance.ReadAsync(withRow, context, CancellationToken.None);
        Assert.Single(rows);

        var emptyContext = MakeTickContext(s_tick, state);
        using var empty = new FakeCollectorDataReader();
        Assert.Empty(await DefaultTraceEventsCollector.Instance.ReadAsync(empty, emptyContext, CancellationToken.None));
        Assert.False(emptyContext.PendingState.ContainsKey(DefaultTraceEventsCollector.WatermarkTickSequencesStateKey));
    }

    [Fact]
    public async Task ReadAsync_RecordsThePathItRead_EvenWhenTheCycleCollectedNothing()
    {
        /* The zero-row cycle is the case this state exists for. */
        var context = MakeContext();
        using var reader = FakeCollectorDataReader.WithResultSets(
            Array.Empty<object[]>(),
            new[] { new object[] { @"S:\MSSQL\Log\log_766.trc" } });

        var rows = await DefaultTraceEventsCollector.Instance.ReadAsync(reader, context, CancellationToken.None);

        Assert.Empty(rows);
        Assert.Equal(
            @"S:\MSSQL\Log\log_766.trc",
            context.PendingState[DefaultTraceEventsCollector.LastTraceFilePathStateKey]);
    }

    [Fact]
    public async Task ReadAsync_RecordsNothing_WhenThereIsNoRunningDefaultTrace()
    {
        /* Trace off / absent: the capture SELECT assigns nothing, so the trailing set carries NULL.
           Recording nothing leaves the next cycle on the fallback, which is what a collector that
           cannot see the trace should do. */
        var context = MakeContext();
        using var reader = FakeCollectorDataReader.WithResultSets(
            Array.Empty<object[]>(),
            new[] { new object[] { DBNull.Value } });

        await DefaultTraceEventsCollector.Instance.ReadAsync(reader, context, CancellationToken.None);

        Assert.Empty(context.PendingState);
    }

    [Fact]
    public async Task ReadAsync_RecordsThePath_AlongsideCollectedRows()
    {
        var context = MakeContext();
        var payloadRow = new object[]
        {
            new DateTime(2026, 7, 31, 14, 55, 0, DateTimeKind.Utc), "ErrorLog", 22, 55, "SalesDB", 7,
            "app_login", "APPHOST", "SqlClient", (object)DBNull.Value, (object)DBNull.Value, 0L, 0L,
            "something went wrong", "app_login", 823, 24, 2, 900002L, 0L, (object)DBNull.Value,
        };

        using var reader = FakeCollectorDataReader.WithResultSets(
            new[] { payloadRow },
            new[] { new object[] { @"S:\MSSQL\Log\log_767.trc" } });

        var rows = await DefaultTraceEventsCollector.Instance.ReadAsync(reader, context, CancellationToken.None);

        Assert.Single(rows);
        Assert.Equal("ErrorLog", rows[0].EventName);
        Assert.Equal(
            @"S:\MSSQL\Log\log_767.trc",
            context.PendingState[DefaultTraceEventsCollector.LastTraceFilePathStateKey]);
    }

    [Fact]
    public void BuildQuery_AllowsSubSecondTempDbAutoGrows_WhileKeepingOneSecondGateForUserDatabases()
    {
        /* #10351: tempdb (DatabaseID = 2) Data/Log File Auto Grow events are collected at any duration
           (including 0 / sub-1-second), while user databases and Auto Shrink events remain gated at > 1 s. */
        var text = Lf(DefaultTraceEventsCollector.Instance.BuildQuery(MakeContext()).Text);

        const string tempDbArm =
            "            (\n"
            + "                ft.DatabaseID = 2\n"
            + "                AND\n"
            + "                (\n"
            + "                    te.name LIKE N'%Data File Auto Grow%'\n"
            + "                    OR te.name LIKE N'%Log File Auto Grow%'\n"
            + "                )\n"
            + "            )";

        Assert.Contains("ISNULL(ft.Duration, 0) > 1000000", text, StringComparison.Ordinal);
        Assert.Contains(tempDbArm, text, StringComparison.Ordinal);
        Assert.DoesNotContain("Auto Shrink", tempDbArm, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ReadAsync_SubSecondTempDbAutoGrows_UnderCap_PassThroughUncut_WithNoMeasurement()
    {
        var context = MakeContext();
        var baseTime = new DateTime(2026, 7, 31, 15, 0, 0, DateTimeKind.Unspecified);

        object[] TempDbGrow(int i, string eventName, int eventClass, object durationUs) => new object[]
        {
            baseTime.AddMilliseconds(i * 10), eventName, eventClass, 55, "tempdb", 2,
            "app_login", "APPHOST", "SqlClient", DBNull.Value, "tempdev", 128L, 0L,
            DBNull.Value, "app_login", DBNull.Value, DBNull.Value, DBNull.Value, 1000L + i, durationUs, DBNull.Value,
        };

        using var reader = FakeCollectorDataReader.WithResultSets(
            new[]
            {
                TempDbGrow(0, "Data File Auto Grow", 92, 0L),
                TempDbGrow(1, "Data File Auto Grow", 92, 50_000L),
                TempDbGrow(2, "Log File Auto Grow", 93, 999_999L),
                TempDbGrow(3, "Data File Auto Grow", 92, DefaultTraceEventsCollector.SubSecondDurationThresholdUs),
                TempDbGrow(4, "Log File Auto Grow", 93, DBNull.Value),
            },
            new[] { new object[] { @"S:\MSSQL\Log\log_768.trc", baseTime.AddHours(-1), 1 } });

        var rows = await DefaultTraceEventsCollector.Instance.ReadAsync(reader, context, CancellationToken.None);

        Assert.Equal(5, rows.Count);
        Assert.DoesNotContain(
            context.Measurements,
            m => m.Label == DefaultTraceEventsCollector.SubSecondTempDbAutoGrowsDroppedMeasurement);
    }

    [Fact]
    public async Task ReadAsync_SubSecondTempDbAutoGrowBurst_CapsExcess_PreservesOtherEvents_AndAdvancesSequence()
    {
        const int excess = 15;
        int totalSubSecondTempDb = DefaultTraceEventsCollector.MaxSubSecondTempDbAutoGrowRowsPerCycle + excess;
        var context = MakeContext();
        var baseTime = new DateTime(2026, 7, 31, 15, 0, 0, DateTimeKind.Unspecified);
        var traceStart = baseTime.AddHours(-1);

        var payload = new List<object[]>();
        long seq = 5000;

        /* Sub-1-second tempdb auto-grows, oldest to newest (file order). */
        for (int i = 0; i < totalSubSecondTempDb; i++)
        {
            bool isLog = (i % 2) == 1;
            payload.Add(new object[]
            {
                baseTime.AddMilliseconds(i * 10), isLog ? "Log File Auto Grow" : "Data File Auto Grow", isLog ? 93 : 92,
                55, "tempdb", 2, "app_login", "APPHOST", "SqlClient", DBNull.Value, isLog ? "templog" : "tempdev",
                128L, 0L, DBNull.Value, "app_login", DBNull.Value, DBNull.Value, DBNull.Value, seq++, 25_000L, DBNull.Value,
            });
        }

        /* Non-capped siblings that must ALL survive the burst cap:
           (1) > 1 s tempdb Data File Auto Grow,
           (2) user-DB Data File Auto Grow,
           (3) ErrorLog event,
           (4) tempdb Auto Shrink. */
        payload.Add(new object[]
        {
            baseTime.AddSeconds(-5), "Data File Auto Grow", 92, 55, "tempdb", 2,
            "app_login", "APPHOST", "SqlClient", DBNull.Value, "tempdev", 1024L, 0L,
            DBNull.Value, "app_login", DBNull.Value, DBNull.Value, DBNull.Value, seq++, 1_500_000L, DBNull.Value,
        });
        payload.Add(new object[]
        {
            baseTime.AddSeconds(-4), "Data File Auto Grow", 92, 55, "SalesDB", 7,
            "app_login", "APPHOST", "SqlClient", DBNull.Value, "SalesDB_data", 1024L, 0L,
            DBNull.Value, "app_login", DBNull.Value, DBNull.Value, DBNull.Value, seq++, 2_000_000L, DBNull.Value,
        });
        payload.Add(new object[]
        {
            baseTime.AddSeconds(-3), "ErrorLog", 22, 55, "SalesDB", 7,
            "app_login", "APPHOST", "SqlClient", DBNull.Value, DBNull.Value, 0L, 0L,
            "severe error", "app_login", 823, 24, 2, seq++, 0L, DBNull.Value,
        });
        long highestSeq = seq;
        payload.Add(new object[]
        {
            baseTime.AddSeconds(-2), "Data File Auto Shrink", 94, 55, "tempdb", 2,
            "app_login", "APPHOST", "SqlClient", DBNull.Value, "tempdev", 128L, 0L,
            DBNull.Value, "app_login", DBNull.Value, DBNull.Value, DBNull.Value, seq++, 2_000_000L, DBNull.Value,
        });

        using var reader = FakeCollectorDataReader.WithResultSets(
            payload.ToArray(),
            new[] { new object[] { @"S:\MSSQL\Log\log_769.trc", traceStart, 1 } });

        var rows = await DefaultTraceEventsCollector.Instance.ReadAsync(reader, context, CancellationToken.None);

        Assert.Equal(DefaultTraceEventsCollector.MaxSubSecondTempDbAutoGrowRowsPerCycle + 4, rows.Count);
        var keptSubSecondTempDb = rows.Where(DefaultTraceEventsCollector.IsSubSecondTempDbAutoGrow).ToList();
        Assert.Equal(DefaultTraceEventsCollector.MaxSubSecondTempDbAutoGrowRowsPerCycle, keptSubSecondTempDb.Count);
        /* Cap keeps the newest 50 sub-second tempdb auto-grows (highest EventSequence values) and drops the oldest excess. */
        Assert.Equal(5000L + excess, keptSubSecondTempDb.Min(r => r.EventSequence));
        Assert.Equal(5000L + totalSubSecondTempDb - 1, keptSubSecondTempDb.Max(r => r.EventSequence));
        Assert.Contains(rows, r => r.DatabaseId == 2 && r.DurationUs == 1_500_000L);
        Assert.Contains(rows, r => r.DatabaseId == 7 && r.EventClass == 92);
        Assert.Contains(rows, r => r.EventName == "ErrorLog");
        Assert.Contains(rows, r => r.EventName == "Data File Auto Shrink");

        /* Dropped count recorded via the collector measurement seam. */
        var measurement = Assert.Single(
            context.Measurements,
            m => m.Label == DefaultTraceEventsCollector.SubSecondTempDbAutoGrowsDroppedMeasurement);
        Assert.Equal(excess, measurement.Value);

        /* EventSequence state advanced past ALL read rows (including dropped ones). */
        Assert.Equal(
            traceStart.Ticks.ToString(System.Globalization.CultureInfo.InvariantCulture) + ":" + highestSeq.ToString(System.Globalization.CultureInfo.InvariantCulture),
            context.PendingState[DefaultTraceEventsCollector.TraceSequenceStateKey]);
    }

    [Fact]
    public async Task ReadAsync_SubSecondTempDbAutoGrow_CapBoundary_50Uncapped_51CapsExactlyOne()
    {
        var baseTime = new DateTime(2026, 7, 31, 15, 0, 0, DateTimeKind.Unspecified);
        var traceStart = baseTime.AddHours(-1);

        object[][] BuildRows(int count) => Enumerable.Range(0, count)
            .Select(i => new object[]
            {
                baseTime.AddMilliseconds(i * 10), "Data File Auto Grow", 92, 55, "tempdb", 2,
                "app_login", "APPHOST", "SqlClient", DBNull.Value, "tempdev", 128L, 0L,
                DBNull.Value, "app_login", DBNull.Value, DBNull.Value, DBNull.Value, 2000L + i, 50_000L, DBNull.Value,
            })
            .ToArray();

        /* Exactly at the cap (50): all 50 stored, no tempdb_autogrows_dropped measurement. */
        var atCapContext = MakeContext();
        using (var atCapReader = FakeCollectorDataReader.WithResultSets(
            BuildRows(DefaultTraceEventsCollector.MaxSubSecondTempDbAutoGrowRowsPerCycle),
            new[] { new object[] { @"S:\MSSQL\Log\log_770.trc", traceStart, 1 } }))
        {
            var atCapRows = await DefaultTraceEventsCollector.Instance.ReadAsync(atCapReader, atCapContext, CancellationToken.None);
            Assert.Equal(DefaultTraceEventsCollector.MaxSubSecondTempDbAutoGrowRowsPerCycle, atCapRows.Count);
            Assert.DoesNotContain(
                atCapContext.Measurements,
                m => m.Label == DefaultTraceEventsCollector.SubSecondTempDbAutoGrowsDroppedMeasurement);
        }

        /* One over the cap (51): 50 stored, tempdb_autogrows_dropped == 1. */
        var overCapContext = MakeContext();
        using (var overCapReader = FakeCollectorDataReader.WithResultSets(
            BuildRows(DefaultTraceEventsCollector.MaxSubSecondTempDbAutoGrowRowsPerCycle + 1),
            new[] { new object[] { @"S:\MSSQL\Log\log_770.trc", traceStart, 1 } }))
        {
            var overCapRows = await DefaultTraceEventsCollector.Instance.ReadAsync(overCapReader, overCapContext, CancellationToken.None);
            Assert.Equal(DefaultTraceEventsCollector.MaxSubSecondTempDbAutoGrowRowsPerCycle, overCapRows.Count);
            var measurement = Assert.Single(
                overCapContext.Measurements,
                m => m.Label == DefaultTraceEventsCollector.SubSecondTempDbAutoGrowsDroppedMeasurement);
            Assert.Equal(1, measurement.Value);
        }
    }

    [Fact]
    public async Task ReadAsync_FreshContextAfterCappedBurst_UnderCap_AdvancesCleanly_AndPreservesUnrelatedEvents()
    {
        var baseTime = new DateTime(2026, 7, 31, 15, 0, 0, DateTimeKind.Unspecified);
        var traceStart = baseTime.AddHours(-1);

        /* Cycle 1: capped burst of 60 sub-second tempdb auto-grows. */
        var cycle1Payload = Enumerable.Range(0, DefaultTraceEventsCollector.MaxSubSecondTempDbAutoGrowRowsPerCycle + 10)
            .Select(i => new object[]
            {
                baseTime.AddMilliseconds(i * 10), "Data File Auto Grow", 92, 55, "tempdb", 2,
                "app_login", "APPHOST", "SqlClient", DBNull.Value, "tempdev", 128L, 0L,
                DBNull.Value, "app_login", DBNull.Value, DBNull.Value, DBNull.Value, 6000L + i, 20_000L, DBNull.Value,
            })
            .ToArray();

        var cycle1Context = MakeContext();
        using (var reader1 = FakeCollectorDataReader.WithResultSets(
            cycle1Payload,
            new[] { new object[] { @"S:\MSSQL\Log\log_771.trc", traceStart, 1 } }))
        {
            var cycle1Rows = await DefaultTraceEventsCollector.Instance.ReadAsync(reader1, cycle1Context, CancellationToken.None);
            Assert.Equal(DefaultTraceEventsCollector.MaxSubSecondTempDbAutoGrowRowsPerCycle, cycle1Rows.Count);
            var capped = Assert.Single(
                cycle1Context.Measurements,
                m => m.Label == DefaultTraceEventsCollector.SubSecondTempDbAutoGrowsDroppedMeasurement);
            Assert.Equal(10, capped.Value);
        }

        /* Cycle 2: fresh context under cap, containing both a sub-second tempdb auto-grow and unrelated
           user-DB / ErrorLog events. */
        var restartContext = MakeContext();
        const long nextSeq = 6200L;
        var restartPayload = new[]
        {
            new object[]
            {
                baseTime.AddSeconds(30), "Data File Auto Grow", 92, 55, "tempdb", 2,
                "app_login", "APPHOST", "SqlClient", DBNull.Value, "tempdev", 128L, 0L,
                DBNull.Value, "app_login", DBNull.Value, DBNull.Value, DBNull.Value, nextSeq - 2, 15_000L, DBNull.Value,
            },
            new object[]
            {
                baseTime.AddSeconds(31), "Data File Auto Grow", 92, 55, "SalesDB", 7,
                "app_login", "APPHOST", "SqlClient", DBNull.Value, "SalesDB_data", 1024L, 0L,
                DBNull.Value, "app_login", DBNull.Value, DBNull.Value, DBNull.Value, nextSeq - 1, 2_000_000L, DBNull.Value,
            },
            new object[]
            {
                baseTime.AddSeconds(32), "ErrorLog", 22, 55, "SalesDB", 7,
                "app_login", "APPHOST", "SqlClient", DBNull.Value, DBNull.Value, 0L, 0L,
                "post-restart error", "app_login", 823, 24, 2, nextSeq, 0L, DBNull.Value,
            },
        };

        using var reader2 = FakeCollectorDataReader.WithResultSets(
            restartPayload,
            new[] { new object[] { @"S:\MSSQL\Log\log_771.trc", traceStart, 1 } });

        var restartRows = await DefaultTraceEventsCollector.Instance.ReadAsync(reader2, restartContext, CancellationToken.None);

        Assert.Equal(3, restartRows.Count);
        Assert.Contains(restartRows, r => r.DatabaseId == 7 && r.EventClass == 92);
        Assert.Contains(restartRows, r => r.EventName == "ErrorLog");
        Assert.DoesNotContain(
            restartContext.Measurements,
            m => m.Label == DefaultTraceEventsCollector.SubSecondTempDbAutoGrowsDroppedMeasurement);
        Assert.Equal(
            traceStart.Ticks.ToString(System.Globalization.CultureInfo.InvariantCulture) + ":" + nextSeq.ToString(System.Globalization.CultureInfo.InvariantCulture),
            restartContext.PendingState[DefaultTraceEventsCollector.TraceSequenceStateKey]);
    }

    [Fact]
    public async Task NullDatabaseId_AutoGrow_IsNotMisclassifiedAsTempDb_AndRespectsOneSecondFilter()
    {
        /* Classifier: null DatabaseId is never treated as tempdb, even if DatabaseName says "tempdb". */
        Assert.False(DefaultTraceEventsCollector.IsSubSecondTempDbAutoGrow(new DefaultTraceEventsCollector.Row
        {
            DatabaseId = null,
            DatabaseName = "tempdb",
            EventClass = 92,
            EventName = "Data File Auto Grow",
            DurationUs = 50_000L,
        }));
        Assert.False(DefaultTraceEventsCollector.IsSubSecondTempDbAutoGrow(new DefaultTraceEventsCollector.Row
        {
            DatabaseId = null,
            DatabaseName = null,
            EventClass = 93,
            EventName = "Log File Auto Grow",
            DurationUs = 50_000L,
        }));

        /* ReadAsync: auto-grow rows with DBNull DatabaseID are never subject to the tempdb burst cap. */
        var baseTime = new DateTime(2026, 7, 31, 15, 0, 0, DateTimeKind.Unspecified);
        var traceStart = baseTime.AddHours(-1);
        int count = DefaultTraceEventsCollector.MaxSubSecondTempDbAutoGrowRowsPerCycle + 5;
        var payload = Enumerable.Range(0, count)
            .Select(i => new object[]
            {
                baseTime.AddMilliseconds(i * 10), "Data File Auto Grow", 92, 55, DBNull.Value, DBNull.Value,
                "app_login", "APPHOST", "SqlClient", DBNull.Value, "unknown_file", 128L, 0L,
                DBNull.Value, "app_login", DBNull.Value, DBNull.Value, DBNull.Value, 7000L + i, 50_000L, DBNull.Value,
            })
            .ToArray();

        var context = MakeContext();
        using var reader = FakeCollectorDataReader.WithResultSets(
            payload,
            new[] { new object[] { @"S:\MSSQL\Log\log_772.trc", traceStart, 1 } });

        var rows = await DefaultTraceEventsCollector.Instance.ReadAsync(reader, context, CancellationToken.None);

        Assert.Equal(count, rows.Count);
        Assert.DoesNotContain(
            context.Measurements,
            m => m.Label == DefaultTraceEventsCollector.SubSecondTempDbAutoGrowsDroppedMeasurement);

        /* SQL predicate: the sub-second arm requires ft.DatabaseID = 2, so DatabaseID IS NULL fails it
           and still requires ISNULL(ft.Duration, 0) > 1000000. */
        var text = Lf(DefaultTraceEventsCollector.Instance.BuildQuery(MakeContext()).Text);
        Assert.Contains("ft.DatabaseID = 2", text, StringComparison.Ordinal);
        Assert.Contains("ISNULL(ft.Duration, 0) > 1000000", text, StringComparison.Ordinal);
    }
}
