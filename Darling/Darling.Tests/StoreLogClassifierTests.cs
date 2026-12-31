/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The store-log classifier and the byte discipline under it (#3021).
///
/// <para><b>Every fixture line here is SYNTHESISED.</b> The shapes are the ones PostgreSQL and TimescaleDB
/// really write; every identifier in them is invented, and the addresses are RFC 5737 documentation space
/// (<c>192.0.2.0/24</c>) — the same convention <c>RdsDeadlockIngestorTests</c>' managed fixture uses. A real
/// store log carries real role and database names in the <c>%u@%d</c> position, and this repository is
/// public.</para>
/// </summary>
public class StoreLogClassifierTests
{
    /// <summary>PostgreSQL's own default prefix, rendering as <c>%m [%p] </c>.</summary>
    private const string DefaultPrefix = "2026-09-05 14:03:02.551 UTC [5288] ";

    /// <summary>The same prefix with <c>%Q</c>, which writes the query id against the severity with NO
    /// separator — the shape that cost #3030 six days of silent zero capture on the deadlock parser.</summary>
    private const string QueryIdPrefix = "2026-09-05 14:03:02.551 UTC [5288] 322048460535975151";

    /// <summary>The system default on a managed parameter group, <c>%t:%r:%u@%d:[%p]:</c> — no fractional
    /// seconds, colons where the default puts spaces, and an <c>%r</c> in front of the pid.</summary>
    private const string ManagedPrefix = "2026-09-05 14:03:02 UTC:192.0.2.10(52345):app_user@app_db:[5288]:";

    /// <summary>No prefix at all, which is what <c>log_line_prefix = ''</c> renders.</summary>
    private const string NoPrefix = "";

    /// <summary>
    /// #4426 v17: <c>%m [%p] %a </c> puts <c>application_name</c> between the pid and the severity — client-set,
    /// free text, including empty. The classifier reads only the severity field after PostgreSQL's own
    /// <c>"%s:  "</c> anchor (the type header, ~52 and ~489), so it must classify identically whatever sits
    /// before that anchor. This proves it for empty, a normal name, one with spaces and brackets, and one that
    /// LOOKS like a log field.
    /// </summary>
    [Theory]
    [InlineData("")]
    [InlineData("psql")]
    [InlineData("PerformanceMonitorDarling-Service")]
    [InlineData("My App [x]: LOG:")]
    [InlineData("DBeaver 24.1.0 - Main")]
    public void Classify_IsIndifferentToApplicationNameBetweenPidAndSeverity(string applicationName)
    {
        var baseline = StoreLogClassifier.Classify(
            DefaultPrefix + "ERROR:  canceling statement due to user request\n"
            + DefaultPrefix + "STATEMENT:  SELECT count(*) FROM collect.query_stats\n");

        var withApplicationName = StoreLogClassifier.Classify(
            "2026-09-05 14:03:02.551 UTC [5288] " + applicationName + " ERROR:  canceling statement due to user request\n"
            + "2026-09-05 14:03:02.551 UTC [5288] " + applicationName + " STATEMENT:  SELECT count(*) FROM collect.query_stats\n");

        var baselineGroup = Assert.Single(baseline.Groups);
        var withNameGroup = Assert.Single(withApplicationName.Groups);
        Assert.Equal(baselineGroup.EventClass, withNameGroup.EventClass);
        Assert.Equal(baselineGroup.Severity, withNameGroup.Severity);
        Assert.Equal(baselineGroup.Occurrences, withNameGroup.Occurrences);
        Assert.Equal(baseline.EntriesRead, withApplicationName.EntriesRead);
        Assert.Equal(baseline.ContinuationLines, withApplicationName.ContinuationLines);
    }

    /// <summary>
    /// One synthesised slab exercising every class this build has, plus the four adversarial shapes the
    /// design turns on. Deliberately ONE slab rather than a case per class: a real capture holds several
    /// unrelated situations at once, and a fixture of isolated cases cannot expose a cross-situation defect
    /// (the STATEMENT echo below is exactly such a defect).
    /// </summary>
    private static string FullFixture() => string.Join('\n',
    [
        /* routine — below WARNING and matching no rule. */
        "2026-09-05 14:02:11.104 UTC [4120] LOG:  checkpoint starting: time",
        "2026-09-05 14:02:19.882 UTC [4120] LOG:  checkpoint complete: wrote 812 buffers (1.2%); 0 WAL file(s) added",

        /* lock_wait (#9439) - a log_lock_waits line. */
        "2026-09-05 14:02:55.100 UTC [5301] LOG:  process 5301 still waiting for ShareLock on transaction 777 after 1000.100 ms",

        /* user_request_cancel — the ~1,100/day floor, with its STATEMENT continuation. */
        "2026-09-05 14:03:02.551 UTC [5288] ERROR:  canceling statement due to user request",
        "2026-09-05 14:03:02.551 UTC [5288] STATEMENT:  SELECT count(*) FROM collect.query_stats",

        /* ADVERSARIAL 1: a STATEMENT continuation whose SQL contains the characters of an ERROR line. It
           must stay a continuation of the entry above it and must NOT become a second cancel. */
        "2026-09-05 14:03:40.100 UTC [5290] ERROR:  canceling statement due to user request",
        "2026-09-05 14:03:40.100 UTC [5290] STATEMENT:  SELECT 'ERROR:  canceling statement due to user request' AS echoed",

        /* shared_memory_reservation_retry — the benign Windows fork-emulation artifact. */
        "2026-09-05 14:04:10.700 UTC [1188] LOG:  could not reserve shared memory region (addr=0000000002130000) for child 000000000000047C: error code 487",

        /* compression_ratio_warning (#6647) - a tiny chunk that compressed to a larger size, with its continuation lines. */
        "2026-09-05 14:04:15.100 UTC [1190] WARNING:  poor compression ratio detected for chunk \"_hyper_26_829_chunk\"",
        "2026-09-05 14:04:15.100 UTC [1190] HINT:  Changing compression settings for \"dmv_blocking_snapshots\" can improve compression rate",

        /* ADVERSARIAL 2: the SAME benign text at ERROR severity. The exclusion is LOG-scoped and anchored at
           the start of the message, so this must NOT be excluded - it lands in the retained residue. */
        "2026-09-05 14:04:22.000 UTC [1188] ERROR:  could not reserve shared memory region while re-attaching a backend",

        /* shutdown_in_progress (#8814) - a client that reached the store while it was stopping. */
        "2026-09-05 14:05:30.639 UTC [5300] FATAL:  the database system is shutting down",

        /* startup_in_progress (#9577) - a client that reached the store while it was starting. */
        "2026-09-05 14:05:32.410 UTC [5301] FATAL:  the database system is starting up",

        /* template0_not_reloaded (#13992) - the cache reload's worker for template0, refused after a restart. */
        "2026-09-05 14:05:33.020 UTC [5301] FATAL:  database \"template0\" is not currently accepting connections",

        /* timescale_timestamp_column (#9515) - the hypertable-creation warning for a plain timestamp column, with its HINT. */
        "2026-09-05 14:05:35.100 UTC [5301] WARNING:  column type \"timestamp without time zone\" used for \"collection_time\" does not follow best practices",
        "2026-09-05 14:05:35.100 UTC [5301] HINT:  Use datatype TIMESTAMPTZ instead.",

        /* policy_already_exists (#14014) - both policy kinds, with the DETAIL and HINT TimescaleDB writes under them. */
        "2026-09-05 14:05:36.100 UTC [5301] WARNING:  columnstore policy already exists for hypertable \"wait_stats\"",
        "2026-09-05 14:05:36.100 UTC [5301] DETAIL:  A policy already exists with different arguments.",
        "2026-09-05 14:05:36.100 UTC [5301] HINT:  Remove the existing policy before adding a new one.",
        "2026-09-05 14:05:36.200 UTC [5301] WARNING:  retention policy already exists for hypertable \"query_stats\"",
        "2026-09-05 14:05:36.200 UTC [5301] DETAIL:  A policy already exists with different arguments.",
        "2026-09-05 14:05:36.200 UTC [5301] HINT:  Remove the existing policy before adding a new one.",

        /* autovacuum_cancel (#8814) - an autovacuum cancelled by a conflicting lock, with the relation it names. */
        "2026-09-05 14:05:40.132 UTC [5302] ERROR:  canceling autovacuum task",
        "2026-09-05 14:05:40.132 UTC [5302] CONTEXT:  while scanning block 117439 of relation \"pg_toast.pg_toast_17428\"",
        "\tautomatic vacuum of table \"darling.pg_toast.pg_toast_17428\"",

        /* client_connection_lost — the convoy signature. */
        "2026-09-05 14:05:55.222 UTC [5301] FATAL:  connection to client lost",

        /* admin_termination — the ~190/day floor from job churn. */
        "2026-09-05 14:06:12.004 UTC [5310] FATAL:  terminating background worker \"parallel worker\" due to administrator command",

        /* ADVERSARIAL 3: a FATAL that BEGINS with the same word as the counted floor above but is a CRASH,
           not an administrator command. The floor rule names the whole administrative phrase rather than the
           word `terminating`, so this reaches crash_recovery and is retained. */
        "2026-09-05 14:06:30.881 UTC [5311] FATAL:  terminating connection because of crash of another server process",

        /* statement_timeout — rare, and retained BECAUSE its STATEMENT names the query. */
        "2026-09-05 14:07:00.918 UTC [5333] ERROR:  canceling statement due to statement timeout",
        "2026-09-05 14:07:00.918 UTC [5333] STATEMENT:  REFRESH MATERIALIZED VIEW collect.query_stats_hourly",

        /* slow_statement (#3899) - a read identity's statement past the slow-statement line. PostgreSQL writes
           the duration on the LOG line and the statement after it; the product's SQL opens with a newline, so
           the statement arrives on tab-indented continuation lines, which the retained raw entry carries. */
        "2026-09-05 14:07:15.402 UTC [5336] LOG:  duration: 5012.331 ms  execute <unnamed>: ",
        "\tSELECT DISTINCT ON (server_id) server_id",
        "\tFROM v_cpu_utilization_stats",

        /* slow_plan (#5097) - an auto_explain JSON plan under the same duration rule. */
        "2026-09-05 14:07:20.500 UTC [5336] LOG:  duration: 11000.100 ms  plan:",
        "\t{",
        "\t  \"Query Text\": \"SELECT 1 WHERE x = 'FixtureLeak'\",",
        "\t  \"Plan\": {",
        "\t    \"Node Type\": \"Seq Scan\",",
        "\t    \"Relation Name\": \"t\"",
        "\t  }",
        "\t}",

        /* lock_timeout, under the MANAGED prefix - proving the classifier does not care which family. */
        "2026-09-05 14:07:30 UTC:192.0.2.10(52345):app_user@app_db:[5334]:ERROR:  canceling statement due to lock timeout",

        /* data_integrity. */
        "2026-09-05 14:08:30.441 UTC [1188] WARNING:  page verification failed, calculated checksum 31337 but expected 4919",

        /* worker_slots_exhausted - TimescaleDB embeds the phrase mid-message, which is why that rule is a
           Contains and why Contains is legal only on a RETAINED rule. */
        "2026-09-05 14:10:00.000 UTC [1188] WARNING:  failed to launch job 42 \"Compression Policy [42]\": out of background workers",

        /* deadlock, under the %Q prefix - the id sits against the severity with no separator, and a
           multi-line tab-indented DETAIL body follows. */
        "2026-09-05 14:11:00.000 UTC [5360] 322048460535975151ERROR:  deadlock detected",
        "2026-09-05 14:11:00.000 UTC [5360] DETAIL:  Process 5360 waits for ShareLock on transaction 809; blocked by process 5361.",
        "\tProcess 5361 waits for ShareLock on transaction 810; blocked by process 5360.",
        "2026-09-05 14:11:00.000 UTC [5360] HINT:  See server log for query details.",

        /* crash_recovery. */
        "2026-09-05 14:12:00.000 UTC [1188] LOG:  database system was not properly shut down; automatic recovery in progress",

        /* panic - severity alone, and it names no storage problem so it is not data_integrity. */
        "2026-09-05 14:13:00.000 UTC [1188] PANIC:  stuck spinlock detected at LWLockAcquire",

        /* unclassified - a WARNING or worse that no rule names. Retained, which is the safety net. */
        "2026-09-05 14:14:00.000 UTC [5370] ERROR:  column \"storz_duration_ms\" does not exist",
        "",
    ]);

    /// <summary>
    /// A statement that ran past the slow-statement line is RETAINED under <c>slow_statement</c> as the statement
    /// itself (#3899): the continuation lines joined, comments stripped, whitespace collapsed, and the message is
    /// that statement with no duration in it, while the kept entry is the first line's prefix and duration with
    /// the same statement after it. The same words at ERROR are not a slow statement: the rule is LOG-scoped and
    /// anchored, and an ERROR that no rule names stays in the retained residue.
    /// </summary>
    [Fact]
    public void ASlowStatementIsRetainedAsItsStatement_AndOnlyAtLog()
    {
        var census = StoreLogClassifier.Classify(
            DefaultPrefix + "LOG:  duration: 6120.004 ms  execute <unnamed>: \n" +
            "\t/* the store's newest row per server */\n" +
            "\tSELECT server_id, MAX(collection_time)\n" +
            "\tFROM v_collection_log -- the view\n" +
            "\tWHERE server_id = $1\n");

        var slow = Assert.Single(census.Groups);
        Assert.Equal(StoreLogClassifier.SlowStatementClass, slow.EventClass);
        Assert.Equal("LOG", slow.Severity);
        Assert.Equal("execute <unnamed>: SELECT server_id, MAX(collection_time) FROM v_collection_log WHERE server_id = $1", slow.MessageText);
        Assert.Equal(
            DefaultPrefix + "LOG:  duration: 6120.004 ms  execute <unnamed>: SELECT server_id, MAX(collection_time) FROM v_collection_log WHERE server_id = $1",
            slow.SampleLine);

        var atError = StoreLogClassifier.Classify(DefaultPrefix + "ERROR:  duration: 6120.004 ms is not a statement\n");
        Assert.Equal(StoreLogClassifier.UnclassifiedClass, Assert.Single(atError.Groups).EventClass);
    }

    /// <summary>
    /// #3904's review: the classifier reads no role, so an operator's store-wide <c>log_min_duration_statement</c>
    /// (or auto_explain) puts ANY role's statements here, admin's config writes and provisioning's
    /// <c>ALTER ROLE ... PASSWORD</c> among them, and the class is readable by the viewer and mcp roles through
    /// <c>get_store_log</c>. So every literal form is masked (quoted, escape, dollar-quoted, and bare numbers,
    /// with positional parameters kept), and every field line below the statement (a DETAIL carrying bind
    /// parameters) is dropped. Nothing any of these carry reaches the census.
    /// </summary>
    [Fact]
    public void ASlowStatementKeepsNoLiteralAndNoParameter()
    {
        var census = StoreLogClassifier.Classify(string.Join("\n",
        [
            DefaultPrefix + "LOG:  duration: 7001.000 ms  statement: ALTER ROLE admin LOGIN NOSUPERUSER PASSWORD 'Secret3904a'",
            DefaultPrefix + "LOG:  duration: 7002.000 ms  statement: ALTER ROLE mcp PASSWORD $pw$Secret3904b$pw$",
            DefaultPrefix + "LOG:  duration: 7003.000 ms  statement: ALTER ROLE viewer PASSWORD E'Sec\\'ret3904c'",
            DefaultPrefix + "LOG:  duration: 7004.000 ms  execute S_1: UPDATE config.config_notification SET teams_webhook_url = $1 WHERE id = 1",
            DefaultPrefix + "DETAIL:  Parameters: $1 = 'https://hooks.example.invalid/Secret3904d'",
            DefaultPrefix + "LOG:  duration: 7005.000 ms  statement: SELECT * FROM t WHERE code = 'Secret3904e' AND n > 42",
            "",
        ]));

        var retained = census.Groups.Where(g => g.EventClass == StoreLogClassifier.SlowStatementClass).ToList();
        Assert.Equal(5, retained.Count);
        foreach (var group in retained)
        {
            Assert.DoesNotContain("Secret3904", group.MessageText, StringComparison.Ordinal);
            Assert.DoesNotContain("Secret3904", group.SampleLine, StringComparison.Ordinal);
            Assert.DoesNotContain("ret3904", group.SampleLine, StringComparison.Ordinal);
            Assert.DoesNotContain("DETAIL", group.SampleLine, StringComparison.Ordinal);
        }

        Assert.Contains(retained, g => g.MessageText == "statement: ALTER ROLE admin LOGIN NOSUPERUSER PASSWORD '?'");
        Assert.Contains(retained, g => g.MessageText == "execute S_1: UPDATE config.config_notification SET teams_webhook_url = $1 WHERE id = ?");
        Assert.Contains(retained, g => g.MessageText == "statement: SELECT * FROM t WHERE code = '?' AND n > ?");
    }

    /// <summary>
    /// #3944's ruling, through the store log's own capture: EVERY retained class keeps its entry as PostgreSQL
    /// wrote it, a value-quoting message and a key DETAIL included, and only its SQL is normalized. An ERROR's
    /// STATEMENT line carries whatever the failed statement carried (a DBA's failed <c>ALTER ROLE ... PASSWORD</c>,
    /// #3915's review), and that does not survive. The stored message is the grouping key.
    /// </summary>
    [Fact]
    public void EveryRetainedClass_KeepsItsProseAsWritten_AndNormalizesItsSql()
    {
        var census = StoreLogClassifier.Classify(string.Join("\n",
        [
            DefaultPrefix + "ERROR:  canceling statement due to statement timeout",
            DefaultPrefix + "STATEMENT:  ALTER ROLE admin LOGIN PASSWORD 'Leak3915a'",
            DefaultPrefix + "ERROR:  invalid input syntax for type integer: \"Kept3944b\"",
            DefaultPrefix + "ERROR:  duplicate key value violates unique constraint \"t_pkey\"",
            DefaultPrefix + "DETAIL:  Key (id)=(Kept3944c) already exists.",
            DefaultPrefix + "STATEMENT:  INSERT INTO t VALUES ('Leak3915d')",
            DefaultPrefix + "ERROR:  deadlock detected",
            DefaultPrefix + "DETAIL:  Process 5360 waits for ShareLock on transaction 809; blocked by process 5361.",
            "",
        ]));

        var retained = census.Groups.Where(g => g.MessageText is not null).ToList();
        Assert.Equal(4, retained.Count);
        foreach (var group in retained)
        {
            Assert.DoesNotContain("Leak3915", group.MessageText, StringComparison.Ordinal);
            Assert.DoesNotContain("Leak3915", group.SampleLine, StringComparison.Ordinal);
        }

        var timeout = retained.Single(g => g.EventClass == "statement_timeout");
        Assert.Contains("STATEMENT:  ALTER ROLE admin LOGIN PASSWORD '?'", timeout.SampleLine, StringComparison.Ordinal);

        /* The quoted value and the key tuple are PostgreSQL's own value-bearing forms: their slot is masked in the
           sample too, and the type, constraint and column names around it stay. */
        var invalid = retained.Single(g => g.MessageText == "invalid input syntax for type integer: \"?\"");
        Assert.Equal(DefaultPrefix + "ERROR:  invalid input syntax for type integer: \"?\"", invalid.SampleLine);

        var duplicate = retained.Single(g => g.MessageText!.StartsWith("duplicate key", StringComparison.Ordinal));
        Assert.Equal("duplicate key value violates unique constraint \"?\"", duplicate.MessageText);
        Assert.Contains("ERROR:  duplicate key value violates unique constraint \"t_pkey\"", duplicate.SampleLine, StringComparison.Ordinal);
        /* The key value is withheld from the stored text (#5452): the constraint and the column stay, the stored value does not. */
        Assert.Contains("DETAIL:  Key (id)=(...) already exists.", duplicate.SampleLine, StringComparison.Ordinal);
        Assert.DoesNotContain("Kept3944c", duplicate.SampleLine, StringComparison.Ordinal);
        Assert.Contains("STATEMENT:  INSERT INTO t VALUES ('?')", duplicate.SampleLine, StringComparison.Ordinal);
        Assert.Contains(
            "DETAIL:  Process 5360 waits for ShareLock on transaction 809; blocked by process 5361.",
            retained.Single(g => g.EventClass == "deadlock").SampleLine,
            StringComparison.Ordinal);
    }

    /// <summary>
    /// #3944: the store groups a retained class's entries by a GROUPING key, so two messages that differ only by a
    /// value (a quoted run, a number) are one row with both occurrences, and two different messages stay two. The
    /// row stores the key; what it shows is its sample's own message, with a quoted input value masked in its slot.
    /// </summary>
    [Fact]
    public void MessagesThatDifferOnlyByAValue_GroupIntoOneRow()
    {
        var census = StoreLogClassifier.Classify(string.Join("\n",
        [
            DefaultPrefix + "ERROR:  invalid input syntax for type integer: \"abc\"",
            DefaultPrefix + "ERROR:  invalid input syntax for type integer: \"def\"",
            DefaultPrefix + "ERROR:  could not read block 12 in file \"base/16384/2619\": read only 0 of 8192 bytes",
            DefaultPrefix + "ERROR:  could not read block 99 in file \"base/16384/2620\": read only 0 of 8192 bytes",
            DefaultPrefix + "ERROR:  function f1(integer) does not exist",
            DefaultPrefix + "ERROR:  function f2(integer) does not exist",
            "",
        ]));

        Assert.Equal(6, census.EntriesRead);
        Assert.Equal(0, census.GroupsDropped);

        var invalid = Assert.Single(census.Groups, g => g.MessageText == "invalid input syntax for type integer: \"?\"");
        Assert.Equal(2, invalid.Occurrences);
        Assert.Equal(StoreLogClassifier.UnclassifiedClass, invalid.EventClass);
        Assert.Equal(DefaultPrefix + "ERROR:  invalid input syntax for type integer: \"?\"", invalid.SampleLine);
        Assert.Equal(
            "invalid input syntax for type integer: \"?\"",
            StoreLogClassifier.DisplayMessageOf(invalid.EventClass, invalid.MessageText, invalid.SampleLine));

        var block = Assert.Single(census.Groups, g => g.EventClass == "data_integrity");
        Assert.Equal("could not read block ? in file \"?\": read only ? of ? bytes", block.MessageText);
        Assert.Equal(2, block.Occurrences);

        /* A digit glued to a name is part of the name: two missing functions are two messages. */
        Assert.Equal(2, census.Groups.Count(g => g.MessageText!.StartsWith("function f", StringComparison.Ordinal)));

        /* The key is idempotent, which is what lets the re-mask pass and the reader re-derive it from a stored row. */
        Assert.Equal(invalid.MessageText, StoreLogClassifier.GroupingKeyOf(invalid.MessageText!));
        Assert.Equal(block.MessageText, StoreLogClassifier.GroupingKeyOf(block.MessageText!));

        /* A slow statement's key IS its text, the normalized statement with no duration, so it shows the key. */
        Assert.Equal(
            "statement: SELECT ?",
            StoreLogClassifier.DisplayMessageOf(StoreLogClassifier.SlowStatementClass, "statement: SELECT ?", DefaultPrefix + "LOG:  duration: 6000.000 ms  statement: SELECT ?"));
    }

    /// <summary>
    /// #3944's review, through the store log's own capture: an entry that is not prose keeps no SQL literal either.
    /// An auto_explain plan logged at WARNING keeps its duration line and withholds the plan (its Query Text is the
    /// statement), and postgres_fdw's unquoted <c>remote SQL command:</c> CONTEXT frame is normalized like a quoted
    /// one. The key tells two messages apart by their words, so an apostrophe never pairs across a message.
    /// </summary>
    [Fact]
    public void APlanAndARemoteCommand_KeepNoLiteral_AndAnApostropheIsNotAQuote()
    {
        var census = StoreLogClassifier.Classify(string.Join("\n",
        [
            DefaultPrefix + "WARNING:  duration: 7001.250 ms  plan:",
            "\tQuery Text: SELECT * FROM t WHERE code = 'Leak3944p'",
            "\tSeq Scan on t  (cost=0.00..1.01 rows=1 width=4)",
            DefaultPrefix + "ERROR:  canceling statement due to statement timeout",
            DefaultPrefix + "CONTEXT:  remote SQL command: SELECT id FROM public.t WHERE ((code = 'Leak3944q'::text))",
            DefaultPrefix + "ERROR:  customer's order 12 wasn't found",
            DefaultPrefix + "ERROR:  customer's invoice 12 wasn't found",
            "",
        ]));

        foreach (var group in census.Groups)
        {
            Assert.DoesNotContain("Leak3944", group.MessageText + group.SampleLine, StringComparison.Ordinal);
        }

        var plan = Assert.Single(census.Groups, g => g.MessageText == "duration: ? ms  plan:");
        Assert.Equal(
            DefaultPrefix + "WARNING:  duration: 7001.250 ms  plan:\n\t" + PgLogTextRedactor.WithheldPlan,
            plan.SampleLine);

        var timeout = Assert.Single(census.Groups, g => g.EventClass == "statement_timeout");
        Assert.EndsWith("CONTEXT:  remote SQL command: SELECT id FROM public.t WHERE ((code = '?'::text))", timeout.SampleLine, StringComparison.Ordinal);

        Assert.Contains(census.Groups, g => g.MessageText == "customer's order ? wasn't found");
        Assert.Contains(census.Groups, g => g.MessageText == "customer's invoice ? wasn't found");
    }

    /// <summary>
    /// #3944's review, on lines PostgreSQL 18.6 wrote. Statement logging is SQL where a message stands, so a
    /// Contains rule never claims it: a slow statement that mentions a retained class's phrase stays a slow
    /// statement, normalized and its bind parameters dropped, and log_statement's own line stays routine, instead of
    /// both being kept as written under <c>worker_slots_exhausted</c>. And the values a PL/pgSQL STRICT error ran
    /// with (<c>print_strict_params</c>) are normalized like SQL in the ERROR's DETAIL.
    /// </summary>
    [Fact]
    public void StatementLoggingAndAStatementsParameters_AreReadAsSql()
    {
        var census = StoreLogClassifier.Classify(string.Join("\n",
        [
            DefaultPrefix + "LOG:  duration: 6012.500 ms  execute <unnamed>: SELECT count(*) FROM log WHERE m LIKE '%out of background worker%' AND k = $1",
            DefaultPrefix + "DETAIL:  Parameters: $1 = 'Leak3944g'",
            DefaultPrefix + "LOG:  execute <unnamed>: SELECT 'out of background worker', $1",
            DefaultPrefix + "DETAIL:  Parameters: $1 = 'Leak3944h'",
            DefaultPrefix + "LOG:  statement: SELECT 'out of background worker', 'Leak3944i'",
            DefaultPrefix + "ERROR:  query returned no rows",
            DefaultPrefix + "DETAIL:  parameters: p_secret = 'Leak3944j', p_n = '4111'",
            DefaultPrefix + "CONTEXT:  PL/pgSQL function probe_strict(text,integer) line 5 at SQL statement",
            DefaultPrefix + "LOG:  failed to launch job 1003 \"Compression Policy [1003]\": out of background workers",
            "",
        ]));

        foreach (var group in census.Groups)
        {
            Assert.DoesNotContain("Leak3944", group.MessageText + group.SampleLine, StringComparison.Ordinal);
        }

        var slow = Assert.Single(census.Groups, g => g.EventClass == StoreLogClassifier.SlowStatementClass);
        Assert.Equal("execute <unnamed>: SELECT count(*) FROM log WHERE m LIKE '?' AND k = $1", slow.MessageText);
        Assert.Equal(2, census.Groups.Where(g => g.EventClass == StoreLogClassifier.RoutineClass).Sum(g => g.Occurrences));

        var strict = Assert.Single(census.Groups, g => g.MessageText == "query returned no rows");
        Assert.Contains("DETAIL:  parameters: p_secret = '?', p_n = '?'", strict.SampleLine, StringComparison.Ordinal);

        /* TimescaleDB's own line is still the class the rule names. */
        Assert.Equal("worker_slots_exhausted", Assert.Single(census.Groups, g => g.Severity == "LOG" && g.MessageText is not null && g.EventClass != StoreLogClassifier.SlowStatementClass).EventClass);
    }

    /// <summary>
    /// #3944's review: releases through 3.8.0 opened an entry on any line holding a field token, a statement's
    /// tab-led continuation included, so a stored row can be a fragment of another entry's SQL whose lexer state is
    /// unknowable. It keeps no text, and neither does a line of statement logging those releases let a Contains rule
    /// claim. And a slow statement's stored key survives a sample the cap cut inside a normalized token: the sample
    /// re-reads withheld, the key does not fold into one withheld key.
    /// </summary>
    [Fact]
    public void AStoredFragment_KeepsNoText_AndACappedSlowStatement_KeepsItsKey()
    {
        Assert.Equal(
            ((string?)null, (string?)null),
            StoreLogClassifier.MaskStoredEvent(
                StoreLogClassifier.UnclassifiedClass, "noted", "\t-- ERROR:  noted\n\tFROM creds WHERE pw = 'Leak3944f'"));

        const string key = "statement: SELECT a FROM t WHERE b = '?'";
        const string capped = DefaultPrefix + "LOG:  duration: 6000.000 ms  statement: SELECT a FROM t WHERE b = '?";
        var (keptKey, sample) = StoreLogClassifier.MaskStoredEvent(StoreLogClassifier.SlowStatementClass, key, capped);
        Assert.Equal(key, keptKey);
        Assert.Equal(DefaultPrefix + "LOG:  duration: 6000.000 ms  statement: " + StoreLogClassifier.WithheldStatement, sample);
        Assert.Equal((keptKey, sample), StoreLogClassifier.MaskStoredEvent(StoreLogClassifier.SlowStatementClass, keptKey, sample));

        /* A line of statement logging an older build filed under a Contains rule's class keeps no text either:
           its message is SQL. The class's own line is brought up as usual. */
        Assert.Equal(
            ((string?)null, (string?)null),
            StoreLogClassifier.MaskStoredEvent(
                "worker_slots_exhausted",
                "statement: SELECT 'out of background worker', 'Leak3944k'",
                DefaultPrefix + "LOG:  statement: SELECT 'out of background worker', 'Leak3944k'"));
        Assert.Equal(
            ("failed to launch job ? \"?\": out of background workers",
                DefaultPrefix + "LOG:  failed to launch job 1003 \"Compression Policy [1003]\": out of background workers"),
            StoreLogClassifier.MaskStoredEvent(
                "worker_slots_exhausted",
                "failed to launch job 1003 \"Compression Policy [1003]\": out of background workers",
                DefaultPrefix + "LOG:  failed to launch job 1003 \"Compression Policy [1003]\": out of background workers"));
    }

    /// <summary>
    /// A statement cut inside a literal (a read boundary, the sample cap, a literal the entry never closes) is
    /// WITHHELD, not kept as it stood: no mask can know what the cut hid (#3915's review).
    /// </summary>
    [Fact]
    public void AStatementCutInsideALiteral_IsWithheld()
    {
        var timeout = Assert.Single(StoreLogClassifier.Classify(
            DefaultPrefix + "ERROR:  canceling statement due to statement timeout\n"
            + DefaultPrefix + "STATEMENT:  UPDATE notes SET body = 'token=Leak3915f\n").Groups);
        Assert.Contains(StoreLogClassifier.WithheldStatement, timeout.SampleLine, StringComparison.Ordinal);
        Assert.DoesNotContain("Leak3915f", timeout.SampleLine, StringComparison.Ordinal);

        var slow = Assert.Single(StoreLogClassifier.Classify(
            DefaultPrefix + "LOG:  duration: 6000.000 ms  statement: UPDATE notes SET body = 'token=Leak3915g\n").Groups);
        Assert.Equal("statement: " + StoreLogClassifier.WithheldStatement, slow.MessageText);
        Assert.DoesNotContain("Leak3915g", slow.SampleLine, StringComparison.Ordinal);
    }

    /// <summary>
    /// A tab-leading line continues the entry above it whatever it holds (#3915's review): a statement whose
    /// literal spans lines containing <c>ERROR:  </c> or <c>DETAIL:  </c> must neither open an unmasked entry of
    /// its own nor cut the statement short.
    /// </summary>
    [Fact]
    public void ATabContinuationLine_NeverOpensAnEntryOrEndsAStatement()
    {
        var census = StoreLogClassifier.Classify(
            DefaultPrefix + "LOG:  duration: 6001.000 ms  execute <unnamed>: \n"
            + "\tSELECT 'x\n"
            + "\tERROR:  not an entry\n"
            + "\tDETAIL:  not a field', 'Leak3915h'\n");

        Assert.Equal(1, census.EntriesRead);
        var slow = Assert.Single(census.Groups);
        Assert.Equal(StoreLogClassifier.SlowStatementClass, slow.EventClass);
        Assert.Equal("execute <unnamed>: SELECT '?', '?'", slow.MessageText);
        Assert.DoesNotContain("Leak3915h", slow.SampleLine, StringComparison.Ordinal);
    }

    /// <summary>
    /// The re-mask of rows stored before this build (#3915, #3944): a raw row comes back with its SQL normalized and
    /// its message re-keyed, its prose as written, a first-#3899-build slow-statement row comes back in this
    /// build's statement form, and a row already brought up comes back unchanged, which is what lets the sweep's
    /// pass run over the whole table.
    /// </summary>
    [Fact]
    public void MaskStoredEvent_RemasksRawRows_AndIsIdempotent()
    {
        const string rawTimeout = DefaultPrefix + "ERROR:  canceling statement due to statement timeout\n"
            + DefaultPrefix + "STATEMENT:  ALTER ROLE admin PASSWORD 'Leak3915i'";
        var (timeoutMessage, timeoutSample) = StoreLogClassifier.MaskStoredEvent(
            "statement_timeout", "canceling statement due to statement timeout", rawTimeout);
        Assert.Equal("canceling statement due to statement timeout", timeoutMessage);
        Assert.Contains("STATEMENT:  ALTER ROLE admin PASSWORD '?'", timeoutSample, StringComparison.Ordinal);
        Assert.Equal((timeoutMessage, timeoutSample), StoreLogClassifier.MaskStoredEvent("statement_timeout", timeoutMessage, timeoutSample));

        /* A pre-#3944 row whose message was the text: re-keyed from its sample, and the sample's quoted input value,
           one of PostgreSQL's own value-bearing forms, masked in its slot; the walk brings a row stored under the
           earlier rules to the current ones. */
        const string rawInvalid = DefaultPrefix + "ERROR:  invalid input syntax for type integer: \"Kept3944i\"";
        var (invalidKey, invalidSample) = StoreLogClassifier.MaskStoredEvent(
            StoreLogClassifier.UnclassifiedClass, "invalid input syntax for type integer: \"Kept3944i\"", rawInvalid);
        Assert.Equal("invalid input syntax for type integer: \"?\"", invalidKey);
        Assert.Equal(DefaultPrefix + "ERROR:  invalid input syntax for type integer: \"?\"", invalidSample);
        Assert.Equal((invalidKey, invalidSample), StoreLogClassifier.MaskStoredEvent(StoreLogClassifier.UnclassifiedClass, invalidKey, invalidSample));

        const string rawSlow = DefaultPrefix + "LOG:  duration: 6120.004 ms  execute <unnamed>: \n\tSELECT a FROM t WHERE b = 'Leak3915j'";
        var (slowMessage, slowSample) = StoreLogClassifier.MaskStoredEvent(
            StoreLogClassifier.SlowStatementClass, "duration: 6120.004 ms  execute <unnamed>: ", rawSlow);
        Assert.Equal("execute <unnamed>: SELECT a FROM t WHERE b = '?'", slowMessage);
        Assert.DoesNotContain("Leak3915j", slowSample, StringComparison.Ordinal);
        Assert.Equal((slowMessage, slowSample), StoreLogClassifier.MaskStoredEvent(StoreLogClassifier.SlowStatementClass, slowMessage, slowSample));

        /* A first-build slow-statement row the rewrite cannot name a statement for keeps no text at all. */
        Assert.Equal(((string?)null, (string?)null), StoreLogClassifier.MaskStoredEvent(
            StoreLogClassifier.SlowStatementClass, "duration: 0.412 ms", DefaultPrefix + "LOG:  duration: 0.412 ms"));
    }

    /// <summary>
    /// #3920's review: the SQL PostgreSQL writes into DETAIL and CONTEXT was masked as prose, so literals survived.
    /// Affected: a deadlock's DETAIL, which carries each process's query; a crash's DETAIL, which carries the query
    /// the failed process was running; and a function's CONTEXT, which carries the statement it was running,
    /// unescaped and around quoted identifiers of its own. All three are masked as SQL now. The store keeps each
    /// entry for 400 days and the viewer and mcp roles read it.
    /// </summary>
    [Fact]
    public void TheSqlInsideDetailAndContext_IsMaskedAsSql()
    {
        var census = StoreLogClassifier.Classify(string.Join("\n",
        [
            DefaultPrefix + "ERROR:  deadlock detected",
            DefaultPrefix + "DETAIL:  Process 5012 waits for ShareLock on transaction 809; blocked by process 5013.",
            "\tProcess 5013 waits for ShareLock on transaction 810; blocked by process 5012.",
            "\tProcess 5012: UPDATE accounts SET balance = balance - 250000 WHERE card = 4111111111111111",
            "\tProcess 5013: UPDATE accounts SET note = E'client\\'s pin Leak3920a', token = $t$Leak3920b$t$",
            DefaultPrefix + "HINT:  See server log for query details.",
            DefaultPrefix + "STATEMENT:  UPDATE accounts SET balance = balance - 250000 WHERE card = 4111111111111111",
            DefaultPrefix + "LOG:  server process (PID 6100) was terminated by exception 0xC0000005",
            DefaultPrefix + "DETAIL:  Failed process was running: UPDATE creds SET secret = 'Leak3920c",
            DefaultPrefix + "ERROR:  canceling statement due to statement timeout",
            DefaultPrefix + "CONTEXT:  SQL statement \"UPDATE \"o'k\" SET a = 'x', b = 'Leak3920d' WHERE c = 1\"",
            "\tPL/pgSQL function f() line 3 at SQL statement",
            "",
        ]));

        var retained = census.Groups.Where(g => g.MessageText is not null).ToList();
        Assert.Equal(3, retained.Count);
        foreach (var group in retained)
        {
            Assert.DoesNotContain("Leak3920", group.MessageText + group.SampleLine, StringComparison.Ordinal);
            Assert.DoesNotContain("4111111111111111", group.MessageText + group.SampleLine, StringComparison.Ordinal);
            Assert.DoesNotContain("250000", group.MessageText + group.SampleLine, StringComparison.Ordinal);
        }

        var deadlock = retained.Single(g => g.EventClass == "deadlock").SampleLine!;
        Assert.Contains("DETAIL:  Process 5012 waits for ShareLock on transaction 809; blocked by process 5013.", deadlock, StringComparison.Ordinal);
        Assert.Contains("\tProcess 5012: UPDATE accounts SET balance = balance - ? WHERE card = ?", deadlock, StringComparison.Ordinal);
        Assert.Contains("\tProcess 5013: UPDATE accounts SET note = '?', token = '?'", deadlock, StringComparison.Ordinal);

        var crash = retained.Single(g => g.EventClass == "crash_recovery").SampleLine!;
        Assert.Contains("DETAIL:  Failed process was running: " + StoreLogClassifier.WithheldStatement, crash, StringComparison.Ordinal);

        var timeout = retained.Single(g => g.EventClass == "statement_timeout").SampleLine!;
        Assert.Contains("CONTEXT:  SQL statement \"UPDATE \"o'k\" SET a = '?', b = '?' WHERE c = ?\"", timeout, StringComparison.Ordinal);
        Assert.Contains("\tPL/pgSQL function f() line 3 at SQL statement", timeout, StringComparison.Ordinal);

        /* Stored rows come back the same when the re-mask pass reads them again. */
        foreach (var group in retained)
        {
            Assert.Equal(
                (group.MessageText, group.SampleLine),
                StoreLogClassifier.MaskStoredEvent(group.EventClass, group.MessageText, group.SampleLine));
        }
    }

    /// <summary>
    /// #3944: a retained entry's prose is kept as PostgreSQL wrote it wherever it sits: a message that runs onto
    /// the next line, a HINT, a LOCATION with a command's stderr after it (<c>log_error_verbosity =
    /// verbose</c>), and the text before a field token on a line that merely contains one (an archive command's
    /// stderr). #3920's reviews masked each of these; none is SQL. What a syntax error quotes after
    /// <c>at or near</c> IS SQL (#3996's review), and this fixture's first message kept an unterminated literal's
    /// text as written until that ruling: it is the pin's own case below.
    /// </summary>
    [Fact]
    public void TheMessageHintLocationAndAForeignHead_AreKeptAsWritten()
    {
        string[] entry =
        [
            DefaultPrefix + "ERROR:  invalid input syntax for type integer: \"Kept3944g",
            "\tnext line\"",
            DefaultPrefix + "HINT:  Use an escape string such as E'Kept3944h'.",
        ];
        string[] location =
        [
            DefaultPrefix + "ERROR:  canceling statement due to statement timeout",
            DefaultPrefix + "LOCATION:  ProcessInterrupts, postgres.c:3383",
            "\tcp: cannot stat 'Kept3944i': No such file or directory",
        ];
        const string foreign = "archive stderr 'Kept3944j' ERROR:  canceling statement due to lock timeout";

        var census = StoreLogClassifier.Classify(string.Join("\n", [.. entry, .. location, foreign, ""]));
        var retained = census.Groups.Where(g => g.MessageText is not null).ToList();

        /* The first message's quoted value is one of PostgreSQL's own value-bearing forms: that slot alone is masked,
           its run onto the next line with it, and the HINT after it is kept as written. */
        Assert.Equal(
            DefaultPrefix + "ERROR:  invalid input syntax for type integer: \"?\"\n" + entry[2],
            retained.Single(g => g.EventClass == StoreLogClassifier.UnclassifiedClass).SampleLine);
        Assert.Equal(string.Join("\n", location), retained.Single(g => g.EventClass == "statement_timeout").SampleLine);
        Assert.Equal(foreign, retained.Single(g => g.EventClass == "lock_timeout").SampleLine);

        /* #3996's review (3): the scanner quotes the statement from its error token on, so an unterminated
           literal's value is in the message, and the grouping key read it. Withheld in both. */
        var syntax = StoreLogClassifier.Classify(string.Join("\n",
        [
            DefaultPrefix + "ERROR:  unterminated quoted string at or near \"'Leak3996s",
            "\t\"",
            DefaultPrefix + "STATEMENT:  SELECT 'Leak3996s",
            DefaultPrefix + "ERROR:  syntax error at or near \"'Leak3996t'\" at character 28",
            "",
        ]));
        Assert.Equal(2, syntax.Groups.Count);
        Assert.All(syntax.Groups, g => Assert.DoesNotContain("Leak3996", g.MessageText + g.SampleLine, StringComparison.Ordinal));
        Assert.Contains(syntax.Groups, g => g.SampleLine == DefaultPrefix + "ERROR:  unterminated quoted string at or near \""
            + StoreLogClassifier.WithheldStatement + "\"\n" + DefaultPrefix + "STATEMENT:  " + StoreLogClassifier.WithheldStatement);
        Assert.Contains(syntax.Groups, g => g.SampleLine == DefaultPrefix + "ERROR:  syntax error at or near \"'?'\" at character 28");
        foreach (var group in syntax.Groups)
        {
            Assert.Equal((group.MessageText, group.SampleLine), StoreLogClassifier.MaskStoredEvent(group.EventClass, group.MessageText, group.SampleLine));
        }
    }

    /// <summary>
    /// #3996's review (1), the store's half. A deadlock report whose entry ends at its DETAIL was cut between its
    /// lines (DeadLockReport always writes its HINT), so a head after a query that did not read to its end may be a
    /// look-alike inside that query's literal: withheld with every query after it. The same report with its HINT
    /// reads the next query from its own first character.
    /// </summary>
    [Fact]
    public void ACutDeadlockReport_TrustsNoHeadAfterAQueryThatDidNotReadToItsEnd()
    {
        string[] report =
        [
            DefaultPrefix + "ERROR:  deadlock detected",
            DefaultPrefix + "DETAIL:  Process 100 waits for ShareLock on transaction 5; blocked by process 200.",
            "\tProcess 200 waits for ShareLock on transaction 6; blocked by process 100.",
            "\tProcess 100: UPDATE users SET bio = 'x",
            "\tProcess 200: y', api_key = 'sk_live_Leak3996u', motto = '--' WHERE id = 5",
        ];

        var cut = Assert.Single(StoreLogClassifier.Classify(string.Join("\n", [.. report, ""])).Groups).SampleLine!;
        Assert.DoesNotContain("Leak3996", cut, StringComparison.Ordinal);
        Assert.EndsWith(
            "\tProcess 100: " + StoreLogClassifier.WithheldStatement + "\n\tProcess 200: " + StoreLogClassifier.WithheldStatement,
            cut,
            StringComparison.Ordinal);

        var whole = Assert.Single(StoreLogClassifier.Classify(string.Join("\n",
        [
            DefaultPrefix + "ERROR:  deadlock detected",
            DefaultPrefix + "DETAIL:  Process 100 waits for ShareLock on transaction 5; blocked by process 200.",
            "\tProcess 200 waits for ShareLock on transaction 6; blocked by process 100.",
            "\tProcess 100: UPDATE t SET a = 'x",
            "\tProcess 200: UPDATE t SET pw = 'Leak3996v' WHERE id = 5",
            DefaultPrefix + "HINT:  See server log for query details.",
            "",
        ])).Groups).SampleLine!;
        Assert.Contains(
            "\tProcess 100: " + StoreLogClassifier.WithheldStatement + "\n\tProcess 200: UPDATE t SET pw = '?' WHERE id = ?\n",
            whole,
            StringComparison.Ordinal);
        Assert.Equal(whole, StoreLogClassifier.MaskStoredEvent("deadlock", "deadlock detected", whole).Sample);
    }

    /// <summary>
    /// #3996's review (2), the store's half. Under a translated lc_messages a field's label is not one this reader
    /// knows: a Spanish <c>SENTENCIA:</c> line folded into the block above and kept its SQL as prose, and the
    /// earliest KNOWN token on it, <c>ERROR:  </c> inside the statement's literal, opened an entry from the middle
    /// of the SQL. Now a line's field is the label its first label-shaped colon ends, in any shipped catalogue, and
    /// a line whose label is not one this reader knows is withheld with the rest of its entry: a German
    /// <c>FEHLER:</c> line's untranslated <c>DETAIL:</c> is its own, not the entry's above. A row an earlier
    /// release stored from inside such a literal keeps no text.
    /// </summary>
    [Fact]
    public void ATranslatedLabel_IsWithheld_AndNeverOpensAnEntryFromInsideItsSql()
    {
        var spanish = StoreLogClassifier.Classify(string.Join("\n",
        [
            DefaultPrefix + "ERROR:  llave duplicada viola restriccion de unicidad \"users_pkey\"",
            DefaultPrefix + "DETALLE:  Ya existe la llave (id)=(5).",
            DefaultPrefix + "SENTENCIA:  INSERT INTO users (id, api_key) VALUES (5, 'ERROR:  sk_live_Leak3996w')",
            "",
        ]));
        Assert.Equal(1, spanish.EntriesRead);
        Assert.Equal(
            DefaultPrefix + "ERROR:  llave duplicada viola restriccion de unicidad \"users_pkey\"\n" + StoreLogClassifier.WithheldLines,
            Assert.Single(spanish.Groups).SampleLine);

        var german = StoreLogClassifier.Classify(string.Join("\n",
        [
            DefaultPrefix + "FATAL:  Verbindung zum Client wurde verloren",
            DefaultPrefix + "FEHLER:  Verklemmung (Deadlock) entdeckt",
            DefaultPrefix + "DETAIL:  Prozess 4504 wartet auf ShareLock",
            "\tProzess 4504: UPDATE t SET pw = 'Leak3996x'",
            DefaultPrefix + "ANWEISUNG:  Schluessel \"(id)=(5)\" existiert bereits. 'Leak3996x'",
            "",
        ]));
        Assert.Equal(
            DefaultPrefix + "FATAL:  Verbindung zum Client wurde verloren\n" + StoreLogClassifier.WithheldLines,
            Assert.Single(german.Groups).SampleLine);

        /* Turkish and Korean write four labels and one with no space after the colon. */
        var noSpace = StoreLogClassifier.Classify(string.Join("\n",
        [
            DefaultPrefix + "ERROR:  x",
            DefaultPrefix + "ORTAM:SQL ifadesi \"SELECT 'ERROR:  Leak3996y'\"",
            DefaultPrefix + "ERROR:  y",
            DefaultPrefix + "쿼리:SELECT 'FATAL:  Leak3996y'",
            "",
        ]));
        Assert.Equal(2, noSpace.EntriesRead);
        Assert.All(noSpace.Groups, g => Assert.DoesNotContain("Leak3996", g.MessageText + g.SampleLine, StringComparison.Ordinal));

        /* A row an earlier release stored from the middle of such a literal, and a slow statement whose DETAIL a
           translated catalogue labelled: the first keeps no text, the second's statement stops at that line. */
        Assert.Equal(
            (null, null),
            StoreLogClassifier.MaskStoredEvent(
                StoreLogClassifier.UnclassifiedClass,
                "sk_live_Leak3996z')",
                DefaultPrefix + "SENTENCIA:  INSERT INTO users (id, api_key) VALUES (5, 'ERROR:  sk_live_Leak3996z')"));
        var slow = Assert.Single(StoreLogClassifier.Classify(string.Join("\n",
        [
            DefaultPrefix + "LOG:  duration: 6000.000 ms  execute <unnamed>: SELECT 1 FROM t WHERE a = $1",
            DefaultPrefix + "DETALLE:  parámetros: $1 = 'Leak3996z'",
            "",
        ])).Groups);
        Assert.Equal("execute <unnamed>: SELECT ? FROM t WHERE a = $1", slow.MessageText);
        Assert.DoesNotContain("Leak3996", slow.SampleLine, StringComparison.Ordinal);
    }

    /// <summary>
    /// #3996's round-2 review, #4006, the store's half: es, id and ja keep the ERROR label in English, so a translated
    /// syntax error is a retained entry, and its token was kept verbatim in the sample and the message shown: only
    /// the English <c> at or near "</c> was read. Every catalogue's form is read now, in the sample, the message shown
    /// and the grouping key alike. A Japanese token comes FIRST and can run over lines, and the key read the entry's
    /// first line alone, which names no form, so it kept the token's first line: the key is read off the kept entry
    /// now. A Japanese entry cut before its closing is withheld from its opening quote, and so is a one-line sample
    /// an earlier release stored that the cap cut.
    /// </summary>
    [Fact]
    public void ATranslatedSyntaxError_KeepsNoTokenInItsSampleMessageOrKey()
    {
        const string W = StoreLogClassifier.WithheldStatement;
        var census = StoreLogClassifier.Classify(string.Join("\n",
        [
            DefaultPrefix + "ERROR:  \"'4111-1111-1111-1111'\"またはその近辺で構文エラー(40文字目)",
            DefaultPrefix + "文:  INSERT INTO cards VALUES (1 '4111-1111-1111-1111')",
            DefaultPrefix + "ERROR:  una cadena de caracteres entre comillas está inconclusa en o cerca de «'hunter2, 'sk_live_Leak4006n')» en carácter 45",
            DefaultPrefix + "SENTENCIA:  INSERT INTO u VALUES ('bob''s', 'hunter2, 'sk_live_Leak4006n')",
            DefaultPrefix + "ERROR:  'kesalahan sintaks' pada atau didekat « 'Leak4006o' » pada karakter 12",
            DefaultPrefix + "ERROR:  \"$$ -- deploy key Leak4006p",
            "\tBEGIN RAISE NOTICE 'x';",
            "\tEND\"またはその近辺で文字列のドル引用符が閉じていません(20文字目)",
            DefaultPrefix + "ERROR:  \"$$ -- deploy key Leak4006q",
            "\tBEGIN RAISE NOTICE 'x';",
            "",
        ]));
        Assert.Equal(5, census.EntriesRead);
        Assert.All(census.Groups, g => Assert.DoesNotContain("Leak4006", g.MessageText + g.SampleLine, StringComparison.Ordinal));
        Assert.All(census.Groups, g => Assert.DoesNotContain("4111", g.MessageText + g.SampleLine, StringComparison.Ordinal));

        (string Key, string Sample, string Shown)[] expected =
        [
            (
                "\"?\"またはその近辺で構文エラー(?文字目)",
                DefaultPrefix + "ERROR:  \"'?'\"またはその近辺で構文エラー(40文字目)\n" + StoreLogClassifier.WithheldLines,
                "\"'?'\"またはその近辺で構文エラー(40文字目)"),
            (
                "una cadena de caracteres entre comillas está inconclusa en o cerca de «" + W + "» en carácter ?",
                DefaultPrefix + "ERROR:  una cadena de caracteres entre comillas está inconclusa en o cerca de «" + W + "» en carácter 45\n"
                    + StoreLogClassifier.WithheldLines,
                "una cadena de caracteres entre comillas está inconclusa en o cerca de «" + W + "» en carácter 45"),
            (
                "'?' pada atau didekat « '?' » pada karakter ?",
                DefaultPrefix + "ERROR:  'kesalahan sintaks' pada atau didekat « '?' » pada karakter 12",
                "'kesalahan sintaks' pada atau didekat « '?' » pada karakter 12"),
            (
                "\"?\"またはその近辺で文字列のドル引用符が閉じていません(?文字目)",
                DefaultPrefix + "ERROR:  \"" + W + "\"またはその近辺で文字列のドル引用符が閉じていません(20文字目)",
                "\"" + W + "\"またはその近辺で文字列のドル引用符が閉じていません(20文字目)"),
            ("\"?\"", DefaultPrefix + "ERROR:  \"" + W + "\"", "\"" + W + "\""),
        ];
        Assert.Equal(expected.Length, census.Groups.Count);
        foreach (var (key, sample, shown) in expected)
        {
            var group = Assert.Single(census.Groups, g => g.MessageText == key);
            Assert.Equal(sample, group.SampleLine);
            Assert.Equal(shown, StoreLogClassifier.DisplayMessageOf(group.EventClass, group.MessageText, group.SampleLine));
            Assert.Equal((key, sample), StoreLogClassifier.MaskStoredEvent(group.EventClass, group.MessageText, group.SampleLine));
        }

        /* A row an earlier release stored as written, whose one line the cap cut inside a Japanese token. */
        var capped = (DefaultPrefix + "ERROR:  \"'Leak4006r " + new string('x', StoreLogClassifier.MaxSampleLength))[..StoreLogClassifier.MaxSampleLength];
        Assert.Equal(
            ("\"?\"", DefaultPrefix + "ERROR:  \"" + W + "\""),
            StoreLogClassifier.MaskStoredEvent(StoreLogClassifier.UnclassifiedClass, "\"'Leak4006r", capped));
    }

    /// <summary>
    /// #3996's round-2 review (1), the store's half. A Turkish or Korean label written with no space after its colon
    /// was a label only before a letter, and PL/pgSQL's QUERY companion is the function's body, which opens with a
    /// space (or a digit): <c>SORGU: BEGIN ... 'ERROR:  ...'</c> was no label, the ERROR inside the body opened an
    /// entry, and that entry's kept prefix carried the body's password. A named unpadded label is one whatever
    /// follows its colon, so such a line opens no field and is withheld; a row an earlier release stored from one
    /// keeps no text.
    /// </summary>
    [Fact]
    public void AnUnpaddedLabel_IsALabelWhateverFollowsItsColon()
    {
        var census = StoreLogClassifier.Classify(string.Join("\n",
        [
            DefaultPrefix + "HATA:  \"x\"  yerinde sözdizimi hatası",
            DefaultPrefix + "SORGU: BEGIN -- WARNING: legacy key below",
            "\tPERFORM dblink_connect('host=db user=app password=Leak4006s');",
            "\tEND x",
            DefaultPrefix + "오류:  구문 오류",
            DefaultPrefix + "쿼리: 1; SELECT 'x' AS a, 'ERROR: ' AS b, 'Leak4006s' AS c",
            DefaultPrefix + "HATA:  \"x\"  yerinde sözdizimi hatası",
            DefaultPrefix + "SORGU: BEGIN PERFORM dblink_connect('password=Leak4006s'); RAISE EXCEPTION 'ERROR:  bad %', x;",
            "\tEND x",
            DefaultPrefix + "ERROR:  x",
            DefaultPrefix + "ORTAM: PL/pgSQL function f() line 3 at RAISE 'ERROR:  Leak4006s'",
            "",
        ]));
        Assert.Equal(1, census.EntriesRead);
        Assert.Equal(DefaultPrefix + "ERROR:  x\n" + StoreLogClassifier.WithheldLines, Assert.Single(census.Groups).SampleLine);

        /* The managed prefix's pid in brackets after a database whose name ends in one is not a label. */
        const string managed = "2026-09-05 14:03:02 UTC:192.0.2.10(52345):app_user@검색쿼리:[5288]:ERROR:  y";
        Assert.Equal(managed, Assert.Single(StoreLogClassifier.Classify(managed + "\n").Groups).SampleLine);

        Assert.Equal(
            (null, null),
            StoreLogClassifier.MaskStoredEvent(
                StoreLogClassifier.UnclassifiedClass,
                "bad %', x;",
                DefaultPrefix + "SORGU: BEGIN PERFORM dblink_connect('password=Leak4006s'); RAISE EXCEPTION 'ERROR:  bad %', x;\n\tEND x"));
    }

    /// <summary>
    /// One slow query is ONE row however often it ran (#3904's review): the first version grouped by the
    /// duration line, so a panel polled every minute filled the 20-row budget with one statement and pushed the
    /// real signal out as "40 further distinct messages". Two different statements stay two rows.
    /// </summary>
    [Fact]
    public void RepeatsOfOneSlowStatement_GroupIntoOneRow_WhateverTheirDurations()
    {
        var lines = new List<string>();
        for (var i = 0; i < 45; i++)
        {
            lines.Add(DefaultPrefix + $"LOG:  duration: {6000 + i}.5{i % 10}0 ms  execute <unnamed>: ");
            lines.Add("\tSELECT count(*) FROM collect.wait_stats WHERE server_id = $1");
        }

        lines.Add(DefaultPrefix + "LOG:  duration: 9000.000 ms  execute <unnamed>: SELECT 1 FROM collect.query_stats");
        lines.Add("");

        var census = StoreLogClassifier.Classify(string.Join("\n", lines));
        var retained = census.Groups.Where(g => g.EventClass == StoreLogClassifier.SlowStatementClass).ToList();

        Assert.Equal(2, retained.Count);
        Assert.Equal(45, retained.Single(g => g.MessageText!.Contains("wait_stats", StringComparison.Ordinal)).Occurrences);
        Assert.Equal(0, census.GroupsDropped);
    }

    /// <summary>
    /// A duration line that names no statement is not a slow statement this class can name: <c>log_duration</c>'s
    /// bare line is counted as routine and keeps no text. auto_explain's plan, whose <c>Query Text</c> is the
    /// statement VERBATIM, is no longer routine (#5097): a plan in text format cannot be redacted, so it is kept
    /// as its head alone, with the plan withheld.
    /// </summary>
    [Fact]
    public void ADurationLineWithNoStatement_IsRoutine_AndATextPlanIsKeptAsItsHeadOnly()
    {
        var census = StoreLogClassifier.Classify(string.Join("\n",
        [
            DefaultPrefix + "LOG:  duration: 0.412 ms",
            DefaultPrefix + "LOG:  duration: 8123.001 ms  plan:",
            "\tQuery Text: SELECT * FROM t WHERE secret = 'Secret3904f'",
            "\tSeq Scan on t  (cost=0.00..1.01 rows=1 width=4)",
            "",
        ]));

        var routine = Assert.Single(census.Groups, g => g.EventClass == StoreLogClassifier.RoutineClass);
        Assert.Equal(1, routine.Occurrences);
        Assert.Null(routine.MessageText);
        Assert.Null(routine.SampleLine);

        var plan = Assert.Single(census.Groups, g => g.EventClass == StoreLogClassifier.SlowPlanClass);
        Assert.Equal(StoreLogClassifier.WithheldPlanMessage, plan.MessageText);
        Assert.Equal(
            DefaultPrefix + "LOG:  duration: 8123.001 ms  plan:\n\t" + PgLogTextRedactor.WithheldPlan,
            plan.SampleLine);
        Assert.DoesNotContain("Secret3904f", plan.SampleLine, StringComparison.Ordinal);
    }

    /* A PostgreSQL 16+ auto_explain JSON report, as the log writes it: the brackets EXPLAIN adds are stripped,
       so the root is an object, and every line of it is tab-led under the duration line. The planted values are
       distinct literals, one in each place a value can ride. */
    private static string[] JsonPlanEntry(string duration, string parameter, string literal, long? queryId = 4242)
    {
        var json = new[]
        {
            "{",
            "  \"Query Text\": \"SELECT * FROM orders WHERE code = '" + literal + "' AND id = $1\",",
            "  \"Query Parameters\": \"$1 = '" + parameter + "'\",",
            "  \"Plan\": {",
            "    \"Node Type\": \"Index Scan\",",
            "    \"Relation Name\": \"orders\",",
            "    \"Alias\": \"orders\",",
            "    \"Index Cond\": \"(orders.id = " + (parameter.Length + 770001) + ")\",",
            "    \"Filter\": \"((orders.code)::text = '" + literal + "'::text)\"",
            "  }" + (queryId is null ? string.Empty : ","),
        }.ToList();
        if (queryId is not null)
        {
            json.Add("  \"Query Identifier\": " + queryId);
        }

        json.Add("}");
        return [DefaultPrefix + "LOG:  duration: " + duration + " ms  plan:", .. json.Select(l => "\t" + l)];
    }

    /// <summary>
    /// #5097: an auto_explain JSON plan is KEPT as <c>slow_plan</c>, as the redacted JSON the monitored-target plan
    /// route stores. Every planted value is asserted absent by its exact string, in the message and in the sample,
    /// and the sample is asserted to BE the compact redacted JSON, so a classifier that stored the raw text (or that
    /// dropped the redaction) fails here.
    /// </summary>
    [Fact]
    public void AJsonPlan_IsKeptAsSlowPlan_WithNoStatementTextAndNoValue()
    {
        var census = StoreLogClassifier.Classify(string.Join("\n", JsonPlanEntry("12345.678", "BindLeak5097a", "LitLeak5097b")) + "\n");

        var plan = Assert.Single(census.Groups);
        Assert.Equal(StoreLogClassifier.SlowPlanClass, plan.EventClass);
        Assert.Equal("LOG", plan.Severity);
        Assert.StartsWith("plan ", plan.MessageText, StringComparison.Ordinal);
        Assert.EndsWith(" Index Scan queryid=4242", plan.MessageText, StringComparison.Ordinal);

        foreach (var planted in new[] { "BindLeak5097a", "LitLeak5097b", "Query Text", "Query Parameters", "770014", "SELECT * FROM orders" })
        {
            Assert.DoesNotContain(planted, plan.MessageText, StringComparison.Ordinal);
            Assert.DoesNotContain(planted, plan.SampleLine, StringComparison.Ordinal);
        }

        var firstLine = DefaultPrefix + "LOG:  duration: 12345.678 ms  plan:";
        var parsed = PgPlanLogParser.FromBlock(0, 0, "{\"Plan\":{\"Node Type\":\"Index Scan\",\"Relation Name\":\"orders\",\"Alias\":\"orders\",\"Index Cond\":\"(orders.id = 770014)\",\"Filter\":\"((orders.code)::text = 'LitLeak5097b'::text)\"},\"Query Identifier\":4242}");
        Assert.NotNull(parsed);
        Assert.Equal(firstLine + "\n\t" + parsed!.Value.PlanJson, plan.SampleLine);
        Assert.Equal("plan " + parsed.Value.PlanHash + " Index Scan queryid=4242", plan.MessageText);
        Assert.Contains("(orders.id = ?)", plan.SampleLine, StringComparison.Ordinal);
        /* System.Text.Json writes the apostrophe as \u0027, the same bytes the plan route stores. */
        Assert.Contains("\\u0027?\\u0027::text", plan.SampleLine, StringComparison.Ordinal);
    }

    /// <summary>One plan shape is one row however often it ran and whatever it ran with (the parameter value no longer
    /// splits the hash, #5103); a different shape is another row; a plan with no query identifier says <c>?</c>.</summary>
    [Fact]
    public void TwoRunsOfOnePlanShape_AreOneRow_AndAnotherShapeIsAnother()
    {
        var census = StoreLogClassifier.Classify(string.Join("\n",
            JsonPlanEntry("11000.1", "ParamOneA", "LitOneA")
                .Concat(JsonPlanEntry("19000.9", "ParamTwoB", "LitTwoB"))
                .Concat(JsonPlanEntry("15000.5", "ParamThreeC", "LitThreeC", queryId: null))) + "\n");

        var plans = census.Groups.Where(g => g.EventClass == StoreLogClassifier.SlowPlanClass).ToList();
        Assert.Equal(2, plans.Count);
        var withId = Assert.Single(plans, g => g.MessageText!.EndsWith("queryid=4242", StringComparison.Ordinal));
        Assert.Equal(2, withId.Occurrences);
        var withoutId = Assert.Single(plans, g => g.MessageText!.EndsWith("queryid=?", StringComparison.Ordinal));
        Assert.Equal(1, withoutId.Occurrences);
        foreach (var planted in new[] { "ParamOneA", "ParamTwoB", "ParamThreeC", "LitOneA", "LitTwoB", "LitThreeC" })
        {
            Assert.DoesNotContain(planted, string.Concat(plans.Select(p => p.MessageText + p.SampleLine)), StringComparison.Ordinal);
        }
    }

    /// <summary>#5114: two runs of one plan whose estimates and runtime counters differ are one row, and the kept sample
    /// still carries a capture's own estimates.</summary>
    [Fact]
    public void TwoRunsOfOneShape_WithDifferentEstimates_AreOneRow()
    {
        static string[] Entry(string duration, string cost, string rows) =>
        [
            DefaultPrefix + "LOG:  duration: " + duration + " ms  plan:",
            "\t{\"Plan\":{\"Node Type\":\"Index Scan\",\"Relation Name\":\"orders\",\"Alias\":\"orders\",\"Total Cost\":" + cost
                + ",\"Plan Rows\":" + rows + ",\"Actual Rows\":" + rows + ",\"Shared Hit Blocks\":" + rows + "},\"Query Identifier\":4242,\"Execution Time\":" + duration + "}",
        ];

        var census = StoreLogClassifier.Classify(string.Join("\n", Entry("11000.1", "8.5", "1").Concat(Entry("19000.9", "91234.5", "880000"))) + "\n");

        var plan = Assert.Single(census.Groups, g => g.EventClass == StoreLogClassifier.SlowPlanClass);
        Assert.Equal(2, plan.Occurrences);
        Assert.EndsWith(" Index Scan queryid=4242", plan.MessageText, StringComparison.Ordinal);
        Assert.Contains("\"Total Cost\":", plan.SampleLine, StringComparison.Ordinal);
    }

    /// <summary>A plan that parsed but is over the sample cap keeps its hash, top node and query id, and a size marker
    /// in place of the JSON: it still groups, and nothing of it is kept.</summary>
    [Fact]
    public void AParsedPlanOverTheCap_KeepsItsKey_AndASizeMarker()
    {
        var wide = string.Join(",", Enumerable.Range(0, 900).Select(i => "\"t.column_" + i + "\""));
        var tooBig = DefaultPrefix + "LOG:  duration: 14000.0 ms  plan:\n\t{\"Plan\": {\"Node Type\": \"Seq Scan\", \"Output\": [" + wide
            + "]}, \"Query Identifier\": 777, \"Query Text\": \"TooBigLeak5097\"}\n";

        var plan = Assert.Single(StoreLogClassifier.Classify(tooBig).Groups);

        Assert.Equal(StoreLogClassifier.SlowPlanClass, plan.EventClass);
        Assert.Matches("^plan [0-9A-F]{32} Seq Scan queryid=777$", plan.MessageText);
        Assert.Contains(StoreLogClassifier.PlanTooLargeMarker, plan.SampleLine, StringComparison.Ordinal);
        Assert.Matches(@"plan too large to keep: \d+ characters$", plan.SampleLine);
        Assert.True(plan.SampleLine!.Length <= StoreLogClassifier.MaxSampleLength);
        foreach (var planted in new[] { "TooBigLeak5097", "Seq Scan", "Query Text", "column_5" })
        {
            Assert.DoesNotContain(planted, plan.SampleLine, StringComparison.Ordinal);
        }
    }

    /// <summary>A tab-led body that parses as JSON but breaks an assumption of the reader (a non-string
    /// <c>Node Type</c>) is withheld and throws nothing.</summary>
    [Fact]
    public void APlanBodyThatThrowsInTheReader_IsWithheld_NotThrown()
    {
        var slab = DefaultPrefix + "LOG:  duration: 15000.0 ms  plan:\n\t{\"Plan\": {\"Node Type\": 1}}\n";

        var plan = Assert.Single(StoreLogClassifier.Classify(slab).Groups);

        Assert.Equal(StoreLogClassifier.WithheldPlanMessage, plan.MessageText);
        Assert.EndsWith("\n\t" + PgLogTextRedactor.WithheldPlan, plan.SampleLine, StringComparison.Ordinal);
    }

    /// <summary>A legacy <c>slow_statement</c> row whose sample is a plan head is emptied, as it was before plans were
    /// kept; it is not relabelled while staying in the slow-statement class.</summary>
    [Fact]
    public void ALegacySlowStatementRowHoldingAPlanHead_RemasksToNothing()
    {
        var sample = JsonPlanEntry("12345.678", "BindLeak5097c", "LitLeak5097d").Aggregate((a, b) => a + "\n" + b);

        Assert.Equal(
            ((string?)null, (string?)null),
            StoreLogClassifier.MaskStoredEvent(StoreLogClassifier.SlowStatementClass, "duration: 12345.678 ms  plan:", sample));
    }

    /// <summary>A plan that cannot be read whole keeps its head and the withheld marker, and nothing of the plan: JSON
    /// cut by a read boundary (the slab ends inside it), JSON that is not a plan, and JSON whose redacted form would
    /// pass the sample cap. Each stays <c>slow_plan</c>, because the first line decides the class.</summary>
    [Fact]
    public void APlanThatCannotBeReadWhole_KeepsOnlyItsHead()
    {
        var entry = JsonPlanEntry("12000.0", "CutParam5097", "CutLit5097");
        var cut = string.Join("\n", entry.Take(6)) + "\n";
        var notAPlan = string.Join("\n",
        [
            DefaultPrefix + "LOG:  duration: 13000.0 ms  plan:",
            "\t{\"Anything\": \"NotAPlanLeak5097\"}",
            "",
        ]);

        foreach (var slab in new[] { cut, notAPlan })
        {
            var census = StoreLogClassifier.Classify(slab);
            var plan = Assert.Single(census.Groups);
            Assert.Equal(StoreLogClassifier.SlowPlanClass, plan.EventClass);
            Assert.Equal(StoreLogClassifier.WithheldPlanMessage, plan.MessageText);
            Assert.EndsWith("\n\t" + PgLogTextRedactor.WithheldPlan, plan.SampleLine, StringComparison.Ordinal);
            foreach (var planted in new[] { "CutParam5097", "CutLit5097", "NotAPlanLeak5097", "Seq Scan", "Query Text" })
            {
                Assert.DoesNotContain(planted, plan.SampleLine, StringComparison.Ordinal);
            }
        }

        /* A slab whose first line is the tail of an entry the previous read classified opens no entry here. */
        var orphan = StoreLogClassifier.Classify(string.Join("\n", entry.Skip(1)) + "\n");
        Assert.Empty(orphan.Groups);
    }

    /// <summary>A forged label inside a plan is only a string in a tab-led line: it opens no entry, so the plan stays
    /// one <c>slow_plan</c> row and the forged severity is not read.</summary>
    [Fact]
    public void AForgedSeverityInsideAPlan_OpensNoEntry()
    {
        var entry = JsonPlanEntry("12000.0", "P", "ERROR:  forged 5097 FATAL:  x");
        var census = StoreLogClassifier.Classify(string.Join("\n", entry) + "\n");

        Assert.Equal(1, census.EntriesRead);
        var plan = Assert.Single(census.Groups);
        Assert.Equal(StoreLogClassifier.SlowPlanClass, plan.EventClass);
        Assert.DoesNotContain("forged 5097", plan.SampleLine, StringComparison.Ordinal);
    }

    /// <summary>The remask pass and the read path run <see cref="StoreLogClassifier.MaskStoredEvent"/> over rows already
    /// stored: a <c>slow_plan</c> row comes back unchanged, one stored with a value in it (a build that kept raw
    /// text) comes back without it, and a withheld row stays withheld.</summary>
    [Fact]
    public void MaskStoredEvent_IsIdempotentOnSlowPlanRows_AndRedactsAnUnredactedOne()
    {
        var census = StoreLogClassifier.Classify(string.Join("\n", JsonPlanEntry("12000.0", "IdemParam5097", "IdemLit5097")) + "\n");
        var plan = Assert.Single(census.Groups);

        var once = StoreLogClassifier.MaskStoredEvent(StoreLogClassifier.SlowPlanClass, plan.MessageText, plan.SampleLine);
        Assert.Equal((plan.MessageText, plan.SampleLine), once);
        Assert.Equal(once, StoreLogClassifier.MaskStoredEvent(StoreLogClassifier.SlowPlanClass, once.Message, once.Sample));

        var raw = string.Join("\n", JsonPlanEntry("12000.0", "IdemParam5097", "IdemLit5097"));
        var remasked = StoreLogClassifier.MaskStoredEvent(StoreLogClassifier.SlowPlanClass, "duration: 12000.0 ms  plan:", raw);
        Assert.Equal(plan.MessageText, remasked.Message);
        Assert.DoesNotContain("IdemParam5097", remasked.Sample, StringComparison.Ordinal);
        Assert.DoesNotContain("IdemLit5097", remasked.Sample, StringComparison.Ordinal);

        var withheld = StoreLogClassifier.Classify(DefaultPrefix + "LOG:  duration: 8000.0 ms  plan:\n\tQuery Text: SELECT 1\n");
        var kept = Assert.Single(withheld.Groups);
        Assert.Equal(
            (kept.MessageText, kept.SampleLine),
            StoreLogClassifier.MaskStoredEvent(StoreLogClassifier.SlowPlanClass, kept.MessageText, kept.SampleLine));

        /* A slow_plan row whose sample is not a plan head at all keeps no text. */
        Assert.Equal(
            (null, null),
            StoreLogClassifier.MaskStoredEvent(StoreLogClassifier.SlowPlanClass, "x", DefaultPrefix + "LOG:  checkpoint starting: time"));
    }

    /// <summary>
    /// Every class this build classifies into is exercised by the fixture, asserted as a SET against the
    /// classifier's own list.
    ///
    /// <para>A pin that enumerates the classes by hand cannot see the set grow: add a fourteenth class and
    /// every other test here still passes, having never touched it. Asserting the two as sets is what makes
    /// the new class's arrival the failure — and the arity literal beside it is what makes a class REMOVED
    /// without a fixture change fail too, which set equality alone would not catch if the fixture happened
    /// to stop covering it at the same time.</para>
    /// </summary>
    [Fact]
    public void TheFixtureExercisesEveryClassThisBuildHas()
    {
        var census = StoreLogClassifier.Classify(FullFixture());

        /* Vacuity floors, first. Every assertion below holds trivially over an empty census, and an empty
           census is exactly what a broken line split produces. */
        Assert.True(census.LinesRead > 0, "the fixture split into no lines at all");
        Assert.True(census.EntriesRead > 0, "the fixture produced no entries at all");
        Assert.True(census.Groups.Count > 0, "the fixture produced no groups at all");

        Assert.Equal(23, StoreLogClassifier.ClassNames.Count);

        var covered = census.Groups.Select(g => g.EventClass).ToHashSet(StringComparer.Ordinal);
        Assert.Equal(
            StoreLogClassifier.ClassNames.OrderBy(n => n, StringComparer.Ordinal).ToArray(),
            covered.OrderBy(n => n, StringComparer.Ordinal).ToArray());
    }

    /// <summary>
    /// The invariant every excluding rule rests on: it names its severities and anchors its text at the START
    /// of the message.
    ///
    /// <para>An exclusion fails toward a MISSED shape, which is the half of a guard whose mistakes are
    /// silent — the <c>NonStoreTeardownTokens</c> reasoning (#3036). A <c>Contains</c> excluding rule would
    /// silently swallow anything that mentioned the phrase; an unscoped one would swallow it at any severity.
    /// So the invariant is asserted TWICE, from two independent computations: this test's own loop over the
    /// shipped rule table, and the production predicate the surface's documentation refers to. Either one
    /// alone can be weakened without the other noticing.</para>
    /// </summary>
    [Fact]
    public void EveryExcludingRuleIsAnchoredAndSeverityScoped()
    {
        var excluding = StoreLogClassifier.Rules.Where(r => !r.Retained).ToArray();

        /* The population control: if no rule excludes anything, every assertion below is vacuous and the
           whole floor/signal split has quietly stopped existing. */
        Assert.True(excluding.Length >= 3, $"only {excluding.Length} excluding rule(s) — the counted floor is gone");

        foreach (var rule in excluding)
        {
            Assert.Equal(StoreLogClassifier.MatchKind.StartsWith, rule.Match);
            Assert.NotEmpty(rule.Severities);
            Assert.NotEmpty(rule.Text);
        }

        Assert.True(
            StoreLogClassifier.EveryExcludingRuleIsAnchoredAndSeverityScoped(),
            "the shipped predicate disagrees with this test's own scan of the same table");
    }

    /// <summary>
    /// No excluding rule's text may be a prefix of a retained rule's text at a shared severity — the
    /// ORDER-INDEPENDENT half.
    ///
    /// <para>Written after the anchoring pin above failed to notice a real weakening: shortening
    /// <c>admin_termination</c>'s text from the full administrative phrase to <c>terminating connection</c>
    /// leaves it anchored and severity-scoped, and still classifies
    /// <c>terminating connection because of crash of another server process</c> correctly — but only because
    /// <c>crash_recovery</c> happens to sit ABOVE it in the table. A safety property that rests on rule order
    /// is one nobody reading a rule can see, and one that breaks silently the next time the table is
    /// re-sorted. So the pair is refused outright rather than relying on the ordering that saves it.</para>
    /// </summary>
    [Fact]
    public void NoExcludingRuleCanShadowARetainedRule()
    {
        var offenders = StoreLogClassifier.ExcludingRulesThatCouldShadowARetainedRule();

        Assert.True(
            offenders.Count == 0,
            "an excluding rule's text is a prefix of a retained rule's at a shared severity, so only rule "
            + "ORDER keeps the retained shape visible: " + string.Join("; ", offenders));

        /* The population control: the check is only meaningful if both populations exist, and the shape it
           hunts is a StartsWith excluding rule against a StartsWith retained rule at a shared severity. A
           planted pair proves the identical comparison finds one. */
        var planted = new[]
        {
            new StoreLogClassifier.Rule("floor", ["FATAL"], StoreLogClassifier.MatchKind.StartsWith, "terminating connection", false, "planted"),
            new StoreLogClassifier.Rule("signal", ["FATAL"], StoreLogClassifier.MatchKind.StartsWith, "terminating connection because of crash", true, "planted"),
        };

        var plantedOffenders = new List<string>();
        foreach (var excluding in planted.Where(r => !r.Retained))
        {
            foreach (var retained in planted.Where(r => r.Retained))
            {
                if (retained.Text.StartsWith(excluding.Text, StringComparison.Ordinal)
                    && excluding.Severities.Intersect(retained.Severities, StringComparer.Ordinal).Any())
                {
                    plantedOffenders.Add(excluding.EventClass);
                }
            }
        }

        Assert.Single(plantedOffenders);
    }

    /// <summary>
    /// The #3014 shape, pointed at a log filter: benign-noise text inside a line the exclusion was not
    /// written for must not be excluded.
    ///
    /// <para>The CONTROL is the second half and is what makes the first half mean anything: the identical
    /// message at <c>LOG</c> severity IS excluded, so this proves the filter matched its intended population
    /// rather than merely that it produced output.</para>
    /// </summary>
    [Fact]
    public void BenignNoiseTextIsExcludedOnlyAtTheSeverityItsRuleNames()
    {
        const string Message = "could not reserve shared memory region (addr=0000000002130000) for child 47C: error code 487";

        var benign = StoreLogClassifier.Classify(DefaultPrefix + "LOG:  " + Message + "\n");
        var real = StoreLogClassifier.Classify(DefaultPrefix + "ERROR:  " + Message + "\n");

        var benignGroup = Assert.Single(benign.Groups);
        Assert.Equal("shared_memory_reservation_retry", benignGroup.EventClass);
        Assert.False(StoreLogClassifier.IsRetainedClass(benignGroup.EventClass));
        Assert.Null(benignGroup.MessageText);
        Assert.Null(benignGroup.SampleLine);

        var realGroup = Assert.Single(real.Groups);
        Assert.Equal(StoreLogClassifier.UnclassifiedClass, realGroup.EventClass);
        Assert.True(StoreLogClassifier.IsRetainedClass(realGroup.EventClass));
        /* Stored under its grouping key (#3944), the entry itself kept as written. */
        Assert.Equal("could not reserve shared memory region (addr=?) for child 47C: error code ?", realGroup.MessageText);
        Assert.Contains(Message, realGroup.SampleLine!, StringComparison.Ordinal);
    }

    /// <summary>
    /// #6647: TimescaleDB's "poor compression ratio" WARNING (a tiny chunk compressed to a larger size) is its own class, kept with
    /// its HINT (which names the hypertable), not <c>unclassified</c>. The same text at ERROR severity is not filed there.
    /// </summary>
    [Fact]
    public void ThePoorCompressionRatioWarning_IsItsOwnRetainedClass_AndOnlyAtWarning()
    {
        var slab =
            DefaultPrefix + "WARNING:  poor compression ratio detected for chunk \"_hyper_26_829_chunk\"\n"
            + DefaultPrefix + "DETAIL:  Chunk \"_hyper_26_829_chunk\" has a poor compression ratio: 0.75. Size before compression: 49152 bytes. Size after compression: 65536 bytes\n"
            + DefaultPrefix + "HINT:  Changing compression settings for \"dmv_blocking_snapshots\" can improve compression rate\n"
            + DefaultPrefix + "CONTEXT:  SQL statement \"SELECT collect.compress_chunk(...)\"\n";

        var census = StoreLogClassifier.Classify(slab);

        Assert.Equal(1, census.EntriesRead);
        Assert.Equal(3, census.ContinuationLines);
        var group = Assert.Single(census.Groups);
        Assert.Equal("compression_ratio_warning", group.EventClass);
        Assert.True(StoreLogClassifier.IsRetainedClass(group.EventClass));
        Assert.Contains("dmv_blocking_snapshots", group.SampleLine!, StringComparison.Ordinal);

        var error = StoreLogClassifier.Classify(DefaultPrefix + "ERROR:  poor compression ratio detected for chunk \"x\"\n");
        Assert.Equal(StoreLogClassifier.UnclassifiedClass, Assert.Single(error.Groups).EventClass);
    }

    /// <summary>
    /// #8814: the FATAL a client reads when it connects while the store is stopping is the expected floor of every
    /// service restart. It is counted under its own class and keeps no text, and it is FATAL-scoped, so the same words
    /// at another severity are still a shape nobody anticipated.
    /// </summary>
    [Fact]
    public void TheShuttingDownFatal_IsCountedNotRetained_AndOnlyAtFatal()
    {
        var census = StoreLogClassifier.Classify(DefaultPrefix + "FATAL:  the database system is shutting down\n");

        var group = Assert.Single(census.Groups);
        Assert.Equal("shutdown_in_progress", group.EventClass);
        Assert.False(StoreLogClassifier.IsRetainedClass(group.EventClass));
        Assert.Null(group.MessageText);

        var error = StoreLogClassifier.Classify(DefaultPrefix + "ERROR:  the database system is shutting down\n");
        Assert.Equal(StoreLogClassifier.UnclassifiedClass, Assert.Single(error.Groups).EventClass);
    }

    /// <summary>
    /// #9577: the startup twin of the shutting-down FATAL. A client that connects while the store is starting reads it on
    /// every managed store restart. It is counted under its own class and keeps no text, and it is FATAL-scoped, so the same
    /// words at another severity are still a shape nobody anticipated.
    /// </summary>
    [Fact]
    public void TheStartingUpFatal_IsCountedNotRetained_AndOnlyAtFatal()
    {
        var census = StoreLogClassifier.Classify(DefaultPrefix + "FATAL:  the database system is starting up\n");

        var group = Assert.Single(census.Groups);
        Assert.Equal("startup_in_progress", group.EventClass);
        Assert.False(StoreLogClassifier.IsRetainedClass(group.EventClass));
        Assert.Null(group.MessageText);

        var error = StoreLogClassifier.Classify(DefaultPrefix + "ERROR:  the database system is starting up\n");
        Assert.Equal(StoreLogClassifier.UnclassifiedClass, Assert.Single(error.Groups).EventClass);
    }

    /// <summary>
    /// #13992: the cache reload after a restart is refused by template0 and goes on with the other databases. That line is
    /// counted and keeps no text. The same refusal for any other database stays a line nobody anticipated.
    /// </summary>
    [Fact]
    public void TheTemplate0Refusal_IsCountedNotRetained_AndOnlyForTemplate0()
    {
        var census = StoreLogClassifier.Classify(DefaultPrefix + "FATAL:  database \"template0\" is not currently accepting connections\n");

        var group = Assert.Single(census.Groups);
        Assert.Equal("template0_not_reloaded", group.EventClass);
        Assert.False(StoreLogClassifier.IsRetainedClass(group.EventClass));
        Assert.Null(group.MessageText);

        var other = StoreLogClassifier.Classify(DefaultPrefix + "FATAL:  database \"darling\" is not currently accepting connections\n");
        Assert.Equal(StoreLogClassifier.UnclassifiedClass, Assert.Single(other.Groups).EventClass);
    }

    /// <summary>
    /// #9515: TimescaleDB's warning that a hypertable time column is a plain <c>timestamp</c> is expected, because the
    /// store keeps UTC without a zone on purpose. It is counted under its own class and keeps no text, its HINT line is
    /// part of the same entry and so is not a second unclassified entry, and any other WARNING is still unclassified.
    /// </summary>
    [Fact]
    public void TheTimestampColumnWarning_IsCountedNotRetained_AndItsHintStaysWithIt()
    {
        var slab =
            DefaultPrefix + "WARNING:  column type \"timestamp without time zone\" used for \"collection_time\" does not follow best practices\n"
            + DefaultPrefix + "HINT:  Use datatype TIMESTAMPTZ instead.\n";

        var census = StoreLogClassifier.Classify(slab);

        Assert.Equal(1, census.EntriesRead);
        Assert.Equal(1, census.ContinuationLines);
        var group = Assert.Single(census.Groups);
        Assert.Equal("timescale_timestamp_column", group.EventClass);
        Assert.False(StoreLogClassifier.IsRetainedClass(group.EventClass));
        Assert.Null(group.MessageText);

        var other = StoreLogClassifier.Classify(DefaultPrefix + "WARNING:  column type \"money\" used for \"amount\" is something else\n");
        Assert.Equal(StoreLogClassifier.UnclassifiedClass, Assert.Single(other.Groups).EventClass);

        var error = StoreLogClassifier.Classify(DefaultPrefix + "ERROR:  column type \"timestamp without time zone\" used for \"collection_time\" does not follow best practices\n");
        Assert.Equal(StoreLogClassifier.UnclassifiedClass, Assert.Single(error.Groups).EventClass);
    }

    /// <summary>
    /// #14014: TimescaleDB's warning about an existing policy with other settings is counted under its own class and keeps no
    /// text. The same words at ERROR are a failed statement and stay unclassified.
    /// </summary>
    [Theory]
    [InlineData("columnstore policy already exists for hypertable \"wait_stats\"")]
    [InlineData("retention policy already exists for hypertable \"query_stats\"")]
    public void ThePolicyAlreadyExistsWarning_IsCountedNotRetained_AndOnlyAtWarning(string message)
    {
        var census = StoreLogClassifier.Classify(
            DefaultPrefix + "WARNING:  " + message + "\n"
            + DefaultPrefix + "DETAIL:  A policy already exists with different arguments.\n"
            + DefaultPrefix + "HINT:  Remove the existing policy before adding a new one.\n");

        Assert.Equal(1, census.EntriesRead);
        var group = Assert.Single(census.Groups);
        Assert.Equal("policy_already_exists", group.EventClass);
        Assert.False(StoreLogClassifier.IsRetainedClass(group.EventClass));
        Assert.Null(group.MessageText);

        var error = StoreLogClassifier.Classify(DefaultPrefix + "ERROR:  " + message + "\n");
        Assert.Equal(StoreLogClassifier.UnclassifiedClass, Assert.Single(error.Groups).EventClass);
    }

    /// <summary>
    /// #8814: an autovacuum PostgreSQL cancelled for a conflicting lock is its own retained class, because the
    /// relation its CONTEXT names is the part worth reading. The TOAST relation comes out of the stored entry by name.
    /// </summary>
    [Fact]
    public void TheAutovacuumCancel_IsItsOwnRetainedClass_WithTheRelationItNames()
    {
        var slab =
            DefaultPrefix + "ERROR:  canceling autovacuum task\n"
            + DefaultPrefix + "CONTEXT:  while scanning block 117439 of relation \"pg_toast.pg_toast_17428\"\n"
            + "\tautomatic vacuum of table \"darling.pg_toast.pg_toast_17428\"\n";

        var census = StoreLogClassifier.Classify(slab);

        Assert.Equal(1, census.EntriesRead);
        var group = Assert.Single(census.Groups);
        Assert.Equal("autovacuum_cancel", group.EventClass);
        Assert.True(StoreLogClassifier.IsRetainedClass(group.EventClass));
        Assert.Equal("canceling autovacuum task: darling.pg_toast.pg_toast_17428", group.MessageText);
        var relation = StoreLogClassifier.ToastRelationOf(group.SampleLine);
        Assert.Equal(new StoreLogClassifier.ToastRelationRef("darling", "pg_toast_17428"), relation);
        Assert.Equal("darling.pg_toast.pg_toast_17428", relation!.Value.Qualified);

        Assert.Null(StoreLogClassifier.ToastRelationOf(DefaultPrefix + "ERROR:  canceling autovacuum task\n"));
        Assert.Null(StoreLogClassifier.ToastRelationOf(null));
    }

    /// <summary>
    /// #8822: an autovacuum cancel is keyed on the relation its CONTEXT names, so two relations in one capture are two
    /// rows with their own counts. A row an older build stored under the bare message keeps that key.
    /// </summary>
    [Fact]
    public void TheAutovacuumCancel_IsOneRowPerRelation_AndAnOlderStoredRowKeepsItsKey()
    {
        static string Cancel(string table) =>
            DefaultPrefix + "ERROR:  canceling autovacuum task\n"
            + DefaultPrefix + "CONTEXT:  while scanning block 117439 of relation \"pg_toast." + table + "\"\n"
            + "\tautomatic vacuum of table \"darling.pg_toast." + table + "\"\n";

        var census = StoreLogClassifier.Classify(Cancel("pg_toast_1") + string.Concat(Enumerable.Range(0, 30).Select(_ => Cancel("pg_toast_2"))));

        Assert.Equal(2, census.Groups.Count);
        Assert.Equal(1, census.Groups.Single(g => g.MessageText == "canceling autovacuum task: darling.pg_toast.pg_toast_1").Occurrences);
        Assert.Equal(30, census.Groups.Single(g => g.MessageText == "canceling autovacuum task: darling.pg_toast.pg_toast_2").Occurrences);

        var sample = census.Groups[0].SampleLine!;
        var (key, _) = StoreLogClassifier.MaskStoredEvent("autovacuum_cancel", "canceling autovacuum task", sample);
        Assert.Equal("canceling autovacuum task", key);
        (key, _) = StoreLogClassifier.MaskStoredEvent("autovacuum_cancel", census.Groups[0].MessageText, sample);
        Assert.Equal(census.Groups[0].MessageText, key);
    }

    /// <summary>A cancelled automatic analyze names its table in the entry too: it is a row of its own, beside the table's cancelled vacuum.</summary>
    [Fact]
    public void ACancelledAnalyze_IsARowOfItsOwn_WithItsTable()
    {
        static string Cancel(string kind, string relation) =>
            DefaultPrefix + "ERROR:  canceling autovacuum task\n"
            + DefaultPrefix + "CONTEXT:  automatic " + kind + " of table \"" + relation + "\"\n";

        var census = StoreLogClassifier.Classify(
            Cancel("vacuum", "darling.collect.orders") + Cancel("analyze", "darling.collect.orders")
            + Cancel("analyze", "darling.collect.orders") + Cancel("analyze", "darling.collect.customers"));

        Assert.Equal(new long[] { 1, 1, 2 }, census.Groups.Select(g => (long)g.Occurrences).Order().ToArray());
        Assert.Equal(2, census.Groups.Count(g => g.MessageText!.EndsWith("darling.collect.orders", StringComparison.Ordinal)));
        Assert.Single(census.Groups, g => g.MessageText!.EndsWith("darling.collect.customers", StringComparison.Ordinal));
    }

    /// <summary>
    /// A <c>STATEMENT:</c> continuation echoing SQL that contains the characters of an <c>ERROR:  </c> line
    /// stays a continuation. The classifier takes the FIRST field token in the line, so the
    /// <c>STATEMENT</c> is found before the echo.
    ///
    /// <para>Without this, arbitrary user SQL could manufacture entries — and the entry it would manufacture
    /// is a cancel, which is the class whose count the whole floor argument rests on.</para>
    /// </summary>
    [Fact]
    public void ACancelEchoedInsideAStatementContinuationIsNotASecondEntry()
    {
        var slab =
            DefaultPrefix + "ERROR:  canceling statement due to user request\n"
            + DefaultPrefix + "STATEMENT:  SELECT 'ERROR:  canceling statement due to user request' AS echoed\n";

        var census = StoreLogClassifier.Classify(slab);

        Assert.Equal(2, census.LinesRead);
        Assert.Equal(1, census.EntriesRead);
        Assert.Equal(1, census.ContinuationLines);

        var group = Assert.Single(census.Groups);
        Assert.Equal("user_request_cancel", group.EventClass);
        Assert.Equal(1, group.Occurrences);

        /* And the separator is colon plus TWO spaces, which is what elog.c's "%s:  " writes. A tab-indented
           continuation carrying a severity word followed by ONE colon is arbitrary text inside a statement,
           not a field: relaxing the separator to a single colon turns it into an entry with a severity the
           server never wrote, and the entry it manufactures is indistinguishable from a real one. */
        var withOneColon = StoreLogClassifier.Classify(
            DefaultPrefix + "ERROR:  canceling statement due to user request\n"
            + DefaultPrefix + "STATEMENT:  SELECT note FROM audit\n"
            + "\tWHERE note = 'ERROR:not a severity' AND kind = 'LOG:also not'\n");

        Assert.Equal(3, withOneColon.LinesRead);
        Assert.Equal(1, withOneColon.EntriesRead);
        Assert.Equal(2, withOneColon.ContinuationLines);
        Assert.Equal("user_request_cancel", Assert.Single(withOneColon.Groups).EventClass);
    }

    /// <summary>
    /// An all-caps token ending in a field name, ahead of the real field, does not become the entry.
    ///
    /// <para>The scan searches the WHOLE line, prefix included — that is what makes the classifier
    /// indifferent to <c>log_line_prefix</c> — so <c>PG_CATALOG:  </c> in front of the real severity
    /// contains <c>LOG:  </c> at an earlier index than <c>ERROR:  </c>, and the earliest-match rule reads
    /// it as a <c>LOG</c> entry whose message begins mid-line. The cost is not a missed line, it is a
    /// MANUFACTURED one: the cancel becomes a <c>routine</c> row and the ERROR the reader needed is gone.
    /// Reachable because <c>%a</c> renders arbitrary client text (application_name) ahead of the severity.</para>
    ///
    /// <para>And the control that makes the boundary check safe rather than merely strict: the <c>%Q</c>
    /// rendering puts a DIGIT immediately before the severity, so a boundary rule that refused any
    /// non-separator there would reintroduce #3030's defect from the other direction. Both are asserted
    /// here, in one test, because the fix and the thing it must not break are one decision.</para>
    ///
    /// <para><b>Changed deliberately by #3996's review.</b> This line used to classify as the ERROR after the
    /// token. A line's field is now the label its FIRST label-shaped colon ends, because under a translated
    /// lc_messages <c>SENTENCIA:  INSERT ... 'ERROR:  ...'</c> has the same shape as this line, and reading on to
    /// the next known token opened an entry from inside the statement's literal. The two cannot be told apart,
    /// so this line now opens nothing: a missed line under a prefix that renders a label-shaped token, where the
    /// other reading kept SQL as prose. It is still never the manufactured LOG entry.</para>
    /// </summary>
    [Fact]
    public void AnAllCapsTokenEndingInAFieldNameIsNotTheField()
    {
        var census = StoreLogClassifier.Classify(
            "2026-09-05 14:03:02.551 UTC [5288] PG_CATALOG:  ERROR:  canceling statement due to user request\n");

        Assert.Empty(census.Groups);
        Assert.Equal(0, census.EntriesRead);
        Assert.Equal(1, census.ContinuationLines);

        /* The control: a DIGIT before the severity is the %Q rendering and must still match. */
        var withQueryId = StoreLogClassifier.Classify(
            QueryIdPrefix + "ERROR:  canceling statement due to user request\n");

        Assert.Equal("user_request_cancel", Assert.Single(withQueryId.Groups).EventClass);

        /* And a LOWER-case letter before it, which is what a prefix ending in %c's hex session id renders.
           The last character before ERROR has to BE a letter for this to exercise anything the digit case
           above does not — an earlier version of this fixture ended `14b0ERROR` and silently retested the
           digit path. */
        var withSessionId = StoreLogClassifier.Classify(
            "2026-09-05 14:03:02.551 UTC 68bb1f2a.14abERROR:  canceling statement due to user request\n");

        Assert.Equal("user_request_cancel", Assert.Single(withSessionId.Groups).EventClass);
    }

    /// <summary>
    /// The same five messages under four different <c>log_line_prefix</c> renderings classify identically.
    ///
    /// <para>This is the #3030 lesson made structural. That defect was a parser written against one prefix
    /// family that could not match the other AT ALL, and the way it failed was zero capture reported as a
    /// clean read. Anchoring on PostgreSQL's own severity field rather than on the prefix is what makes the
    /// prefix irrelevant, and this is the assertion that says so — including the <c>%Q</c> rendering, which
    /// puts a query id against the severity with no separator.</para>
    /// </summary>
    [Fact]
    public void TheClassifierIsIndifferentToTheLogLinePrefix()
    {
        string[] messages =
        [
            "ERROR:  canceling statement due to user request",
            "FATAL:  connection to client lost",
            "LOG:  could not reserve shared memory region (addr=0) for child 0: error code 487",
            "WARNING:  page verification failed, calculated checksum 1 but expected 2",
            "PANIC:  stuck spinlock detected",
        ];

        string[] prefixes = [DefaultPrefix, QueryIdPrefix, ManagedPrefix, NoPrefix];

        var baseline = Fingerprint(StoreLogClassifier.Classify(Render(DefaultPrefix, messages)));

        /* The population control: the baseline must actually have classified all five, or four identical
           empty fingerprints would agree perfectly and prove nothing. */
        Assert.Equal(5, baseline.Count);

        foreach (var prefix in prefixes)
        {
            var census = StoreLogClassifier.Classify(Render(prefix, messages));
            Assert.Equal(5, census.EntriesRead);
            Assert.Equal(baseline, Fingerprint(census));
        }
    }

    /// <summary>
    /// CRLF and LF slabs classify identically.
    ///
    /// <para>The store runs on Windows and PostgreSQL's logging collector opens its file in the platform's
    /// default translation mode, so the same server writes <c>\n</c> on one host and <c>\r\n</c> on another —
    /// and a slab spanning a rotation can hold both. Splitting on the one byte both forms end with, then
    /// stripping a trailing <c>\r</c>, is the only form that reads either; a split on
    /// <c>Environment.NewLine</c> would classify a whole Windows capture as one enormous line.</para>
    /// </summary>
    [Fact]
    public void CrlfAndLfSlabsClassifyIdentically()
    {
        var lf = FullFixture();
        var crlf = lf.Replace("\n", "\r\n", StringComparison.Ordinal);

        var fromLf = StoreLogClassifier.Classify(lf);
        var fromCrlf = StoreLogClassifier.Classify(crlf);

        Assert.True(fromLf.EntriesRead > 10, $"only {fromLf.EntriesRead} entries — the LF baseline is too thin to compare");
        Assert.Equal(fromLf.EntriesRead, fromCrlf.EntriesRead);
        Assert.Equal(Fingerprint(fromLf), Fingerprint(fromCrlf));

        /* And the retained text must not carry a stray CR into the store, which is what a split that only
           handled '\n' would produce. */
        foreach (var group in fromCrlf.Groups)
        {
            Assert.DoesNotContain('\r', group.MessageText ?? string.Empty);
            Assert.DoesNotContain('\r', group.SampleLine ?? string.Empty);
        }
    }

    /// <summary>
    /// The measured volume claim, asserted: a class at the production floor collapses to ONE stored row that
    /// keeps its full count and carries no text.
    ///
    /// <para>1,100 is the real figure from one production day. If this ever produces 1,100 rows, the design
    /// argument for a census has been undone.</para>
    /// </summary>
    [Fact]
    public void AFloorClassCollapsesToOneRowAndKeepsItsCount()
    {
        var slab = new StringBuilder();
        for (var i = 0; i < 1100; i++)
        {
            slab.Append(DefaultPrefix).Append("ERROR:  canceling statement due to user request\n");
        }

        var census = StoreLogClassifier.Classify(slab.ToString());

        Assert.Equal(1100, census.EntriesRead);

        var group = Assert.Single(census.Groups);
        Assert.Equal("user_request_cancel", group.EventClass);
        Assert.Equal(1100, group.Occurrences);
        Assert.Null(group.MessageText);
        Assert.Null(group.SampleLine);
    }

    /// <summary>
    /// The per-class retained-message budget FOLDS rather than drops: past the budget a message's
    /// occurrences still land, only its text does not, and the fold is counted.
    ///
    /// <para>The budget exists because ad-hoc SQL against the store produces one distinct ERROR per typo, and
    /// the production log demonstrably records exactly that. A budget that silently dropped rows would be a
    /// display allowance evicting state, which is the thing the alerting rules already forbid one layer
    /// over — so the total is asserted, not just the row count.</para>
    /// </summary>
    [Fact]
    public void TheRetainedMessageBudgetFoldsRatherThanDrops()
    {
        var slab = new StringBuilder();
        const int Distinct = 25;
        const int RepeatsOfTheLast = 500;

        for (var i = 0; i < Distinct; i++)
        {
            /* The LAST message repeats, and it is over budget. Every earlier version of this fixture gave
               each message exactly one occurrence, which made distinct-folded and occurrences-folded the
               same number and hid a real defect: the fold counted every REPEAT of an over-budget message as
               another distinct message, so an operator's one retried typo reported as five hundred. The
               repeat is what separates the two figures, and it is the case the budget exists for. */
            /* Distinct message SHAPES: `function fa() does not exist` ... `function fy()`. A quoted or numbered
               variant (`column "c7"`) would be one message under the grouping key (#3944), which is the point of
               the key, and would test nothing here. */
            var repeats = i == Distinct - 1 ? RepeatsOfTheLast : 1;
            for (var r = 0; r < repeats; r++)
            {
                slab.Append(DefaultPrefix)
                    .Append("ERROR:  function f")
                    .Append((char)('a' + i))
                    .Append("() does not exist\n");
            }
        }

        var census = StoreLogClassifier.Classify(slab.ToString());
        var entries = Distinct - 1 + RepeatsOfTheLast;

        Assert.Equal(entries, census.EntriesRead);

        /* DISTINCT messages folded, not occurrences of them. */
        Assert.Equal(Distinct - StoreLogClassifier.MaxRetainedGroupsPerClass, census.GroupsDropped);

        var unclassified = census.Groups
            .Where(g => string.Equals(g.EventClass, StoreLogClassifier.UnclassifiedClass, StringComparison.Ordinal))
            .ToArray();

        Assert.Equal(StoreLogClassifier.MaxRetainedGroupsPerClass + 1, unclassified.Length);
        Assert.Equal(StoreLogClassifier.MaxRetainedGroupsPerClass, unclassified.Count(g => g.MessageText != null));

        /* NOTHING is lost: the occurrences still sum to every entry read, repeats included. */
        Assert.Equal(entries, unclassified.Sum(g => g.Occurrences));

        /* And the repeats really did land in the untexted fold row rather than anywhere else. */
        var fold = Assert.Single(unclassified, g => g.MessageText is null);
        Assert.Equal(Distinct - StoreLogClassifier.MaxRetainedGroupsPerClass - 1 + RepeatsOfTheLast, fold.Occurrences);
    }

    /// <summary>A message and its continuations are retained as ONE entry, so the DETAIL body a person needs
    /// is beside the line that named the problem.</summary>
    [Fact]
    public void ContinuationsRideWithTheEntryTheyBelongTo()
    {
        var slab =
            QueryIdPrefix + "ERROR:  deadlock detected\n"
            + DefaultPrefix + "DETAIL:  Process 5360 waits for ShareLock on transaction 809; blocked by process 5361.\n"
            + "\tProcess 5361 waits for ShareLock on transaction 810; blocked by process 5360.\n"
            + DefaultPrefix + "HINT:  See server log for query details.\n";

        var census = StoreLogClassifier.Classify(slab);

        Assert.Equal(1, census.EntriesRead);
        Assert.Equal(3, census.ContinuationLines);

        var group = Assert.Single(census.Groups);
        Assert.Equal("deadlock", group.EventClass);
        Assert.Equal("deadlock detected", group.MessageText);
        Assert.Contains("blocked by process 5361", group.SampleLine!, StringComparison.Ordinal);
        Assert.Contains("blocked by process 5360", group.SampleLine!, StringComparison.Ordinal);
        Assert.Contains("See server log", group.SampleLine!, StringComparison.Ordinal);
    }

    /// <summary>A continuation with no entry above it in THIS slab is counted and otherwise ignored — the
    /// entry it belongs to was classified by the previous capture, and re-opening it as an entry of its own
    /// would invent a severity the server never wrote.</summary>
    [Fact]
    public void AnOrphanedContinuationDoesNotBecomeAnEntry()
    {
        var census = StoreLogClassifier.Classify(
            DefaultPrefix + "DETAIL:  Process 5361 waits for ShareLock on transaction 810.\n");

        Assert.Equal(1, census.LinesRead);
        Assert.Equal(0, census.EntriesRead);
        Assert.Equal(1, census.ContinuationLines);
        Assert.Empty(census.Groups);
    }

    /// <summary>
    /// The byte discipline: a read is trimmed to its last complete line, the marker advances by exactly
    /// those bytes, and the next read therefore begins at a line start.
    ///
    /// <para>The multi-byte character is the point of the last case. Cutting at a newline BYTE can never
    /// split a UTF-8 character, because <c>0x0A</c> is not a legal continuation byte — which is the reason
    /// this happens on bytes and the reason the marker is a byte offset that always lands at a line
    /// start.</para>
    /// </summary>
    [Fact]
    public void TrimToLastNewlineNeverEmitsAPartialLine()
    {
        var whole = Encoding.UTF8.GetBytes("one\ntwo\n");
        var trimmedWhole = StoreLogSlab.TrimToLastNewline(whole);
        Assert.Equal(whole.Length, trimmedWhole.BytesConsumed);
        Assert.Equal("one\ntwo\n", trimmedWhole.Text);

        var partial = Encoding.UTF8.GetBytes("one\ntwo\nthr");
        var trimmedPartial = StoreLogSlab.TrimToLastNewline(partial);
        Assert.Equal(8, trimmedPartial.BytesConsumed);
        Assert.Equal("one\ntwo\n", trimmedPartial.Text);

        var noNewline = Encoding.UTF8.GetBytes("no newline yet");
        var trimmedNone = StoreLogSlab.TrimToLastNewline(noNewline);
        Assert.Equal(0, trimmedNone.BytesConsumed);
        Assert.Equal(string.Empty, trimmedNone.Text);

        /* A three-byte character cut in the middle. The trim must land on the newline BEFORE it, so the
           consumed text decodes cleanly and the surviving bytes are read whole next time. */
        var multibyte = Encoding.UTF8.GetBytes("done\n\u4E2D");
        var cut = multibyte[..(multibyte.Length - 1)];
        var trimmedCut = StoreLogSlab.TrimToLastNewline(cut);
        Assert.Equal(5, trimmedCut.BytesConsumed);
        Assert.Equal("done\n", trimmedCut.Text);
        Assert.DoesNotContain('\uFFFD', trimmedCut.Text);
    }

    /// <summary>
    /// The resume decision, including the corner that a size-versus-offset comparison gets WRONG.
    ///
    /// <para>The weekday ring TRUNCATES: <c>postgresql-Fri.log</c> is emptied next Friday rather than rolled
    /// aside. The third case is the one that motivates storing <c>last_size</c>: a file whose regrown size
    /// happens to equal the stored offset. Comparing size against the OFFSET reads that as "fully read" and
    /// skips a whole week's file silently; comparing it against the size at the last read sees the shrink
    /// and resets.</para>
    /// </summary>
    [Fact]
    public void ResolveResumeResetsExactlyWhenTheFileShrank()
    {
        /* Never read: start at zero, and that is a first read rather than a reset. */
        var first = StoreLogSlab.ResolveResume(null, null, 4096);
        Assert.Equal(0, first.Offset);
        Assert.False(first.OffsetReset);
        Assert.True(first.HasWork);

        /* Ordinary append. */
        var appended = StoreLogSlab.ResolveResume(1000, 1000, 4096);
        Assert.Equal(1000, appended.Offset);
        Assert.False(appended.OffsetReset);
        Assert.True(appended.HasWork);

        /* THE CORNER: truncated, then regrown to exactly the old offset. A size-vs-offset rule would skip
           this file forever. */
        var regrownToOffset = StoreLogSlab.ResolveResume(1000, 900_000, 1000);
        Assert.Equal(0, regrownToOffset.Offset);
        Assert.True(regrownToOffset.OffsetReset);
        Assert.True(regrownToOffset.HasWork);

        /* Truncated to empty: reset, and nothing to do until it grows. */
        var emptied = StoreLogSlab.ResolveResume(1000, 900_000, 0);
        Assert.Equal(0, emptied.Offset);
        Assert.True(emptied.OffsetReset);
        Assert.False(emptied.HasWork);

        /* Fully read and unchanged: no work, no reset. */
        var caughtUp = StoreLogSlab.ResolveResume(4096, 4096, 4096);
        Assert.Equal(4096, caughtUp.Offset);
        Assert.False(caughtUp.OffsetReset);
        Assert.False(caughtUp.HasWork);

        /* The read cap bit last time, so the marker is behind the size at that read; not a reset. */
        var cappedLastTime = StoreLogSlab.ResolveResume(4096, 9000, 9000);
        Assert.Equal(4096, cappedLastTime.Offset);
        Assert.False(cappedLastTime.OffsetReset);
        Assert.True(cappedLastTime.HasWork);
    }

    /// <summary>
    /// Capped reads over one file consume every complete line exactly once, and each slab is classified on
    /// its own the way the sweep classifies it — which is a stronger claim than classifying the
    /// concatenation, because a slab boundary can separate an entry from its DETAIL.
    ///
    /// <para>The honest limit this pins, rather than hides: when a boundary falls between an entry and its
    /// continuations, the CLASS census is unchanged (a continuation never creates an entry, and the entry
    /// keeps the severity and message it was classified on), but the retained raw text of that one entry is
    /// shorter than it would have been in a single read. Class, severity and occurrence counts are therefore
    /// asserted identical; the sample text is not.</para>
    /// </summary>
    [Fact]
    public void CappedReadsConsumeEveryLineExactlyOnce()
    {
        var file = Encoding.UTF8.GetBytes(FullFixture());

        /* A cap that deliberately lands mid-line, repeatedly. */
        const int Cap = 700;

        var offset = 0;
        var reads = 0;
        var perSlab = new Dictionary<string, int>(StringComparer.Ordinal);
        var entries = 0;
        var lines = 0;

        while (offset < file.Length)
        {
            var resume = StoreLogSlab.ResolveResume(offset, file.Length, file.Length);
            Assert.False(resume.OffsetReset);

            var length = (int)Math.Min(Cap, file.Length - resume.Offset);
            var slab = StoreLogSlab.TrimToLastNewline(new ReadOnlySpan<byte>(file, (int)resume.Offset, length));
            if (slab.BytesConsumed == 0)
            {
                break;
            }

            var census = StoreLogClassifier.Classify(slab.Text);
            entries += census.EntriesRead;
            lines += census.LinesRead;
            foreach (var group in census.Groups)
            {
                var key = $"{group.EventClass}|{group.Severity}";
                perSlab[key] = perSlab.GetValueOrDefault(key) + group.Occurrences;
            }

            offset = (int)resume.Offset + slab.BytesConsumed;
            reads++;
        }

        Assert.True(reads > 3, $"only {reads} read(s) — the cap did not force the multi-read path this pins");
        Assert.Equal(file.Length, offset);

        var whole = StoreLogClassifier.Classify(FullFixture());
        var wholeCounts = new Dictionary<string, int>(StringComparer.Ordinal);
        foreach (var group in whole.Groups)
        {
            var key = $"{group.EventClass}|{group.Severity}";
            wholeCounts[key] = wholeCounts.GetValueOrDefault(key) + group.Occurrences;
        }

        Assert.Equal(whole.LinesRead, lines);
        Assert.Equal(whole.EntriesRead, entries);
        Assert.Equal(
            wholeCounts.OrderBy(p => p.Key, StringComparer.Ordinal).ToArray(),
            perSlab.OrderBy(p => p.Key, StringComparer.Ordinal).ToArray());
    }

    /// <summary>
    /// #4501's bounded refusal rule: shapes it must KEEP (K1-K8). A second known label sitting ahead of the
    /// real one is refused only when it is within 63 bytes plus the separator, made entirely of printable
    /// ASCII, separated from it by a space, and names a DIFFERENT severity than the real one. Each K case
    /// fails at least one of those four conditions, or (K7/K8) agrees in severity, so none is refused.
    /// </summary>
    [Fact]
    public void KeptShapes_ForgedOrCoincidentalSecondLabelDoesNotRefuseTheLine()
    {
        /* K1: a quote, not a space, sits before the second label — condition (iii) fails. */
        var k1 = StoreLogClassifier.Classify(
            DefaultPrefix + "psql LOG:  statement: SELECT 'ERROR:  x'\n");
        var k1Group = Assert.Single(k1.Groups);
        Assert.Equal("LOG", k1Group.Severity);

        /* K2: the second label sits more than 64 characters past the real one — condition (i) fails. */
        var k2 = StoreLogClassifier.Classify(
            DefaultPrefix + "psql LOG:  statement: SELECT '"
            + new string('x', 70) + "' ERROR:  padded far past the window\n");
        var k2Group = Assert.Single(k2.Groups);
        Assert.Equal("LOG", k2Group.Severity);

        /* K3: non-ASCII sits in the window — condition (ii) fails (a name cannot contain it). */
        var k3 = StoreLogClassifier.Classify(
            DefaultPrefix + "psql LOG:  statement: SELECT 'é' ERROR:  x\n");
        var k3Group = Assert.Single(k3.Groups);
        Assert.Equal("LOG", k3Group.Severity);

        /* K4: an auto_explain LOG line whose ERROR: text is only in its tab-continuation lines, which are
           never label-matched at all. */
        var k4 = StoreLogClassifier.Classify(
            DefaultPrefix + "LOG:  duration: 1.2 ms  plan:\n"
            + "\tQuery Text: SELECT 1\n"
            + "\tSeq Scan (ERROR:  not a real severity)\n");
        var k4Group = Assert.Single(k4.Groups);
        Assert.Equal("LOG", k4Group.Severity);
        Assert.Equal(1, k4.EntriesRead);

        /* K5: the %Q rendering glues the query id straight onto the severity with no separator, so the field
           found is the real ERROR and there is no known label after it to refuse against. */
        var k5 = StoreLogClassifier.Classify(
            QueryIdPrefix + "ERROR:  canceling statement due to user request\n");
        Assert.Equal("user_request_cancel", Assert.Single(k5.Groups).EventClass);

        /* K6: a STATEMENT companion whose forged ERROR: sits more than 64 characters in — condition (i)
           fails. */
        var k6 = StoreLogClassifier.Classify(
            DefaultPrefix + "ERROR:  canceling statement due to user request\n"
            + DefaultPrefix + "STATEMENT:  SELECT '"
            + new string('x', 70) + "' /* ERROR:  padded far past the window */\n");
        Assert.Equal(1, k6.EntriesRead);
        Assert.Equal("user_request_cancel", Assert.Single(k6.Groups).EventClass);

        /* K7: a same-severity pair is kept (the severity is the same either way) - psql's RAISE EXCEPTION echo, same severity both
           ways, so there is nothing to refuse. Kept as ERROR. */
        var k7 = StoreLogClassifier.Classify(
            DefaultPrefix + "psql ERROR:  ERROR:  x\n");
        var k7Group = Assert.Single(k7.Groups);
        Assert.Equal("ERROR", k7Group.Severity);
        Assert.Equal(1, k7.EntriesRead);

        /* K8: a forged label that happens to repeat the line's own real severity. Kept as LOG. */
        var k8 = StoreLogClassifier.Classify(
            DefaultPrefix + "x LOG:  LOG:  checkpoint starting: time\n");
        var k8Group = Assert.Single(k8.Groups);
        Assert.Equal("LOG", k8Group.Severity);
        Assert.Equal(1, k8.EntriesRead);

        /* K9 (#4501 round 2): a real server message carrying a libpq error inside it - a logical-replication
           worker's own PRIMARY line, not a forgery. ERROR and FATAL are both in the error class, so they
           agree and the line is kept as ERROR rather than refused. RED at 61ed5bfb; record it. */
        var k9 = StoreLogClassifier.Classify(
            DefaultPrefix + "ERROR:  could not connect to the publisher: FATAL:  password authentication failed\n");
        var k9Group = Assert.Single(k9.Groups);
        Assert.Equal("ERROR", k9Group.Severity);
        Assert.Equal(1, k9.EntriesRead);

        /* K10 (#4501 round 2): a forged application_name spelling ERROR ahead of a real FATAL line - still
           in the error class, still kept - as ERROR, the matched (outer) label, the same as K9 above. */
        var k10 = StoreLogClassifier.Classify(
            DefaultPrefix + "x ERROR:  FATAL:  password authentication failed\n");
        var k10Group = Assert.Single(k10.Groups);
        Assert.Equal("ERROR", k10Group.Severity);
        Assert.Equal(1, k10.EntriesRead);
    }

    /// <summary>
    /// #4501's bounded refusal rule: shapes it must REFUSE (R1-R4). Each satisfies all four conditions and
    /// disagrees in severity, so the line opens no field — the same as one this reader never matched.
    /// </summary>
    [Fact]
    public void RefusedShapes_DifferentSeverityWithinTheWindowRefusesTheLine()
    {
        /* R1: the review's own misparse pin - read as ERROR before this fix, refused after it. RED at the
           pre-fix commit (proven separately in a detached worktree). */
        var r1 = StoreLogClassifier.Classify(
            DefaultPrefix + "ERROR:  LOG:  checkpoint starting: time\n");
        Assert.Empty(r1.Groups);
        Assert.Equal(0, r1.EntriesRead);

        /* R2: the same shape with an application_name ahead of the forged label. */
        var r2 = StoreLogClassifier.Classify(
            DefaultPrefix + "x ERROR:  LOG:  checkpoint starting: time\n");
        Assert.Empty(r2.Groups);
        Assert.Equal(0, r2.EntriesRead);

        /* R3: the companion forge - a STATEMENT field whose forged ERROR: disagrees with it, right after a
           real LOG entry. The STATEMENT line opens no field of its own; the LOG entry above it is unaffected
           and stays the only one read. */
        var r3 = StoreLogClassifier.Classify(
            DefaultPrefix + "LOG:  some real message\n"
            + DefaultPrefix + "STATEMENT:  ERROR:  fake severity\n");
        Assert.Equal(1, r3.EntriesRead);
        var r3Group = Assert.Single(r3.Groups);
        Assert.Equal("LOG", r3Group.Severity);

        /* R4: the forged label (found as L1) sits exactly 64 characters before the real one (M2) - the
           window's own boundary, 63 bytes plus the separator - and is refused; one character further apart
           puts M2 past the window and it is kept. */
        var atBoundaryPadding = new string('x', 55);
        var r4AtBoundary = StoreLogClassifier.Classify(
            DefaultPrefix + "ERROR:  " + atBoundaryPadding + " LOG:  past the pid\n");
        Assert.Empty(r4AtBoundary.Groups);
        Assert.Equal(0, r4AtBoundary.EntriesRead);

        var pastBoundaryPadding = new string('x', 56);
        var r4PastBoundary = StoreLogClassifier.Classify(
            DefaultPrefix + "ERROR:  " + pastBoundaryPadding + " LOG:  past the pid\n");
        var r4PastGroup = Assert.Single(r4PastBoundary.Groups);
        Assert.Equal("ERROR", r4PastGroup.Severity);

        /* R5 (#4501 round 2): the error class widens agreement, but an error-class label paired with a
           non-error severity still disagrees and is refused. */
        var r5 = StoreLogClassifier.Classify(
            DefaultPrefix + "x LOG:  ERROR:  x\n");
        Assert.Empty(r5.Groups);
        Assert.Equal(0, r5.EntriesRead);

        /* R6 (#4501 round 2): a companion field (DETAIL) as M2 carries no severity of its own, so it never
           agrees, and the FATAL line ahead of it is refused rather than kept. */
        var r6 = StoreLogClassifier.Classify(
            DefaultPrefix + "FATAL:  DETAIL:  x\n");
        Assert.Empty(r6.Groups);
        Assert.Equal(0, r6.EntriesRead);
    }

    /// <summary>Class + severity + occurrences, order-independent — a comparison that survives a change to
    /// the order groups happen to come back in, which is not part of any contract.</summary>
    private static SortedSet<string> Fingerprint(StoreLogClassifier.Census census)
    {
        var set = new SortedSet<string>(StringComparer.Ordinal);
        foreach (var group in census.Groups)
        {
            set.Add($"{group.EventClass}|{group.Severity}|{group.Occurrences}|{group.MessageText ?? "<none>"}");
        }

        return set;
    }

    [Fact]
    public void MaskEntry_NamesTheConstraint_AndKeepsTheRowTupleOutOfTheStoredText()
    {
        var raw = DefaultPrefix + "ERROR:  null value in column \"name\" of relation \"config_monitored_servers\" violates not-null constraint\n"
            + DefaultPrefix + "DETAIL:  Failing row contains (1, x, host-1, arn:aws:iam::123456789012:role/r, ext-secret-123, t).\n"
            + DefaultPrefix + "STATEMENT:  SELECT 1";

        var masked = StoreLogClassifier.MaskEntry(raw);

        Assert.DoesNotContain("ext-secret-123", masked, StringComparison.Ordinal);
        Assert.DoesNotContain("host-1", masked, StringComparison.Ordinal);
        Assert.Contains("violates not-null constraint", masked, StringComparison.Ordinal);
        Assert.Contains("DETAIL:  Failing row contains (...).", masked, StringComparison.Ordinal);
        Assert.Equal(masked, StoreLogClassifier.MaskEntry(masked));
    }

    [Theory]
    [InlineData("Key (name)=(alpha) already exists.", "Key (name)=(...) already exists.")]
    [InlineData("Key (host, port)=(db-1.example.test, 5432) already exists.", "Key (host, port)=(...) already exists.")]
    [InlineData("Key (server_id)=(5) is not present in table \"config_monitored_servers\".", "Key (server_id)=(...) is not present in table \"config_monitored_servers\".")]
    [InlineData("Key (name)=(a) already exists. and more (b) already exists.", "Key (name)=(...) already exists.")]
    [InlineData("Key (name)=(...) already exists.", "Key (name)=(...) already exists.")]
    [InlineData("Key (COALESCE(parent_id, 0), lower(name))=(0, prod) already exists.", "Key (COALESCE(parent_id, 0), lower(name))=(...) already exists.")]
    [InlineData("Key (COALESCE(parent_id, 0), lower(name))=(0, prod", "Key (COALESCE(parent_id, 0), lower(name))=(...)")]
    [InlineData("Key (COALESCE(parent_id, 0), lower(name))=(...) already exists.", "Key (COALESCE(parent_id, 0), lower(name))=(...) already exists.")]
    [InlineData("Failing row contains (1, x, host-1).", "Failing row contains (...).")]
    [InlineData("Partition key of the failing row contains (ts) = (2026-10-07 00:00:00).", "Partition key of the failing row contains (...).")]
    [InlineData("FAILING ROW CONTAINS (1, x).", "FAILING ROW CONTAINS (...).")]
    [InlineData("Process 12 waits for ShareLock on transaction 99; blocked by process 13.", "Process 12 waits for ShareLock on transaction 99; blocked by process 13.")]
    public void MaskRowValues_ReplacesTheKeyValue_AndLeavesOtherProseAlone(string detail, string expected)
    {
        Assert.Equal(expected, StoreLogClassifier.MaskRowValues(detail));
    }

    [Fact]
    public void MaskEntry_KeepsNoDetail_WhenTheStoresMessagesAreNotEnglish()
    {
        var raw = DefaultPrefix + "ERROR:  duplicate key value violates unique constraint \"config_monitored_servers_name_key\"\n"
            + DefaultPrefix + "DETAIL:  Key (name)=(prod-1) already exists.\n"
            + DefaultPrefix + "STATEMENT:  SELECT 1";

        var english = StoreLogClassifier.MaskEntry(raw, cut: false, detailInEnglish: true);
        Assert.Contains("DETAIL:  Key (name)=(...) already exists.", english, StringComparison.Ordinal);
        Assert.Equal(StoreLogClassifier.MaskEntry(raw), english);

        var other = StoreLogClassifier.MaskEntry(raw, cut: false, detailInEnglish: false);
        Assert.DoesNotContain("prod-1", other, StringComparison.Ordinal);
        Assert.Contains("DETAIL:  " + StoreLogClassifier.WithheldDetail, other, StringComparison.Ordinal);
        Assert.Contains("violates unique constraint", other, StringComparison.Ordinal);
        Assert.Equal(other, StoreLogClassifier.MaskEntry(other, cut: false, detailInEnglish: false));
    }

    [Fact]
    public void Classify_KeepsNoDetailInTheSample_WhenTheStoresMessagesAreNotEnglish()
    {
        var slab = DefaultPrefix + "ERROR:  duplicate key value violates unique constraint \"config_monitored_servers_name_key\"\n"
            + DefaultPrefix + "DETAIL:  Key (name)=(prod-1) already exists.\n";

        var english = StoreLogClassifier.Classify(slab);
        var other = StoreLogClassifier.Classify(slab, detailInEnglish: false);

        Assert.Contains(english.Groups, g => g.SampleLine?.Contains("Key (name)=(...)", StringComparison.Ordinal) == true);
        Assert.DoesNotContain(other.Groups, g => g.SampleLine?.Contains("prod-1", StringComparison.Ordinal) == true);
        Assert.Contains(other.Groups, g => g.SampleLine?.Contains(StoreLogClassifier.WithheldDetail, StringComparison.Ordinal) == true);
    }

    [Theory]
    [InlineData("C", true)]
    [InlineData("POSIX", true)]
    [InlineData("C.UTF-8", true)]
    [InlineData("en_US.UTF-8", true)]
    [InlineData("English_United States.1252", true)]
    [InlineData("ja_JP.UTF-8", false)]
    [InlineData("es_ES.UTF-8", false)]
    [InlineData("German_Germany.1252", false)]
    [InlineData("", false)]
    [InlineData(null, false)]
    public void IsEnglishLcMessages_ReadsTheLocaleName(string? value, bool expected)
    {
        Assert.Equal(expected, StoreLogClassifier.IsEnglishLcMessages(value));
    }


    private static string Render(string prefix, IEnumerable<string> messages)
    {
        var slab = new StringBuilder();
        foreach (var message in messages)
        {
            slab.Append(prefix).Append(message).Append('\n');
        }

        return slab.ToString();
    }
}
