/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.RegularExpressions;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// No store-side SQL literal may compare a naive collector timestamp column against a BARE clock function.
/// Every timestamp column the collectors write in both stores is <c>timestamp without time zone</c> holding naive UTC
/// — measured, the stored tables had no <c>timestamptz</c> column at all until #5655 added exactly two, the
/// <c>process_started_at</c> and <c>updated_at</c> of <c>config.service_version</c> (the only other
/// <c>timestamp with time zone</c> in the schema is the <c>stats_reset</c> column of a function's result, never stored).
/// #5654's <c>config.external_alert_pending</c> is the second exception: its time columns (<c>expires_at</c>,
/// <c>claimed_at</c>, <c>completed_at</c>) are <c>timestamptz</c>, so a <c>now()</c> compare would be correct, but the
/// scan is keyed on the column NAME (<c>claimed_at</c> and <c>completed_at</c> are naive on a table in the migrations), so
/// <c>ExternalAlertStore</c> binds those windows as <c>Kind=Utc</c> parameters from <c>DateTime.UtcNow</c> instead of
/// waiving them.
/// Those two are the deliberate exception: they hold an absolute instant that the viewers render in a chosen zone, are
/// written and read through <c>NpgsqlDbType.TimestampTz</c>, and no SQL compares them with <c>now()</c> in a window, so
/// the hazard below cannot arise for them. The scan below keys on the NAIVE column names (its DDL scrape skips
/// <c>timestamptz</c>), so they never enter its vocabulary and it stays correct for the rest of the schema. A new
/// <c>timestamptz</c> column that a window compares with a naive one needs its own thought; this pin does not cover it.
/// Meanwhile <c>now()</c> is <c>timestamptz</c>. The
/// mixed comparison is not an error: PostgreSQL resolves it by converting the NAIVE side at the store
/// SESSION's TimeZone, which initdb takes from the host OS and which
/// <c>DarlingManagedPostgres.BuildConfAppend</c> does not pin, so a managed store on a Windows host inherits
/// the machine's local zone and a bring-your-own store inherits whatever it was built with.
///
/// <para><b>The measurement.</b> On <c>timescale/timescaledb:latest-pg17</c> seeded one row per 52 seconds,
/// <c>WHERE collection_time &gt; now() - interval '1 hour'</c> returned 66 rows under
/// <c>TimeZone='UTC'</c> and 343 under <c>TimeZone='America/New_York'</c> — the same one-hour predicate
/// silently spanning five. West of UTC a window widens and grades stale data; east of UTC it narrows and can
/// return nothing at all, which is the direction that matters, because two of the sites this pin was written
/// for are alert reads and an alert that returns no rows never fires.</para>
///
/// <para><b>Why a source pin.</b> Every store anyone develops or tests against runs UTC, so the defect is
/// invisible in CI, invisible in a live-store probe, and invisible in review — the query reads exactly like
/// what it was meant to say. <see cref="PgReadKindDisciplineTests"/> already holds the C# BIND side of this
/// same discipline (a <c>Kind=Utc</c> DateTime makes Npgsql infer timestamptz); this holds the SQL LITERAL
/// side, which that scan cannot see.</para>
///
/// <para><b>What it does not claim.</b> It flags comparisons and clamps, not writes: a bare clock in a
/// <c>SET</c>, a <c>VALUES</c> row or a projection is a different defect shape (a local-time value stored,
/// rather than a window skewed) and Lite has several that are inert today because nothing reads those
/// columns back. Widening this to the write side is a separate change with a data-migration question
/// attached, so it is deliberately out of scope here rather than silently allowlisted.</para>
/// </summary>
public sealed class StoreSqlClockDisciplineTests
{
    /* Floors, so the scan cannot pass by finding nothing. Measured on dev: 602 files, 20,843 string literal
       bodies welded into 1,681 SQL-shaped UNITS (815 units weld two or more bodies; the widest welds 55),
       110 naive timestamp column names in Darling's store DDL and 33 in Lite's (#5820: scraped per store, floors 80 and 25). Set well below those so ordinary growth never trips them, but high
       enough that a broken glob or a desynchronised literal walk fails instead of reporting a clean bill of
       health. The column-vocabulary floor is the one that matters most: the discriminator needs those names,
       and a DDL scrape that quietly returned four of them would make every offender below invisible while
       still reporting thousands of literals scanned.

       The SQL floor counts welded units, which is FEWER than the bodies it reads - grouping collapsed 1,752
       per-body matches into 1,681 units while adding eight that no single body was SQL-shaped enough to
       reach. A drop is therefore not by itself evidence of lost reach; the unit count and the body count are
       both floored so a walk that desynchronised would fail the second one. */
    private const int MinimumFilesScanned = 200;
    private const int MinimumLiteralsScanned = 12_000;
    private const int MinimumSqlLiteralsScanned = 1_200;
    private const int MinimumDarlingTimestampColumnsKnown = 80;
    private const int MinimumLiteTimestampColumnsKnown = 25;

    /// <summary>
    /// Column NAMES whose timestamp frame depends on which table they are in, so a name-keyed scan cannot
    /// judge them and must not pretend to. All three are genuinely split:
    ///
    /// <list type="bullet">
    /// <item><c>sample_time</c> — <c>cpu_utilization_stats.sample_time</c> is deliberately the MONITORED
    /// SERVER's local wall clock (#1262 de-skews it per batch; Lite windows it through
    /// <c>GetTimeRangeServerLocal</c>), while <c>memory_pressure_events.sample_time</c> must be UTC.</item>
    /// <item><c>event_time</c> — <c>default_trace_events.event_time</c> is server-LOCAL (the .trc files
    /// store local time), while <c>system_health.event_time</c> is UTC. <c>ViewerSystemEventsTests</c> says
    /// it in one line: "system_health.event_time is UTC, default_trace.event_time is local".</item>
    /// <item><c>last_execution_time</c> — THREE tables declare it and they do not agree.
    /// <c>query_stats</c> and <c>procedure_stats</c> ship <c>sys.dm_exec_*_stats</c> DMV values verbatim, so
    /// both are server-LOCAL; <c>QueryStatsCollector</c> states it outright about its sibling column —
    /// "creation_time is in the monitored server's local time while collection times are UTC — comparing
    /// them client-side is a timezone bug on every server that is not UTC" — and the Lite reads that window
    /// on it correct for it explicitly, adding <c>$5 * INTERVAL '1' MINUTE</c> from the collected UTC offset.
    /// <c>query_store_stats.last_execution_time</c> is naive UTC: Query Store returns
    /// <c>datetimeoffset</c> and <c>QueryStoreCollector</c> normalizes through
    /// <c>DateTimeOffset.UtcDateTime</c> before storing. So the same name is two frames across three tables,
    /// and the analysis reads that window on it hit both.</item>
    /// </list>
    ///
    /// <para>Adding a name here REMOVES it from the discriminator, which is a real cost: a future bare clock
    /// compared against <c>query_store_stats.last_execution_time</c> would go unflagged, and there the naive-UTC
    /// bind this scan recommends would have been the right fix. That trade is taken deliberately, because the
    /// alternative is worse — the scan would confidently prescribe the wrong fix on two tables out of three,
    /// and a guard that names a defect and misdirects the repair is harder to recover from than one that
    /// declines to judge.</para>
    ///
    /// <para><c>CollectorTimestampFrameTests</c> is the authority for these, pinning the frame PER COLUMN
    /// against the read path each one protects. Its own remarks record that ITS first cut was a store-wide
    /// "all naive timestamps are UTC" rule that would have forbidden the CPU collector's intentional local
    /// clock — which is exactly the mistake a scan like this one makes if it assumes a name implies a
    /// frame. A server-local column compared against a bare clock is still a defect, but a DIFFERENT one
    /// with a different fix (de-skew by the server's offset, not bind naive UTC), so it belongs to that pin.
    /// Add a name here only with the same kind of evidence: a documented split, per table.</para>
    /// </summary>
    private static readonly string[] AmbiguousFrameColumns = ["sample_time", "event_time", "last_execution_time"];

    /// <summary>
    /// The bare <c>now()</c> calls left in the store's SQL. The first is waived on ARITHMETIC, not on being
    /// harmless: across UTC-12..UTC+14 its 48-hour window delivers 34–60 hours, 34h still covers the refresh
    /// cadence (startup, then riding the 24-hour purge) and 60h is still inside the 4-day raw retention. The
    /// query's own remarks carry the derivation and the two numbers that have to keep holding.
    /// <c>QueryTagSightingWriter.cs:UpsertSql</c> is waived on its column TYPE (#8979):
    /// <c>query_tag_sightings.last_seen</c> is <c>timestamptz</c> (<c>QueryTagSchema.cs</c>), so its
    /// <c>now()</c> comparison has no session time zone shift. The scan keys on names, and
    /// <c>last_seen</c> is naive in other tables. <c>QueryTagSightingStamps.cs:StampSql</c> is waived on the same
    /// ground (#10099): it compares <c>last_seen</c> of <c>query_tag_sightings</c> and of
    /// <c>query_tag_sighting_stamps</c>, both <c>timestamptz</c>, with <c>statement_timestamp()</c>, the statement's own start. It is not
    /// <c>now()</c>, the start of the transaction, because the stamp has to follow its gate's grant: the purge's barrier
    /// (<c>QueryTagSightingStamps.cs:RestampBarrierClockSql</c>, a <c>clock_timestamp()</c> read under the move lock, no column
    /// compared) orders a stamp against its clock by that grant, and nothing bounds the time between a transaction's start and its gate.
    /// <c>DarlingStoreMaintenanceReadinessReader.cs:LongTransactionsSql</c> is waived on its column TYPE (#12132): it compares
    /// <c>pg_stat_activity.xact_start</c> of the store itself, a <c>timestamptz</c>, with <c>now()</c>, so a session time zone shifts neither
    /// side. The scan keys on names, and <c>xact_start</c> became a naive name when <c>pg_autovacuum_workers</c> declared its copy (the
    /// collector stores it with <c>AT TIME ZONE 'UTC'</c>).
    /// </summary>
    private static readonly HashSet<string> Waived = new(StringComparer.Ordinal)
    {
        "DarlingModuleMap.cs:RefreshSql",
        "QueryTagSightingWriter.cs:UpsertSql",
        "QueryTagSightingStamps.cs:StampSql",
        "DarlingStoreMaintenanceReadinessReader.cs:LongTransactionsSql",
    };

    [Fact]
    public void NoStoreSqlComparesANaiveTimestampToABareClock()
    {
        /* #5820: one vocabulary PER STORE. A name is naive in one store and timestamptz in the other (Lite's DuckDB
           investigation tables declare expires_at, lease_until, submitted_at as TIMESTAMP; Darling's PostgreSQL ones
           declare them timestamptz), and a union flagged Darling's correct timestamptz-vs-now() comparisons. Each
           store's files are judged with the names ITS OWN DDL declares naive. */
        var darlingColumns = NaiveTimestampColumns(StoreKind.Darling);
        var liteColumns = NaiveTimestampColumns(StoreKind.Lite);

        Assert.True(
            darlingColumns.Count >= MinimumDarlingTimestampColumnsKnown,
            $"only {darlingColumns.Count} naive timestamp column names were scraped from Darling's store DDL (floor "
            + $"{MinimumDarlingTimestampColumnsKnown}) — the discriminator is blind without them, so this scan "
            + "would pass vacuously. Check the DDL globs below.");
        Assert.True(
            liteColumns.Count >= MinimumLiteTimestampColumnsKnown,
            $"only {liteColumns.Count} naive timestamp column names were scraped from Lite's store DDL (floor "
            + $"{MinimumLiteTimestampColumnsKnown}) — the discriminator is blind without them, so this scan "
            + "would pass vacuously. Check the DDL globs below.");

        /* collection_time is the column every windowed read is written against; naming it explicitly means a
           scrape that collects 40 obscure names and misses the load-bearing one still fails. */
        Assert.Contains("collection_time", darlingColumns);
        Assert.Contains("collection_time", liteColumns);

        var files = 0;
        var literals = 0;
        var sqlUnits = 0;
        var offenders = new List<string>();

        foreach (var (path, store) in StoreSourceFiles())
        {
            files++;
            var text = File.ReadAllText(path);
            var name = Path.GetFileName(path);
            var scan = ScanSource(text, store == StoreKind.Lite ? liteColumns : darlingColumns);

            literals += scan.Literals;
            sqlUnits += scan.SqlUnits;

            /* Built at most once per file, and only when a finding needs a name. */
            CSharpMemberMap.MemberMap? members = null;

            foreach (var (start, finding) in scan.Offenders)
            {
                members ??= CSharpMemberMap.Of(text);
                var member = CSharpMemberMap.EnclosingMember(members, start);

                /* The waiver key is file:member, so a wrong member name is a wrong DECISION here and
                   not merely a wrong message: it can miss a legitimate waiver, or collide with an
                   unrelated one and swallow a real finding. #3094 replaced the copy of the resolver
                   this file used to carry, which answered `if`, `using`, `while`, `Select` and
                   `NpgsqlCommand` at 21 sites in this very tree. */
                if (Waived.Contains(name + ":" + member))
                {
                    continue;
                }

                offenders.Add($"{name}:{member} — {finding}");
            }
        }

        Assert.True(files >= MinimumFilesScanned, $"scanned only {files} store source files (floor {MinimumFilesScanned})");
        Assert.True(literals >= MinimumLiteralsScanned, $"scanned only {literals} string literal bodies (floor {MinimumLiteralsScanned})");
        Assert.True(sqlUnits >= MinimumSqlLiteralsScanned, $"scanned only {sqlUnits} SQL-shaped units (floor {MinimumSqlLiteralsScanned})");

        Assert.True(
            offenders.Count == 0,
            "store SQL compares a naive collector timestamp against a bare clock function:"
            + Environment.NewLine + string.Join(Environment.NewLine, offenders) + Environment.NewLine
            + "The store session's TimeZone shifts the naive side, so the window widens west of UTC and can "
            + "return nothing east of it. Bind the bound as a Kind-Unspecified DateTime parameter computed "
            + "from DateTime.UtcNow (the clock that stamped collection_time), the way every other windowed "
            + "read here does.");
    }

    /// <summary>
    /// The discriminator, pinned in BOTH directions against literals written for the purpose. A scan like the
    /// one above is only worth its runtime if it flags the thing it names and leaves everything else alone;
    /// each positive here is a form that shipped in this repo, and each negative is a form the corpus
    /// contains and must not be dragged in with them.
    /// </summary>
    [Fact]
    public void TheDiscriminator_FlagsTheHazard_AndNothingElse()
    {
        var columns = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "collection_time", "updated_at", "last_seen" };

        string[] hazards =
        [
            /* The four spellings named in the rule. */
            "SELECT 1 FROM query_store_stats AS qs WHERE qs.server_id = $1 AND qs.collection_time > now() - interval '2 hours'",
            "SELECT 1 FROM t WHERE collection_time >= CURRENT_TIMESTAMP - interval '2 days'",
            "SELECT 1 FROM t WHERE collection_time >= LOCALTIMESTAMP - interval '10 minutes'",
            "SELECT 1 FROM t WHERE collection_time > now()::timestamp - interval '1 hour'",
            /* Column on the RIGHT of the operator. */
            "SELECT 1 FROM t WHERE now() - interval '1 hour' < collection_time",
            /* The clamp shape: no comparison operator anywhere, GREATEST does the comparing. */
            "SELECT time_bucket('1 hour', GREATEST((SELECT min(collection_time) FROM collect.query_stats), now()::timestamp - INTERVAL '35 days')) AS need_from",
            "SELECT LEAST(max(collection_time), now()) FROM t",
            /* BETWEEN, and a qualified alias. */
            "SELECT 1 FROM t AS x WHERE x.collection_time BETWEEN now() - interval '1 day' AND now()",
            /* HAVING and a JOIN's ON are predicate contexts too. */
            "SELECT 1 FROM t GROUP BY a HAVING max(collection_time) > now() - interval '1 hour'",
            "SELECT 1 FROM a JOIN b ON b.collection_time > now() - interval '1 hour'",
            /* Bare predicate FRAGMENTS — the shape these readers interpolate, with no statement keyword. */
            "AND r.collection_time >= NOW() - INTERVAL '10 MINUTES'",
            "AND   qs.collection_time > now() - interval '2 hours'",
        ];

        foreach (var sql in hazards)
        {
            Assert.True(
                MixedClockComparisons(sql, columns).Any(),
                "the discriminator MISSED a hazard it is named for: " + sql);
        }

        string[] benign =
        [
            /* The fix: the bound is a parameter. */
            "SELECT 1 FROM query_store_stats AS qs WHERE qs.server_id = $1 AND qs.collection_time > $2",
            "SELECT time_bucket('1 hour', GREATEST((SELECT min(collection_time) FROM collect.query_stats), $1)) AS need_from",
            /* The other legitimate spelling — both sides naive UTC. Rescued whether or not it is parenthesised
               and whether or not the timestamptz cast is written out. */
            "SELECT 1 FROM t WHERE collection_time > (now() AT TIME ZONE 'UTC') - interval '2 hours'",
            "SELECT 1 FROM t WHERE collection_time > now() AT TIME ZONE 'UTC' - interval '2 hours'",
            "SELECT 1 FROM t WHERE collection_time > now()::timestamptz AT TIME ZONE 'UTC' - interval '2 hours'",
            /* WRITES, not comparisons — the deliberate scope boundary. Lite ships all three shapes. */
            "UPDATE config_database_state_expected SET expected_state = 'ONLINE', updated_at = now()::TIMESTAMP WHERE server_id = $1",
            "INSERT INTO t (server_id, updated_at) SELECT $1, now()::TIMESTAMP FROM database_states WHERE collection_time = $2",
            "INSERT INTO t (completed_at, rows_removed) VALUES (CURRENT_TIMESTAMP, 4)",
            "INSERT INTO t (a, updated_at) SELECT $1, now() ON CONFLICT (a) DO UPDATE SET updated_at = now()",
            /* A clock with no naive column anywhere near it: TimescaleDB's own catalog is timestamptz, and its
               scheduler takes a timestamptz. Both ship in TimescaleSupport. */
            "SELECT alter_job($1::integer, next_start => now())",
            "SELECT j.hypertable_name FROM timescaledb_information.jobs AS j WHERE j.next_start < now()",
            /* The clock is spelled only in a SQL comment. Four wrong counts were produced here by scans that
               did not strip these. */
            "SELECT 1 FROM t WHERE collection_time > $1 /* not now() - interval '2 hours': the session zone shifts it */",
            "SELECT 1 FROM t WHERE collection_time > $1 -- was now() - interval '2 hours'",
            /* Fragments that are already right: the bound form, and the rescued spelling the viewer's
               monitored-servers upsert actually ships. */
            "AND r.collection_time >= $4",
            "(now() AT TIME ZONE 'UTC'), (now() AT TIME ZONE 'UTC')",
        ];

        foreach (var sql in benign)
        {
            Assert.False(
                MixedClockComparisons(sql, columns).Any(),
                "the discriminator FLAGGED a benign form: " + sql
                    + " => " + string.Join("; ", MixedClockComparisons(sql, columns)));
        }
    }

    /// <summary>
    /// #5820: the vocabulary is per store. A name declared naive in Lite's DuckDB DDL and <c>timestamptz</c> in
    /// Darling's PostgreSQL DDL is NOT an offender when a Darling file compares it to <c>now()</c> (timestamptz
    /// against timestamptz is correct), and IS one when a Lite file does. Pinned on fixture DDL, then on the real
    /// stores: Lite declares the investigation names naive, Darling does not.
    /// </summary>
    [Fact]
    public void ANameNaiveInLiteAndTimestamptzInDarling_IsJudgedPerStore()
    {
        var liteDdl = "CREATE TABLE investigation_requests (request_id VARCHAR, expires_at TIMESTAMP NOT NULL, lease_until TIMESTAMP)";
        var darlingDdl = "CREATE TABLE investigation_requests (request_id text, expires_at timestamptz NOT NULL, lease_until timestamptz)";
        var liteColumns = DeclaredNaiveColumns("const string Ddl = @\"" + liteDdl + "\";");
        var darlingColumns = DeclaredNaiveColumns("const string Ddl = @\"" + darlingDdl + "\";");

        Assert.Contains("expires_at", liteColumns);
        Assert.DoesNotContain("expires_at", darlingColumns);

        var sql = "SELECT 1 FROM investigation_requests AS r WHERE r.expires_at <= now()";

        Assert.False(
            MixedClockComparisons(sql, darlingColumns).Any(),
            "a Darling timestamptz column compared with now() was flagged by a name Lite declares naive");
        Assert.True(
            MixedClockComparisons(sql, liteColumns).Any(),
            "a Lite naive column compared with a bare now() was not flagged");

        var darlingReal = NaiveTimestampColumns(StoreKind.Darling);
        var liteReal = NaiveTimestampColumns(StoreKind.Lite);

        foreach (var name in new[] { "expires_at", "lease_until", "submitted_at" })
        {
            Assert.Contains(name, liteReal);
            Assert.DoesNotContain(name, darlingReal);
        }
    }

    /// <summary>
    /// The literal GROUPING, pinned against C# SOURCE fixtures rather than SQL strings. The defect it closes
    /// is not in the discriminator — that reads either half of a split predicate correctly — but in what the
    /// scan hands it, so a fixture written as SQL could not reach it. Each shape below is one this corpus
    /// contains.
    /// </summary>
    [Fact]
    public void TheScan_WeldsAPredicateSplitAcrossAConcatenation_AndWeldsNothingElse()
    {
        var columns = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "collection_time" };

        /* Split exactly at the operator: the first literal ends at `<`, the second opens with the clock.
           NEITHER body is a comparison on its own, so read one at a time this reports clean — and the second
           is not even SQL-shaped, so it never reaches the discriminator at all. */
        const string bareGlue = @"class C { const string Sql = @""DELETE FROM t WHERE collection_time < "" + @""now() - interval '1 hour'""; }";

        /* The same split with an EXPRESSION in the gap, which is the shape the store's composed SQL actually
           ships (`QueryStorePlanMap` and `QueryStoreTextStore` interpolate a column-name constant this way,
           and `DarlingPgColumnStatsReader.CoverageEvidenceSql` interpolates three values). */
        const string expressionGlue = @"class C { const string Sql = @""SELECT 1 FROM t WHERE collection_time > $1 AND collection_time < "" + Cast + @""now() - interval '1 hour'""; }";

        /* A comment in the gap, carrying both a clock and a `;`. The weld is judged on CODE characters, so
           neither can split a run the compiler joins — and this repo's SQL comments discuss `now()`
           constantly. */
        const string commentedGlue = @"class C { const string Sql = @""DELETE FROM t WHERE collection_time < "" /* not now(); the zone shifts it */ + @""now() - interval '1 hour'""; }";

        foreach (var (label, source) in new[]
        {
            ("bare + glue", bareGlue),
            ("expression glue", expressionGlue),
            ("comment in the gap", commentedGlue),
        })
        {
            Assert.True(
                ScanSource(source, columns).Offenders.Count > 0,
                $"the scan MISSED a predicate split across a concatenation ({label}) — this is the coverage "
                + "loss the grouping exists to close: " + source);
        }

        /* Welding these WOULD read as the hazard above, and welding them would be wrong. Each is the same
           two literals separated by something no concatenation puts between them. */
        var mustNotWeld = new (string Label, string Source)[]
        {
            ("separate statements",
                @"class C { const string A = @""DELETE FROM t WHERE collection_time < ""; const string B = @""now() - interval '1 hour'""; }"),
            ("separate arguments",
                @"class C { void M() { Run(@""DELETE FROM t WHERE collection_time < "", @""now() - interval '1 hour'""); } }"),
            ("collection elements",
                @"class C { static readonly string[] Parts = [@""DELETE FROM t WHERE collection_time < "", @""now() - interval '1 hour'""]; }"),
            /* The two shapes that make the glue test more than a first-character check. Each ends one
               statement or argument mid-concatenation and opens the next the same way, so the gap holds a
               `+` — the first at one end, the second at BOTH — and only the breaker between them says they
               are not one expression. Without these two the corpus stays green with the whole breaker test
               deleted, which is how a control ends up certifying nothing. */
            ("a + in the gap, but two statements",
                @"class C { void M() { var a = @""DELETE FROM t WHERE collection_time < "" + x; var b = @""now() - interval '1 hour'""; } }"),
            ("a + at BOTH ends of the gap, but two statements",
                @"class C { void M() { var a = @""DELETE FROM t WHERE collection_time < "" + x; var b = y + @""now() - interval '1 hour'""; } }"),
            ("a + at both ends of the gap, but two arguments",
                @"class C { void M() { Run(@""DELETE FROM t WHERE collection_time < "" + x, y + @""now() - interval '1 hour'""); } }"),
            /* A conditional's two arms. Nothing separates them but the `:`, so the gap holds no statement
               or argument break at all — these two are the only fixtures the `+`-at-both-ends test and the
               depth-zero colon test respectively are the sole reason for rejecting, and welding arms that
               never both run invents a predicate no execution can produce. */
            ("the two arms of a conditional",
                @"class C { void M() { var s = flag ? @""DELETE FROM t WHERE collection_time < "" + x : @""now() - interval '1 hour'""; } }"),
            ("the two arms of a conditional, + at both ends of the gap",
                @"class C { void M() { var s = flag ? @""DELETE FROM t WHERE collection_time < "" + x : y + @""now() - interval '1 hour'""; } }"),
            /* A comparison used as a condition, with the second literal concatenated inside the arm it
               governs. The gap ends with a `+` but does not START with one, and it holds no separator at
               depth zero at all, so the `+`-at-BOTH-ends test is the only thing that rejects it. Modelled
               on the real shape in DarlingMcpPgWraparoundTools, whose gap is
               `&&Rank(multi)>Rank(xid)?worst+`; measured, it and one other are the only two adjacent gaps
               in the corpus where a bare "the gap contains a +" rule would weld and this one does not. */
            ("a comparison in a condition, with the arm concatenating the next literal",
                @"class C { void M() { var s = k == @""DELETE FROM t WHERE collection_time < "" && Rank(m) > Rank(x) ? worst + @""now() - interval '1 hour'"" : other; } }"),
        };

        foreach (var (label, source) in mustNotWeld)
        {
            var found = ScanSource(source, columns).Offenders;

            Assert.True(
                found.Count == 0,
                $"the scan WELDED two literals that are not one concatenation ({label}), inventing a "
                + "predicate the runtime never builds: " + string.Join("; ", found.Select(o => o.Finding)));
        }

        /* The grouping's own shape, not only its end effect: one welded unit against two separate ones, so a
           regression that stopped welding while some other change kept the end-to-end assertions passing
           still fails here. */
        var welded = Assert.Single(ConcatenatedLiteralUnits(bareGlue));
        Assert.Equal(2, welded.Bodies);
        Assert.Contains("collection_time < now()", welded.Text, StringComparison.Ordinal);

        var separate = ConcatenatedLiteralUnits(mustNotWeld[0].Source);
        Assert.Equal(2, separate.Count);
        Assert.All(separate, unit => Assert.Equal(1, unit.Bodies));

        /* Nesting, pinned on the SHAPE rather than on a finding. A literal inside an interpolation hole
           must weld with neither its container nor its container's neighbours — two units, one body each —
           and 144 bodies in the corpus are nested that way, so grouping by source adjacency alone would
           splice a body into its own container. Deliberately not asserted through the discriminator: the
           walker preserves a nested literal's own text inside the container's rendering (only CODE is
           blanked), so a hole holding a column name is already a finding on the container alone, and a
           findings-based fixture here would pass whatever the grouping did with it. */
        var nested = ConcatenatedLiteralUnits(
            @"class C { void M() { var sql = $@""SELECT a FROM t WHERE {Col(@""collection_time"")} < $1""; } }");

        Assert.Equal(2, nested.Count);
        Assert.All(nested, unit => Assert.Equal(1, unit.Bodies));

        /* And the composition, which is the part the parent tracking actually buys. Here a container with a
           hole is concatenated to a following literal: the weld belongs to the CONTAINER, so its unit must
           carry both halves. Grouped by walk order instead, the nested body would be the run left open when
           the trailing literal arrives and would weld to THAT — silently dropping the container's own text
           out of the welded unit while still yielding two units, so a count-only assertion cannot see it. */
        var weldedContainer = ConcatenatedLiteralUnits(
            @"class C { void M() { var sql = $@""SELECT {F(@""x"")} FROM t "" + @""WHERE collection_time < now()""; } }");

        Assert.Equal(2, weldedContainer.Count);
        Assert.Contains(
            weldedContainer,
            unit => unit.Bodies == 2 && unit.Text.Contains("FROM t WHERE collection_time", StringComparison.Ordinal));

        /* The two renderings, pinned apart. A bare `+` contributes nothing at runtime, so welding with a
           space there would invent a token boundary in a statement split across source lines; an expression
           contributes an unknown string, so a space is the only substitution that changes no adjacency. */
        Assert.Contains(
            "collection_time < now()",
            ConcatenatedLiteralUnits(@"class C { const string S = @""WHERE collection_time < "" + @""now()""; }")[0].Text,
            StringComparison.Ordinal);

        Assert.Contains(
            "collection_time <  now()",
            ConcatenatedLiteralUnits(@"class C { const string S = @""WHERE collection_time < "" + Cast + @""now()""; }")[0].Text,
            StringComparison.Ordinal);
    }

    /* ---------------- literal grouping ---------------- */

    /// <summary>
    /// What one file's scan found: the counters that certify it was not vacuous, and each offender with the
    /// offset it starts at. One value rather than three out-parameters, so a caller cannot take the
    /// offenders and drop the counters that are the only evidence they mean anything.
    /// </summary>
    internal readonly record struct SourceScan(
        int Literals, int SqlUnits, IReadOnlyList<(int Start, string Finding)> Offenders);

    /// <summary>
    /// One C# file's SQL, judged. Internal and FILE-shaped rather than corpus-shaped so the control pin
    /// above exercises the same grouping, the same SQL-shape filter and the same discriminator the corpus
    /// scan runs; a control that reconstructed any of the three would certify behaviour this scan does not
    /// have.
    /// </summary>
    internal static SourceScan ScanSource(string text, ISet<string> columns)
    {
        ArgumentNullException.ThrowIfNull(text);
        ArgumentNullException.ThrowIfNull(columns);

        var literals = 0;
        var sqlUnits = 0;
        var offenders = new List<(int Start, string Finding)>();

        foreach (var (start, sql, bodies) in ConcatenatedLiteralUnits(text))
        {
            literals += bodies;

            if (!LooksLikeSql(sql))
            {
                continue;
            }

            sqlUnits++;

            foreach (var finding in MixedClockComparisons(sql, columns))
            {
                offenders.Add((start, finding));
            }
        }

        return new SourceScan(literals, sqlUnits, offenders);
    }

    /// <summary>
    /// <para>Every string in <paramref name="text"/> as a scanned UNIT: a maximal run of string literals
    /// welded by C# <c>+</c> concatenation into the one string the runtime builds, with the offset the run
    /// starts at and how many literal bodies went into it.</para>
    ///
    /// <para><b>Why a run and not a body.</b> A predicate assembled as
    /// <c>@"… WHERE collection_time &lt; " + Bound + @"now() - interval '1 hour'"</c> is several bodies, and
    /// a bare clock on one side of a <c>+</c> with the naive column on the other is a comparison in NEITHER
    /// of them. Read one body at a time this scan reports clean on it, which is a pass for the wrong reason.
    /// Measured on the corpus: 815 runs weld two or more literals, and EIGHT are units no member body is
    /// even SQL-shaped enough to reach the discriminator — four of those eight are the
    /// <c>config_alert_log</c> reads in <c>DarlingAlertReader</c> and <c>ViewerDataService.AlertHistory</c>,
    /// which is the site class this pin's own remarks name as its reason for existing.</para>
    ///
    /// <para><b>The gap is rendered by what the runtime puts there.</b> Glue that is a bare <c>+</c>
    /// contributes nothing, so those bodies weld with nothing — inserting a space would invent a token
    /// boundary in a statement merely split across source lines. Glue carrying an EXPRESSION contributes an
    /// unknown string, so those weld with a single space: the same substitution, for the same reason,
    /// <see cref="CSharpSourceWalker.StringLiteralBodies"/> already makes for an interpolation hole — a
    /// space changes no adjacency, and eliding it would fuse the tokens either side into one word that
    /// neither the source nor the database ever contains.</para>
    ///
    /// <para><b>What is deliberately not welded</b>, because welding it would invent a predicate the runtime
    /// never builds: literals in separate statements, in separate arguments or collection elements, or in
    /// separate blocks, and the two arms of a conditional. A run is recognised by glue that begins and
    /// ends with <c>+</c> and holds no separator at expression depth zero — see
    /// <see cref="WeldBetween"/>, which measures what each of those two tests is the sole reason for
    /// rejecting. Judged on CODE characters only, so a <c>;</c> written in a comment between two
    /// concatenated literals cannot split a run the compiler joins.</para>
    ///
    /// <para><b>Nesting is respected.</b> A literal inside an interpolation hole is a body of its own and
    /// its container has that hole blanked, so it welds only with its own siblings inside the hole. 144
    /// bodies in the corpus are nested that way.</para>
    ///
    /// <para><b>Stated limit.</b> The glue's VALUE is not resolved, so a hazard whose column or clock lives
    /// in the interpolated constant rather than in a literal is still outside this scan — welding cannot
    /// invent text it never sees. Resolving constants across files is a different instrument.</para>
    /// </summary>
    internal static IReadOnlyList<(int Start, string Text, int Bodies)> ConcatenatedLiteralUnits(string text)
    {
        ArgumentNullException.ThrowIfNull(text);

        /* The same walk the bodies come from, with the literals blanked instead of kept, so the gap between
           two bodies is read with exactly the walker's notion of what is code. */
        var code = CSharpSourceWalker.StripCommentsAndStrings(text);

        var bodies = CSharpSourceWalker.StringLiteralBodies(text)
            .Select(body => (body.Start, body.Text, End: body.Start + body.Text.Length))
            .OrderBy(body => body.Start)
            .ThenByDescending(body => body.End)
            .ToList();

        /* The innermost body strictly containing each one, or -1 at the top level. A container sorts before
           its content, so the first enclosing span found walking backwards is the innermost. */
        var parent = new int[bodies.Count];

        for (var i = 0; i < bodies.Count; i++)
        {
            parent[i] = -1;

            for (var j = i - 1; j >= 0; j--)
            {
                if (bodies[j].Start <= bodies[i].Start && bodies[i].End <= bodies[j].End)
                {
                    parent[i] = j;
                    break;
                }
            }
        }

        var starts = new List<int>();
        var texts = new List<StringBuilder>();
        var counts = new List<int>();
        var ends = new List<int>();

        /* The run currently open at each nesting level, so a body welds with the previous body under its
           OWN parent and never with whatever literal happened to be walked most recently. */
        var open = new Dictionary<int, int>();

        for (var i = 0; i < bodies.Count; i++)
        {
            if (open.TryGetValue(parent[i], out var run)
                && WeldBetween(code, ends[run], bodies[i].Start) is { } weld)
            {
                texts[run].Append(weld).Append(bodies[i].Text);
                counts[run]++;
                ends[run] = bodies[i].End;
                continue;
            }

            starts.Add(bodies[i].Start);
            texts.Add(new StringBuilder(bodies[i].Text));
            counts.Add(1);
            ends.Add(bodies[i].End);
            open[parent[i]] = starts.Count - 1;
        }

        var units = new List<(int Start, string Text, int Bodies)>(starts.Count);

        for (var i = 0; i < starts.Count; i++)
        {
            units.Add((starts[i], texts[i].ToString(), counts[i]));
        }

        return units;
    }

    /// <summary>
    /// What the runtime puts between two literal bodies — <c>""</c> for a bare <c>+</c>, a single space for
    /// glue carrying an expression — or null when the two are not one concatenation.
    ///
    /// <para><b>Two tests, and each is load-bearing on a shape the other clears.</b> A `+` at BOTH ends is
    /// what an argument list, a collection initializer and the second arm of a conditional fail. A
    /// separator at expression depth ZERO is what a gap that ends one statement mid-concatenation and opens
    /// the next the same way fails — <c>… + x; var b = y + …</c> has a `+` at both ends and is two
    /// statements. Measured on the corpus: 2,175 gaps have a `+` at both ends and 10 of them are that
    /// shape, in files whose business is composing SQL (<c>ComposeCompiler</c>, <c>DarlingNetworkConfigEditor</c>).
    /// Welding one would splice unrelated fragments and could invent an offender.</para>
    ///
    /// <para><b>Depth is why the separator test is a walk and not a <c>Contains</c>.</b> A comma inside the
    /// glue's own call — <c>+ DarlingToolExitCode.Diagnose(exitCode, exePath) +</c>, four times in this
    /// corpus — is one concatenation, and rejecting it would be a miss for no gain. A comma at depth zero
    /// is an argument boundary. Same for a colon: parenthesised it is a conditional inside the glue, bare
    /// it is a conditional's two arms and welding across it splices branches that never both run.</para>
    /// </summary>
    private static string? WeldBetween(string code, int end, int start)
    {
        if (start < end)
        {
            return null;
        }

        var glue = new StringBuilder(start - end);

        for (var i = end; i < start; i++)
        {
            if (!char.IsWhiteSpace(code[i]))
            {
                glue.Append(code[i]);
            }
        }

        var between = glue.ToString();

        if (between.Length == 0 || between[0] != '+' || between[^1] != '+')
        {
            return null;
        }

        var depth = 0;

        for (var i = 0; i < between.Length; i++)
        {
            var c = between[i];

            if (c is '(' or '[' or '{')
            {
                depth++;
            }
            else if (c is ')' or ']' or '}')
            {
                /* Below zero means the gap CLOSED a scope that was already open when it started, so the
                   two literals sit in different arguments or different blocks. */
                if (--depth < 0)
                {
                    return null;
                }
            }
            else if (depth == 0 && (c is ';' or ','))
            {
                return null;
            }
            else if (depth == 0 && c == ':')
            {
                /* `global::Foo` is the one legitimate top-level colon pair in an expression — the same
                   carve-out CSharpSourceWalker makes inside an interpolation hole. */
                if (i + 1 >= between.Length || between[i + 1] != ':')
                {
                    return null;
                }

                i++;
            }
        }

        return depth == 0 ? between.Length == 1 ? string.Empty : " " : null;
    }

    /* ---------------- the discriminator ---------------- */

    /// <summary>Bare clock reads. A store-local <c>now()::timestamp</c> is the same hazard spelled as a cast,
    /// so the cast is matched as part of the occurrence rather than left to look like a rescue — but the
    /// <c>\b</c> after it is load-bearing: without it the optional cast eats the first eleven characters of
    /// <c>::timestamptz</c>, the rescue that follows no longer sits at the match's end, and
    /// <c>now()::timestamptz AT TIME ZONE 'UTC'</c> — a CORRECT form — reads as an offender.</summary>
    private static readonly Regex ClockRegex = new(
        @"\b(?:now\s*\(\s*\)|current_timestamp|localtimestamp|statement_timestamp\s*\(\s*\)|transaction_timestamp\s*\(\s*\)|clock_timestamp\s*\(\s*\))(?:\s*::\s*timestamp\b)?",
        RegexOptions.IgnoreCase | RegexOptions.Compiled);

    /// <summary><c>AT TIME ZONE 'UTC'</c> immediately after the clock makes both sides naive UTC. It binds
    /// tighter than the arithmetic that follows, so the unparenthesised form is equally safe.</summary>
    private static readonly Regex RescueRegex = new(
        @"\G\s*(?:::\s*timestamptz\s*)?at\s+time\s+zone\s+'utc'",
        RegexOptions.IgnoreCase | RegexOptions.Compiled);

    private static readonly Regex ComparisonRegex = new(
        @"(?:>=|<=|<>|!=|>|<|=|\bbetween\b)", RegexOptions.IgnoreCase | RegexOptions.Compiled);

    /// <summary>Keywords that open a PREDICATE. A clock reached from one of these is being compared; a clock
    /// reached from <c>SET</c>, <c>SELECT</c> or <c>VALUES</c> is being stored, which is a different defect
    /// and not this pin's business.</summary>
    private static readonly HashSet<string> PredicateOpeners = new(StringComparer.OrdinalIgnoreCase)
    {
        "WHERE", "AND", "OR", "HAVING", "ON", "WHEN", "THEN", "ELSE",
    };

    private static readonly HashSet<string> SpanBoundaries = new(StringComparer.OrdinalIgnoreCase)
    {
        "WHERE", "AND", "OR", "HAVING", "ON", "WHEN", "THEN", "ELSE", "SELECT", "SET", "VALUES",
        "ORDER", "GROUP", "LIMIT", "OFFSET", "RETURNING", "INSERT", "UPDATE", "DELETE", "FROM",
        "JOIN", "UNION", "EXCEPT", "INTERSECT", "CONFLICT", "DO", "AS", "BY", "INTO",
    };

    /// <summary>Clamp functions: they compare their arguments without any operator being written, so the
    /// predicate walk cannot see them. <c>BaselineBackfillProbeSql</c> was exactly this shape.</summary>
    private static readonly Regex ClampRegex = new(
        @"\b(?:greatest|least)\s*\(", RegexOptions.IgnoreCase | RegexOptions.Compiled);

    /// <summary>
    /// Every place <paramref name="sql"/> puts a bare clock in a comparison or a clamp with one of
    /// <paramref name="columns"/>. Internal so the corpus scan and the control pin share one implementation
    /// — a copy would let the controls certify behaviour the corpus scan does not have.
    /// </summary>
    internal static IEnumerable<string> MixedClockComparisons(string sql, ISet<string> columns)
    {
        ArgumentNullException.ThrowIfNull(sql);
        ArgumentNullException.ThrowIfNull(columns);

        var text = StripSqlComments(sql);
        var findings = new List<string>();

        foreach (Match clock in ClockRegex.Matches(text))
        {
            if (RescueRegex.Match(text, clock.Index + clock.Length).Success)
            {
                continue;
            }

            var span = ClampArgumentsAround(text, clock.Index) ?? PredicateSpanAround(text, clock.Index);

            if (span is null || !MentionsColumn(span, columns))
            {
                continue;
            }

            findings.Add(Collapse(span));
        }

        return findings;
    }

    /// <summary>The innermost <c>GREATEST</c>/<c>LEAST</c> argument list containing <paramref name="index"/>,
    /// or null when the clock is not inside one.</summary>
    private static string? ClampArgumentsAround(string text, int index)
    {
        foreach (Match clamp in ClampRegex.Matches(text))
        {
            var open = clamp.Index + clamp.Length - 1;

            if (open >= index)
            {
                continue;
            }

            var depth = 0;

            for (var i = open; i < text.Length; i++)
            {
                if (text[i] == '(')
                {
                    depth++;
                }
                else if (text[i] == ')')
                {
                    depth--;

                    if (depth == 0)
                    {
                        if (index < i)
                        {
                            return text[open..(i + 1)];
                        }

                        break;
                    }
                }
            }
        }

        return null;
    }

    /// <summary>
    /// The predicate <paramref name="index"/> sits in: outward to the nearest boundary keyword, an
    /// unbalanced parenthesis, or a comma at this depth. Returns null unless the predicate was OPENED by a
    /// boolean keyword and actually contains a comparison — that pair is what separates
    /// <c>WHERE col = now()</c> from <c>SET col = now()</c>.
    /// </summary>
    private static string? PredicateSpanAround(string text, int index)
    {
        var (left, opener) = WalkLeft(text, index);
        var right = WalkRight(text, index);

        if (opener is null || !PredicateOpeners.Contains(opener))
        {
            return null;
        }

        var span = text[left..right];

        return ComparisonRegex.IsMatch(span) ? span : null;
    }

    private static (int Start, string? Opener) WalkLeft(string text, int index)
    {
        var depth = 0;
        var i = index;

        while (i > 0)
        {
            var c = text[i - 1];

            if (c == ')')
            {
                depth++;
            }
            else if (c == '(')
            {
                if (depth == 0)
                {
                    return (i, null);
                }

                depth--;
            }
            else if (depth == 0 && (c == ',' || c == ';'))
            {
                return (i, null);
            }
            else if (depth == 0 && char.IsLetter(c))
            {
                var end = i;
                var start = end;

                while (start > 0 && (char.IsLetterOrDigit(text[start - 1]) || text[start - 1] == '_'))
                {
                    start--;
                }

                var word = text[start..end];

                if (SpanBoundaries.Contains(word))
                {
                    return (end, word);
                }

                i = start;
                continue;
            }

            i--;
        }

        return (0, null);
    }

    private static int WalkRight(string text, int index)
    {
        var depth = 0;
        var i = index;

        while (i < text.Length)
        {
            var c = text[i];

            if (c == '(')
            {
                depth++;
            }
            else if (c == ')')
            {
                if (depth == 0)
                {
                    return i;
                }

                depth--;
            }
            else if (depth == 0 && (c == ',' || c == ';'))
            {
                return i;
            }
            else if (depth == 0 && char.IsLetter(c))
            {
                var start = i;
                var end = start;

                while (end < text.Length && (char.IsLetterOrDigit(text[end]) || text[end] == '_'))
                {
                    end++;
                }

                var word = text[start..end];

                if (SpanBoundaries.Contains(word) && start != index)
                {
                    return start;
                }

                i = end;
                continue;
            }

            i++;
        }

        return text.Length;
    }

    private static bool MentionsColumn(string span, ISet<string> columns)
    {
        foreach (Match word in Regex.Matches(span, @"[A-Za-z_][A-Za-z0-9_]*"))
        {
            if (columns.Contains(word.Value))
            {
                return true;
            }
        }

        return false;
    }

    /* ---------------- corpus ---------------- */

    private enum StoreKind
    {
        Darling,
        Lite,
    }

    /// <summary>
    /// Column names declared <c>timestamp</c> / <c>TIMESTAMP</c> (never <c>timestamptz</c>) by ONE store's DDL
    /// (#5820: per store, because a name can be naive in one and timestamptz in the other). Scraped from the
    /// DDL's own literals rather than listed here, so a column added by a new migration rung is covered the day
    /// it lands — and read through the literal walk, so a name written in a comment cannot enter the vocabulary.
    /// </summary>
    private static HashSet<string> NaiveTimestampColumns(StoreKind store, [CallerFilePath] string thisFile = "")
    {
        var names = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        foreach (var path in DdlFiles(store, thisFile))
        {
            names.UnionWith(DeclaredNaiveColumns(File.ReadAllText(path)));
        }

        foreach (var ambiguous in AmbiguousFrameColumns)
        {
            names.Remove(ambiguous);
        }

        return names;
    }

    /// <summary>The naive-timestamp column names one source text declares, through the welded literal units.</summary>
    private static HashSet<string> DeclaredNaiveColumns(string text)
    {
        var names = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        var declaration = new Regex(
            @"(?:^|[(,])\s*(?<name>[A-Za-z_][A-Za-z0-9_]*)\s+timestamp\b(?!\s*(?:with|tz))",
            RegexOptions.IgnoreCase | RegexOptions.Multiline);

        /* The same welded units the SQL scan reads, not raw bodies, because a DDL literal assembled by
           concatenation splits its own column list and this vocabulary is what the discriminator has -
           a name it never learns is an offender it cannot see. */
        foreach (var (_, body, _) in ConcatenatedLiteralUnits(text))
        {
            foreach (Match match in declaration.Matches(body))
            {
                names.Add(match.Groups["name"].Value);
            }
        }

        /* `timestamp` is the type keyword, not a column; it turns up when a cast is written across a line
           break inside a DDL literal. Left in, it would match every SQL literal that casts anything. */
        names.Remove("timestamp");

        return names;
    }

    private static IEnumerable<string> DdlFiles(StoreKind store, string thisFile)
    {
        var dir = store == StoreKind.Lite ? LiteDir(thisFile, "Database") : StorageDir(thisFile);

        foreach (var path in Directory.EnumerateFiles(dir, "*.cs", SearchOption.AllDirectories))
        {
            yield return path;
        }
    }

    /// <summary>
    /// Both apps' store-side source: everything that composes SQL against a Darling (PostgreSQL) or Lite
    /// (DuckDB) store. The collectors are deliberately NOT here — their SQL runs against a monitored SQL
    /// Server, whose clock policy is a separate question with at least one deliberately local caller.
    ///
    /// <para>The two analysis projects are BOTH roots, and the pairing is the point: they are ports of one
    /// another (<c>PgFactCollector</c> / <c>DuckDbFactCollector</c>, <c>PgDrillDownCollector</c> /
    /// <c>DrillDownCollector</c>) composing the same windowed reads against the two stores, so covering one
    /// and not the other leaves the scan blind on whichever side the next port lands. Darling's analysis
    /// project carries 225 <c>collection_time</c> references across its SQL literals — the exact corpus this
    /// scan exists to judge.</para>
    /// </summary>
    private static IEnumerable<(string Path, StoreKind Store)> StoreSourceFiles([CallerFilePath] string thisFile = "")
    {
        var roots = new[]
        {
            (StorageDir(thisFile), StoreKind.Darling),
            (ServiceDir(thisFile), StoreKind.Darling),
            (ViewerDir(thisFile), StoreKind.Darling),
            (AnalysisDir(thisFile), StoreKind.Darling),
            (LiteDir(thisFile, "Services"), StoreKind.Lite),
            (LiteDir(thisFile, "Database"), StoreKind.Lite),
            (LiteDir(thisFile, "Analysis"), StoreKind.Lite),
        };

        foreach (var (root, store) in roots)
        {
            foreach (var path in Directory.EnumerateFiles(root, "*.cs", SearchOption.AllDirectories))
            {
                if (path.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.Ordinal)
                    || path.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}", StringComparison.Ordinal))
                {
                    continue;
                }

                yield return (path, store);
            }
        }
    }

    private static string DarlingDir(string thisFile) =>
        Path.GetFullPath(Path.Combine(Path.GetDirectoryName(thisFile)!, ".."));

    private static string StorageDir(string thisFile) =>
        Directory.Exists(Path.Combine(DarlingDir(thisFile), "PerformanceMonitor.Darling.Storage"))
            ? Path.Combine(DarlingDir(thisFile), "PerformanceMonitor.Darling.Storage")
            : throw new DirectoryNotFoundException("Darling Storage project not found from " + thisFile);

    private static string ServiceDir(string thisFile) =>
        Path.Combine(DarlingDir(thisFile), "PerformanceMonitor.Darling.Service");

    private static string ViewerDir(string thisFile) =>
        Path.Combine(DarlingDir(thisFile), "PerformanceMonitor.Darling.Viewer");

    private static string AnalysisDir(string thisFile) =>
        Path.Combine(DarlingDir(thisFile), "PerformanceMonitor.Darling.Analysis");

    private static string LiteDir(string thisFile, string leaf) =>
        Path.GetFullPath(Path.Combine(DarlingDir(thisFile), "..", "Lite", leaf));

    /* ---------------- text helpers ---------------- */

    /// <summary>
    /// Whether a literal is worth reading as SQL: a whole statement, OR a bare predicate FRAGMENT.
    ///
    /// <para>The fragment arm is not padding. These readers assemble filters as standalone literals and
    /// interpolate them — <c>LocalDataService.WaitStats</c> builds five that way — so a fragment like
    /// <c>"AND r.collection_time &gt;= NOW() - INTERVAL '10 MINUTES'"</c> carries no statement keyword at
    /// all, and a statement-only filter skips the shape most likely to reintroduce this. A fragment is
    /// recognised by carrying both a clock and a comparison, which is all the discriminator needs to judge
    /// it.</para>
    ///
    /// <para>Applied to a welded UNIT, not to one literal body, so a fragment whose column sits in one
    /// literal and whose clock sits in the next is read as the predicate it is — see
    /// <see cref="ConcatenatedLiteralUnits"/> for why, and for the limit that remains.</para>
    /// </summary>
    private static bool LooksLikeSql(string body) =>
        body.Contains("SELECT ", StringComparison.OrdinalIgnoreCase)
        || body.Contains("INSERT ", StringComparison.OrdinalIgnoreCase)
        || body.Contains("UPDATE ", StringComparison.OrdinalIgnoreCase)
        || body.Contains("DELETE ", StringComparison.OrdinalIgnoreCase)
        || body.Contains("CREATE ", StringComparison.OrdinalIgnoreCase)
        || body.Contains(" FROM ", StringComparison.OrdinalIgnoreCase)
        || (ClockRegex.IsMatch(body) && ComparisonRegex.IsMatch(body));

    /// <summary>Blanks SQL comments, preserving length so an offset still points where it did. The repo's SQL
    /// is heavily commented and those comments discuss <c>now()</c> constantly — including in the waiver this
    /// pin allows — so a scan that skips this step measures the prose.</summary>
    private static string StripSqlComments(string sql)
    {
        var sb = new StringBuilder(sql);

        for (var i = 0; i < sb.Length - 1; i++)
        {
            if (sb[i] == '-' && sb[i + 1] == '-')
            {
                while (i < sb.Length && sb[i] != '\n')
                {
                    sb[i++] = ' ';
                }

                continue;
            }

            if (sb[i] == '/' && sb[i + 1] == '*')
            {
                var close = sql.IndexOf("*/", i + 2, StringComparison.Ordinal);
                var end = close < 0 ? sb.Length : close + 2;

                while (i < end)
                {
                    if (sb[i] != '\n')
                    {
                        sb[i] = ' ';
                    }

                    i++;
                }

                i--;
            }
        }

        return sb.ToString();
    }

    private static string Collapse(string span)
    {
        var one = Regex.Replace(span.Trim(), @"\s+", " ");

        return one.Length <= 160 ? one : one[..160] + "…";
    }
}
