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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Generates Darling's Postgres schema from the collector definitions' engine-neutral column metadata
/// (<see cref="ICollectorSchemaInfo"/>), the same metadata Lite's DuckDB schema was written against. Names and types mirror
/// Lite's (id prefixes, capture_time on the config snapshots, per-column numeric(p,s)) so analysis SQL can twin without translation.
/// Two deviations: DuckDB's PRIMARY KEY on the prefix id column is not carried over (TimescaleDB hypertables need the partition
/// column in any unique constraint, and bulk COPY wants none), so the id stays a NOT NULL bigint. Index names are uniform
/// (idx_&lt;table&gt;_time) where Lite's are irregular, which no analysis SQL references.
/// </summary>
public static class PgSchemaGenerator
{
    /// <summary>Maps an engine-neutral collector column to its Postgres type.</summary>
    public static string TypeFor(CollectorColumn column)
    {
        if (column is null)
        {
            throw new ArgumentNullException(nameof(column));
        }

        switch (column.Type)
        {
            case CollectorColumnType.BigInt: return "bigint";
            case CollectorColumnType.Integer: return "integer";
            case CollectorColumnType.SmallInt: return "smallint";
            case CollectorColumnType.Varchar: return "text";
            /* UTC by convention across the product; matches DuckDB TIMESTAMP (no tz). */
            case CollectorColumnType.Timestamp: return "timestamp";
            case CollectorColumnType.Double: return "double precision";
            case CollectorColumnType.Decimal:
                if (column.Precision <= 0)
                {
                    throw new InvalidOperationException(
                        $"Decimal column '{column.Name}' has no declared precision/scale — mirror the DuckDB DECIMAL(p,s) from Lite's schema.");
                }
                return $"numeric({column.Precision},{column.Scale})";
            case CollectorColumnType.Boolean: return "boolean";
            case CollectorColumnType.Guid: return "uuid";
            case CollectorColumnType.Json: return "jsonb";
            default:
                throw new ArgumentOutOfRangeException(nameof(column), column.Type, "Unmapped collector column type");
        }
    }

    /// <summary>Emits CREATE TABLE IF NOT EXISTS for one collector's destination table.</summary>
    public static string CreateTable(ICollectorSchemaInfo schema)
    {
        if (schema is null)
        {
            throw new ArgumentNullException(nameof(schema));
        }

        var sb = new StringBuilder();
        sb.Append("CREATE TABLE IF NOT EXISTS ").Append(schema.TargetTable).Append(" (\n");

        if (schema.IncludesCollectionId)
        {
            sb.Append("    ").Append(schema.PrefixIdColumnName).Append(" bigint NOT NULL,\n");
        }

        sb.Append("    ").Append(schema.PrefixTimeColumnName).Append(" timestamp NOT NULL,\n");
        sb.Append("    server_id integer NOT NULL,\n");
        sb.Append("    server_name text NOT NULL");

        foreach (var column in schema.PayloadColumns)
        {
            sb.Append(",\n    ").Append(column.Name).Append(' ').Append(TypeFor(column));
        }

        sb.Append("\n);");
        return sb.ToString();
    }

    /// <summary>
    /// Emits the table's retrieval index, mirroring Lite's index columns: the default is (server_id, &lt;prefix time&gt;).
    /// memory_pressure_events indexes its payload sample_time, index_object_stats has a composite object drill index, and
    /// server_config / database_config have none. Returns null when the table has none.
    /// </summary>
    public static string? CreateIndex(ICollectorSchemaInfo schema)
    {
        if (schema is null)
        {
            throw new ArgumentNullException(nameof(schema));
        }

        switch (schema.TargetTable)
        {
            case "server_config":
            case "database_config":
                return null;
            case "memory_pressure_events":
                return "CREATE INDEX IF NOT EXISTS idx_memory_pressure_events_time ON memory_pressure_events(server_id, sample_time);";
            case "index_object_stats":
                return "CREATE INDEX IF NOT EXISTS idx_index_object_stats_object ON index_object_stats(server_id, database_name, object_id, index_id, collection_time);";
            default:
                return $"CREATE INDEX IF NOT EXISTS idx_{schema.TargetTable}_time ON {schema.TargetTable}(server_id, {schema.PrefixTimeColumnName});";
        }
    }

    /// <summary>
    /// The two schemas the V8 security split introduces. <c>collect</c> holds the collector hypertables plus the service-written,
    /// user-read metadata (read-only to the admin and viewer roles). <c>config</c> holds the tables an operator mutates through the
    /// Viewer or MCP. Table names are unchanged and resolve through <c>search_path = collect, config, public</c>.
    /// </summary>
    public const string CollectSchema = "collect";
    public const string ConfigSchema = "config";

    /// <summary>The database-default search path V8 establishes (see <see cref="GenerateV8Move"/>).</summary>
    public const string SearchPath = "collect, config, public";

    /// <summary>
    /// The service-written, user-read metadata tables in <c>collect</c> that are not in <see cref="CollectorCatalog"/>.
    /// <c>analysis_findings</c> is viewer-read-only, so it lives here and not with the operator-writable mutes.
    /// <c>darling_schema_version</c> is migration metadata (owner-only).
    /// </summary>
    public static readonly IReadOnlyList<string> CollectMetadataTables = new[]
    {
        "servers",
        "collection_log",
        "analysis_findings",
        "darling_schema_version",
    };

    /// <summary>
    /// The operator-writable coordination and analysis-mute tables in <c>config</c>, the admin role's write surface (mute rules,
    /// alert dismissals, analysis mutes, and the edge-trigger watermarks that ride with alert coordination).
    /// </summary>
    public static readonly IReadOnlyList<string> ConfigTables = new[]
    {
        "config_alert_log",
        "config_edge_trigger_watermarks",
        "config_mute_rules",
        "analysis_muted",
    };

    /// <summary>
    /// The V4-V6 <c>v_*</c> passthrough views, all read-only, moving to <c>collect</c> with their tables. Listed explicitly because
    /// the set is not derivable from the collector catalog (<c>v_collection_log</c> wraps a registry table). Pinned by test against the migration DDL.
    /// </summary>
    public static readonly IReadOnlyList<string> CollectViews = new[]
    {
        "v_wait_stats", "v_query_stats", "v_query_store_stats", "v_cpu_utilization_stats",
        "v_memory_grant_stats", "v_memory_stats", "v_perfmon_stats", "v_session_stats",
        "v_file_io_stats", "v_blocked_process_reports", "v_deadlocks", "v_dmv_blocking_snapshots",
        "v_index_object_stats", "v_database_size_stats", "v_tempdb_stats", "v_query_snapshots",
        "v_database_config", "v_running_jobs", "v_server_config", "v_database_scoped_config",
        "v_trace_flags", "v_collection_log", "v_memory_clerks", "v_memory_pressure_events",
    };

    /// <summary>
    /// The collectors whose <c>v_*</c> views were added after the V8 split (V10 to V13, V47), so they are not in
    /// <see cref="CollectViews"/>. They reference the same collector instances the generators emit, so the set tracks the definitions.
    /// </summary>
    private static readonly IReadOnlyList<ICollectorSchemaInfo> PostV8ViewCollectors = new ICollectorSchemaInfo[]
    {
        LatchStatsCollector.Instance,
        SpinlockStatsCollector.Instance,
        CpuSchedulerStatsCollector.Instance,
        PlanCacheStatsCollector.Instance,
        SessionSummaryStatsCollector.Instance,
        SystemHealthEventsCollector.Instance,
        PvsStatsCollector.Instance,
        QueryStoreHealthCollector.Instance,
    };

    /// <summary>
    /// The views that are not bare passthroughs because they resolve a payload dimension (<see cref="GenerateQueryStatsResolvingView"/>, #1767).
    /// Excluded from <see cref="AllPassthroughViews"/> so the refresh idiom <c>CREATE OR REPLACE VIEW v_x AS SELECT * FROM x</c>
    /// cannot overwrite the COALESCE that resolves the dimension tables. That regression reads as a collection outage (NULL text and
    /// plans). A migration that re-expands this view must re-emit the resolving definition, and a test pins it.
    /// </summary>
    public static readonly IReadOnlyList<string> PayloadResolvingViews = new[] { "v_query_stats" };

    /// <summary>
    /// Every <c>v_*</c> passthrough view in a fully-migrated store, in creation order: <see cref="CollectViews"/>, then
    /// <see cref="PostV8ViewCollectors"/>, minus <see cref="PayloadResolvingViews"/>. <see cref="GenerateV14RefreshViews"/> refreshes
    /// exactly this set, and a test cross-checks it against every <c>CREATE OR REPLACE VIEW</c> in the migrations.
    /// Each entry is <c>v_&lt;table&gt;</c>.
    /// </summary>
    public static readonly IReadOnlyList<string> AllPassthroughViews =
        CollectViews.Concat(PostV8ViewCollectors.Select(c => "v_" + c.TargetTable))
            .Where(v => !PayloadResolvingViews.Contains(v, StringComparer.Ordinal)).ToArray();

    /// <summary>
    /// The V8 schema-split migration body: creates <c>collect</c> and <c>config</c> and moves every existing object out of
    /// <c>public</c> with <c>ALTER ... SET SCHEMA</c>. Generated so a collector added to <see cref="CollectorCatalog"/> moves
    /// automatically. Every move is <c>IF EXISTS</c> as defense in depth.
    ///
    /// <para>It runs on a fresh store (V1 to V7 made plain tables, moved before TimescaleDB converts them) and on an existing one,
    /// where <c>ALTER TABLE &lt;hypertable&gt; SET SCHEMA</c> moves the hypertable and its chunks (validated on TimescaleDB 2.28.1).
    /// <c>ALTER DATABASE ... SET search_path</c> is deliberately outside this transaction (<see cref="PgMigrations"/>): it needs the
    /// live database name, and a least-privilege BYO login that lacks it must not fail the migration.</para>
    /// </summary>
    public static string GenerateV8Move()
    {
        var sb = new StringBuilder();
        sb.Append("/* V8: split public into collect/config (Darling security hardening, #1262).\n");
        sb.Append("   Table NAMES are unchanged; search_path = collect, config, public resolves the bare\n");
        sb.Append("   references every SQL site already uses, so no query is re-qualified. */\n\n");

        /* CURRENT_USER, not a fixed role name: the owner of a bring-your-own store may be named anything (app, postgres), and
           a managed store's owner is darling anyway (#7003). */
        sb.Append("CREATE SCHEMA IF NOT EXISTS ").Append(CollectSchema).Append(" AUTHORIZATION ")
            .Append("CURRENT_USER;\n");
        sb.Append("CREATE SCHEMA IF NOT EXISTS ").Append(ConfigSchema).Append(" AUTHORIZATION ")
            .Append("CURRENT_USER;\n\n");

        sb.Append("/* collect: all collector tables (from the catalog) + registry/metadata + the V4-V6 views */\n");
        foreach (var schema in CollectorCatalog.All)
        {
            AppendSetSchema(sb, "TABLE", schema.TargetTable, CollectSchema);
        }

        foreach (var table in CollectMetadataTables)
        {
            AppendSetSchema(sb, "TABLE", table, CollectSchema);
        }

        foreach (var view in CollectViews)
        {
            AppendSetSchema(sb, "VIEW", view, CollectSchema);
        }

        sb.Append("\n/* config: the operator-writable coordination + analysis-mute tables */\n");
        foreach (var table in ConfigTables)
        {
            AppendSetSchema(sb, "TABLE", table, ConfigSchema);
        }

        return sb.ToString();
    }

    private static void AppendSetSchema(StringBuilder sb, string objectKind, string objectName, string targetSchema)
    {
        sb.Append("ALTER ").Append(objectKind).Append(" IF EXISTS public.").Append(objectName)
            .Append(" SET SCHEMA ").Append(targetSchema).Append(";\n");
    }

    /// <summary>
    /// The full collector-table schema script in catalog order, the body of the first migration. TimescaleDB hypertable conversion
    /// is runtime setup (<see cref="TimescaleSupport"/>), so this script stays valid on plain PostgreSQL.
    /// </summary>
    public static string GenerateFullSchema()
    {
        var sb = new StringBuilder();
        sb.Append("/* Darling collector tables — generated from PerformanceMonitor.Collectors definitions.\n");
        sb.Append("   Column names and types mirror Lite's DuckDB schema (see PgSchemaGenerator remarks). */\n");

        foreach (var schema in CollectorCatalog.All)
        {
            sb.Append('\n').Append(CreateTable(schema)).Append('\n');

            var index = CreateIndex(schema);
            if (index is not null)
            {
                sb.Append(index).Append('\n');
            }
        }

        return sb.ToString();
    }

    /// <summary>
    /// The V10 migration body: the latch_stats and spinlock_stats tables and their <c>v_*</c> views, generated from the collector
    /// definitions. <c>CREATE TABLE IF NOT EXISTS</c> is a no-op on a fresh store. The views are created in <c>collect</c> because V10
    /// runs after V8 and resolves bare names through <c>search_path</c>.
    /// </summary>
    public static string GenerateV10AddLatchSpinlock()
    {
        var sb = new StringBuilder();
        sb.Append("/* V10: latch_stats + spinlock_stats collectors (Dashboard->Darling parity, #1262).\n");
        sb.Append("   Generated from the collector definitions so the tables match the fresh V1 shape. */\n");

        foreach (ICollectorSchemaInfo schema in new ICollectorSchemaInfo[]
        {
            LatchStatsCollector.Instance,
            SpinlockStatsCollector.Instance,
        })
        {
            sb.Append('\n').Append(CreateTable(schema)).Append('\n');

            var index = CreateIndex(schema);
            if (index is not null)
            {
                sb.Append(index).Append('\n');
            }

            sb.Append("CREATE OR REPLACE VIEW v_").Append(schema.TargetTable)
              .Append(" AS SELECT * FROM ").Append(schema.TargetTable).Append(";\n");
        }

        return sb.ToString();
    }

    /// <summary>
    /// The V11 migration body: the cpu_scheduler_stats and plan_cache_stats tables and their <c>v_*</c> views, generated from the
    /// collector definitions. <c>CREATE TABLE IF NOT EXISTS</c> is a no-op on a fresh store. The views are created in <c>collect</c>
    /// because V11 runs after V8. cpu_scheduler_stats is collected only on non-Azure-SQL-DB targets, but the table exists everywhere.
    /// </summary>
    public static string GenerateV11AddCpuSchedulerPlanCache()
    {
        var sb = new StringBuilder();
        sb.Append("/* V11: cpu_scheduler_stats + plan_cache_stats collectors (Dashboard->Darling parity, #1262).\n");
        sb.Append("   Generated from the collector definitions so the tables match the fresh V1 shape. */\n");

        foreach (ICollectorSchemaInfo schema in new ICollectorSchemaInfo[]
        {
            CpuSchedulerStatsCollector.Instance,
            PlanCacheStatsCollector.Instance,
        })
        {
            sb.Append('\n').Append(CreateTable(schema)).Append('\n');

            var index = CreateIndex(schema);
            if (index is not null)
            {
                sb.Append(index).Append('\n');
            }

            sb.Append("CREATE OR REPLACE VIEW v_").Append(schema.TargetTable)
              .Append(" AS SELECT * FROM ").Append(schema.TargetTable).Append(";\n");
        }

        return sb.ToString();
    }

    /// <summary>
    /// The V12 migration body: the session_summary_stats table (server-wide connection-leak and idle signal from
    /// sys.dm_exec_sessions and sys.dm_exec_requests) and its <c>v_*</c> view, generated from the collector definition.
    /// <c>CREATE TABLE IF NOT EXISTS</c> is a no-op on a fresh store. The view is created in <c>collect</c> because V12 runs after V8.
    /// Distinct from the per-application session_stats table (V1).
    /// </summary>
    public static string GenerateV12AddSessionSummary()
    {
        var sb = new StringBuilder();
        sb.Append("/* V12: session_summary_stats collector (Dashboard->Darling connection-leak / idle parity, #1262).\n");
        sb.Append("   Generated from the collector definition so the table matches the fresh V1 shape. */\n");

        foreach (ICollectorSchemaInfo schema in new ICollectorSchemaInfo[]
        {
            SessionSummaryStatsCollector.Instance,
        })
        {
            sb.Append('\n').Append(CreateTable(schema)).Append('\n');

            var index = CreateIndex(schema);
            if (index is not null)
            {
                sb.Append(index).Append('\n');
            }

            sb.Append("CREATE OR REPLACE VIEW v_").Append(schema.TargetTable)
              .Append(" AS SELECT * FROM ").Append(schema.TargetTable).Append(";\n");
        }

        return sb.ToString();
    }

    /// <summary>
    /// The V13 migration body: the system_health_events table (raw <c>system_health</c> Extended Events, one row per event, no
    /// shredding) and its <c>v_*</c> view, generated from the collector definition. <c>CREATE TABLE IF NOT EXISTS</c> is a no-op
    /// on a fresh store. The view is created in <c>collect</c> because V13 runs after V8.
    /// </summary>
    public static string GenerateV13AddSystemHealthEvents()
    {
        var sb = new StringBuilder();
        sb.Append("/* V13: system_health_events collector (Dashboard->Darling health-parser capture parity, #1262).\n");
        sb.Append("   Generated from the collector definition so the table matches the fresh V1 shape. */\n");

        foreach (ICollectorSchemaInfo schema in new ICollectorSchemaInfo[]
        {
            SystemHealthEventsCollector.Instance,
        })
        {
            sb.Append('\n').Append(CreateTable(schema)).Append('\n');

            var index = CreateIndex(schema);
            if (index is not null)
            {
                sb.Append(index).Append('\n');
            }

            sb.Append("CREATE OR REPLACE VIEW v_").Append(schema.TargetTable)
              .Append(" AS SELECT * FROM ").Append(schema.TargetTable).Append(";\n");
        }

        return sb.ToString();
    }

    /// <summary>
    /// The V14 migration body: <c>CREATE OR REPLACE</c> every <c>v_*</c> passthrough view (<see cref="AllPassthroughViews"/>) as
    /// <c>SELECT * FROM</c> its base table. Postgres freezes a view's <c>SELECT *</c> expansion at CREATE time, so an upgraded
    /// store's V4-V6 and V10-V13 views omit columns added later (the V7 plan columns, the V9 inventory columns). A fresh store is
    /// unaffected (PR #1376 found it).
    ///
    /// <para>Safe because every view is a bare passthrough and every later change was <c>ADD COLUMN</c>, which Postgres appends:
    /// the one alteration <c>CREATE OR REPLACE VIEW</c> permits. It runs after V8, so bare names resolve through
    /// <c>search_path</c> to the <c>collect</c> objects. Re-running installs the identical definition.</para>
    /// </summary>
    public static string GenerateV14RefreshViews()
    {
        var sb = new StringBuilder();
        sb.Append("/* V14: refresh every v_* passthrough view's pinned SELECT * column list (#1262).\n");
        sb.Append("   Postgres freezes SELECT * at CREATE, so an upgraded store's views omit columns\n");
        sb.Append("   ADDed later (V7 plan columns, V9 inventory); CREATE OR REPLACE re-expands them.\n");
        sb.Append("   Append-only ADD COLUMNs => the refresh only adds columns at the end (always legal). */\n\n");

        foreach (var view in AllPassthroughViews)
        {
            /* Every view is v_<table>; the base table is the name minus the "v_" prefix. */
            var table = view.Substring("v_".Length);
            sb.Append("CREATE OR REPLACE VIEW ").Append(view)
              .Append(" AS SELECT * FROM ").Append(table).Append(";\n");
        }

        return sb.ToString();
    }

    /// <summary>The alias of <c>collect.plan_content</c> in the view's routed plan read (<see cref="PayloadDimensions.RoutedPlanContentJoins"/>).</summary>
    private const string RoutedContentAlias = "qpc";

    private static bool IsPlanDimension(string dimTable)
        => string.Equals(dimTable, PayloadDimensions.QueryPlanDimTable, StringComparison.Ordinal);

    private static string AliasFor(string dimTable)
        => dimTable switch
        {
            PayloadDimensions.QueryTextDimTable => "qtd",
            PayloadDimensions.QueryPlanDimTable => "qpd",
            _ => throw new ArgumentOutOfRangeException(nameof(dimTable), dimTable, "No alias for dimension table"),
        };

    /// <summary>
    /// The V38 migration body, the #1767 payload dimensions: the two dimension tables, the digest columns appended to the two fact
    /// tables, and the rebuilt <c>v_query_stats</c>. The digest columns are nullable, so the migration is metadata-only (a rewrite of a
    /// large payload was the trap rejected in #1759).
    ///
    /// <para>The digest columns are not in the collector definitions' PayloadColumns: they are a Darling storage concern and Lite
    /// shares those definitions. So a fresh V1 store does not already have them and this ADD COLUMN is the only thing that creates
    /// them. The binary COPY names its columns, so physical order does not matter.</para>
    /// </summary>
    public static string GenerateV38PayloadDimensions()
    {
        var sb = new StringBuilder();
        sb.Append("/* V38: hash-keyed dimension tables for query_stats / procedure_stats payloads (#1767).\n");
        sb.Append("   query_text/query_plan_xml stored inline per row were 94% of a 250 GB field store;\n");
        sb.Append("   a measured 1-hour window held 3,166 MB of payload across 23 MB of distinct content.\n");
        sb.Append("   ZERO-REWRITE: the inline columns stay, new rows leave them NULL, readers coalesce,\n");
        sb.Append("   and raw retention ages the inline copies out on its own. */\n\n");

        foreach (var dimTable in PayloadDimensions.DimTables)
        {
            sb.Append(PayloadDimensions.CreateDimTable(dimTable)).Append("\n\n");
        }

        foreach (var dimension in PayloadDimensions.All)
        {
            sb.Append("ALTER TABLE ").Append(dimension.TargetTable)
              .Append(" ADD COLUMN IF NOT EXISTS ").Append(dimension.DigestColumn).Append(" bytea;\n");
        }

        sb.Append(GenerateQueryStatsPayloadColumnPreAdds());

        /* #2069, same reasoning as the payload-column pre-adds above: the generated view now
           references the plan dim's compressed-content column, whose ALTER migration sits at V54 —
           pre-add it here so a store upgrading from <38 survives the ladder in order. */
        sb.Append("ALTER TABLE ").Append(PayloadDimensions.CompressedContentDimTable)
          .Append(" ADD COLUMN IF NOT EXISTS ").Append(PayloadDimensions.CompressedContentColumn).Append(" bytea;\n");

        sb.Append('\n').Append(GenerateQueryStatsResolvingView());
        return sb.ToString();
    }

    /// <summary>
    /// Every <c>query_stats</c> payload column as an idempotent <c>ADD COLUMN IF NOT EXISTS</c>, which must precede
    /// <see cref="GenerateQueryStatsResolvingView"/> in EVERY rung that re-emits it.
    ///
    /// <para>The view is generated from the CURRENT collector definition, so a rung that re-emits it names payload columns whose own
    /// ALTER sits later in the ladder. A store old enough to replay that rung fails with 42703 at service start (V51 and V54 hit it on
    /// <c>f.query_plan_xml_bytes</c>). <c>MigrationLadderPins</c> pins the replay. Generating column by column with
    /// <see cref="TypeFor"/> covers every future payload column.</para>
    /// </summary>
    public static string GenerateQueryStatsPayloadColumnPreAdds()
    {
        var schema = QueryStatsCollector.Instance;
        var sb = new StringBuilder();

        sb.Append("/* Pre-adds for the payload-resolving view below: it names every payload column the\n");
        sb.Append("   collector has today, and a store replaying this rung may predate the ALTER that adds\n");
        sb.Append("   one of them. Idempotent, so this is a no-op wherever they already exist. */\n");

        foreach (var column in schema.PayloadColumns)
        {
            sb.Append("ALTER TABLE ").Append(schema.TargetTable)
              .Append(" ADD COLUMN IF NOT EXISTS ").Append(column.Name)
              .Append(' ').Append(TypeFor(column)).Append(";\n");
        }

        return sb.ToString();
    }

    /// <summary>
    /// <c>v_query_stats</c>, rebuilt to RESOLVE each row's payload: the inline column when the row predates #1767, the dimension
    /// row when it does not.
    ///
    /// <para>This is the one <c>v_*</c> view that is not a bare passthrough. Resolving here fixes six readers at one site, and a
    /// future reader that selects the raw column would otherwise get NULL for every new row without an error.</para>
    ///
    /// <para>The column list is generated from the collector definition so it cannot go stale (the failure V14 exists to fix).
    /// The two digest columns are appended last, keeping this a legal <c>CREATE OR REPLACE</c> over the previous <c>SELECT *</c>.</para>
    ///
    /// <para>There is no <c>v_procedure_stats</c> (pinned by test), so procedure_stats' two plan readers resolve the dimension inline.</para>
    /// </summary>
    public static string GenerateQueryStatsResolvingView(bool routedPlanContent = false)
    {
        var schema = QueryStatsCollector.Instance;
        var dimensions = PayloadDimensions.ForTable(schema.TargetTable);
        var byColumn = dimensions.ToDictionary(d => d.PayloadColumn, StringComparer.Ordinal);
        /* char, not string: a one-character StringBuilder.Append(string) is a CA1834 warning, and the
           repo builds warnings-as-errors. */
        const char Fact = 'f';

        var sb = new StringBuilder();
        sb.Append("/* v_query_stats resolves each row's payload: the inline column for rows written before\n");
        sb.Append("   the dimension tables existed, the dimension row for every row written since (#1767).\n");
        sb.Append("   Column list generated from the collector definition so it can never go stale. */\n");
        sb.Append("CREATE OR REPLACE VIEW v_").Append(schema.TargetTable).Append(" AS\nSELECT\n");

        var columns = new List<string>();

        if (schema.IncludesCollectionId)
        {
            columns.Add($"    {Fact}.{schema.PrefixIdColumnName}");
        }

        columns.Add($"    {Fact}.{schema.PrefixTimeColumnName}");
        columns.Add($"    {Fact}.server_id");
        columns.Add($"    {Fact}.server_name");

        foreach (var column in schema.PayloadColumns)
        {
            if (!byColumn.TryGetValue(column.Name, out var dimension))
            {
                columns.Add($"    {Fact}.{column.Name}");
            }
            else if (routedPlanContent && IsPlanDimension(dimension.DimTable))
            {
                columns.Add($"    COALESCE({Fact}.{column.Name}, {RoutedContentAlias}.{column.Name}, {AliasFor(dimension.DimTable)}.{column.Name}) AS {column.Name}");
            }
            else
            {
                columns.Add($"    COALESCE({Fact}.{column.Name}, {AliasFor(dimension.DimTable)}.{column.Name}) AS {column.Name}");
            }
        }

        /* Appended last: additions at the end are the only alteration CREATE OR REPLACE VIEW permits. */
        foreach (var dimension in dimensions)
        {
            columns.Add($"    {Fact}.{dimension.DigestColumn}");
        }

        /* #2069, after the digests (still a legal append-at-end): the gzip-compressed plan content.
           New rows carry bytes here and NULL query_plan_xml; readers take gz-else-text and inflate
           in C# — PostgreSQL cannot gunzip in SQL, so the view exposes the bytes rather than
           pretending to resolve them. */
        columns.Add(routedPlanContent
            ? $"    COALESCE({RoutedContentAlias}.{PayloadDimensions.CompressedContentColumn}, {AliasFor(PayloadDimensions.CompressedContentDimTable)}.{PayloadDimensions.CompressedContentColumn}) AS {PayloadDimensions.CompressedContentColumn}"
            : $"    {AliasFor(PayloadDimensions.CompressedContentDimTable)}.{PayloadDimensions.CompressedContentColumn}");

        sb.Append(string.Join(",\n", columns)).Append('\n');
        sb.Append("FROM ").Append(schema.TargetTable).Append(" AS ").Append(Fact).Append('\n');

        foreach (var dimension in dimensions)
        {
            var alias = AliasFor(dimension.DimTable);

            /* #11516: with the routed read the plan content joins as the stamp, the routed content on (digest, the stamp's day) and the legacy
               table on digest while the stamp names no day (PayloadDimensions.RoutedPlanContentJoins). All three are plain left joins on a unique
               key, which the planner removes for a reader that selects no plan column, and the column list above takes the content from the
               side the stamp names, so the view keeps its columns and their types. A lateral join is never removed. */
            if (routedPlanContent && IsPlanDimension(dimension.DimTable))
            {
                sb.Append(PayloadDimensions.RoutedPlanContentJoins("qps", $"{Fact}.{dimension.DigestColumn}", RoutedContentAlias, alias)).Append('\n');
                continue;
            }

            sb.Append("LEFT JOIN ").Append(dimension.DimTable).Append(" AS ").Append(alias)
              .Append(" ON ").Append(alias).Append('.').Append(PayloadDimensions.DigestColumn)
              .Append(" = ").Append(Fact).Append('.').Append(dimension.DigestColumn).Append('\n');
        }

        sb.Append(";\n");
        return sb.ToString();
    }
}
