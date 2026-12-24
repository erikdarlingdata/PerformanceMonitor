## Darling touch points

Find your change kind, edit every file it names, grep the test names to see what pins them, and run the "First run" classes before the first full gate. Names come from #12058 to #12064, so grep a name before you trust it. Run a class as in `build-and-test.md`: build and run in one build machine call with `-class "*Name*"`. A change under `PerformanceMonitor.Collectors` also moves row shapes that Lite.Tests pin, so run the Lite Guard stage before the first push.

### 1. Columns on an existing PostgreSQL collector (#12059, #12062)
- `PerformanceMonitor.Collectors/Pg<Name>Collector.cs`: the SELECT, `PayloadColumns`, the `Row` record, `ReadAsync`. Append after the last column. A column an old server lacks is a typed NULL, never zero, gated by a `PgVersionSql` flag or `BuildQueryText(major)`.
- Storage: a new `Pg<Name>.cs` (`Version`, `SentinelColumn`, `MigrationSql`), a `Migration` in `PgMigrations.Ladder.cs` (its SQL const goes in a `PgMigrations.RungSql*.cs` file), `StorageVersion.SchemaVersion`. Nullable, no default, no backfill. If the table has a V64 CREATE, add the columns there too. Version obligations are in section 3.
- `DarlingPg<Name>Reader.cs`: difference a cumulative column per interval and clamp with a `CASE`, because `GREATEST` turns NULL into zero.
- The MCP tool (section 5), a trend read if one exists (`TrendBuckets` in `PerformanceMonitor.Common/Mcp`), and the rollup (section 4).
- A column on a table with an hourly rollup needs its rollup spec entry in `Exporter/PerformanceMonitor.Exporter/RollupSql.cs` or a dropped-on-purpose line in `DroppedStoreColumns`; the Exporter's `StoreColumnCoverageTests` fails on a column that has neither (#12117).
- Pins: Lite.Tests `Pg<Name>CollectorDefinitionTests` (column count, ordinals, `Row` constructor calls), `PgStatementStatsDeltaSkipTests`, `PgStatementStatsFlavorTests`, `ServerEpochTests` (fake rows of a fixed width). Darling.Tests `PgSchemaGeneratorTests`, `PgNumbackendsAndSampledMsRungTests` (`PayloadColumns` indexes), `DarlingPg<Name>ReaderTests` (`ClampCountMatchesTheDifferencedColumnCount`), `PgStatementStatsRowCoherentResetTests`, `TrendPayloadBudgetLiveTests`.
- Old targets: each new column read is gated by server or extension version and stores NULL below it. Run `PgCollectorsOnOldTargetsLiveTests` and `PgOldVersionReadPathLiveTests` (both need the rig).
- Fixed-width fakes: `PgMidReadFaultBaselineRollbackTests` (shared fake result set) and `DeltaFamilyIntervalCompletionRungTests` (later-columns list) carry one entry per payload column.
- Viewer: every field a shared reader returns reaches a Viewer column or a `FoldedFields` entry with a reason (`ViewerPostgresTabsTests`).
- First run: Lite.Tests `*CollectorDefinitionTests*` and `*PgStatementStats*`, then `PgSchemaGeneratorTests`, `PgCollectorsOnOldTargetsLiveTests`, `ViewerPostgresTabsTests`.

### 2. A new PostgreSQL collector and table (#12063)
- Copy from: a PR that added a collector, table, MCP read, alert and fact together is the fastest template. The current example is PR #12107 (WAL archiving and disk use), merged as `3bd3ddb505`. List its changed files with `git diff --stat 3bd3ddb505^1 3bd3ddb505` and copy their shapes instead of exploring.
- Choose a plain table or a hypertable before you build, and name the choice in the PR body. Take a plain table with a `(server_id, collection_time)` index unless each run writes many rows per server. The compression band holds three hypertables a minute (`CompressionPhaseBandMinutes`), so the hypertable that takes `HypertableCount` past a multiple of three makes the band a minute wider and moves the whole refresh schedule. Never re-lay that schedule to fit a new table: make the table plain, or ask whoever gave you the work. `PgCronJobRunsCollector` is the plain example.
- Collectors project: the new `Pg<Name>Collector` (`StaysPlainTable => true` for a plain table, `IsDarlingOnly => true` when Lite has none), then `CollectorCatalog.All`, `CollectorScheduleDefaults` (minutes and retention days), `CollectorEngineCapability` (the source named in the empty-read text).
- `Darling.Service/DarlingWorker.Targets.cs`: the `RunAsync` dispatch entry.
- Storage: `Pg<Name>Table.cs` (`Version`, `TableName`, `MigrationSql` equal to what `PgSchemaGenerator` emits), the `Migration`, `StorageVersion`.
- `ViewerPostgresTabs.cs`: place the table name, even for a panel the WPF Viewer does not draw.
- Docs: `docs/darling/postgresql-targets.md` and `docs/darling/mcp-tool-tables.md`.
- Pins: `PgSchemaGeneratorTests` (catalog count, hypertable count, the `(version, collector)` list), `PgLogEventMetricsTests` (PostgreSQL collector count), `DailyCollectorDetachTests` (daily names), `AttentionPlainTableTests`, `JobCountWithinWorkerSizingTests`, `CollectorEngineCapabilityMovingGateTests`, `CollectorEngineCapabilitySweepDimensionTests`, `DarlingMcpToolTablesDocTests`.
- `CollectorEngineCapability`: a collector gated on an engine property (for example `IsAwsRds`) needs the capability sweep to vary that property, or the sweep pins fail.
- A PostgreSQL collector that runs only on an AWS RDS or Aurora endpoint gates on `CollectorEngineCapability.NeedsAwsRdsEndpoint`, because `servers.is_aws_rds` is a SQL Server fact and is NULL for every PostgreSQL target. Run `RdsControlPlaneRoleFailureTests` and `CollectorReadinessPostgresGateLiveTests`.
- `RungRewindArtifacts` (`Darling/Darling.Tests/RungRewindArtifacts.cs`): list the new table there with the migration rung.
- Ship the MCP read (section 5) in the same push as the collector. `ServerPageTabsTests` is a Guard test that fails for a collector with no served read.
- `docs/darling/store-tables.csv`: one row for the new table (`StoreTableInventoryLiveTests`).
- Viewer loaders name the collector through `PgCollectorIsGatedOff` or `PanelNote`, so its panel explains its own empty state (`ViewerPostgresTabsTests`).
- `DarlingCliCommandsTests` (`FormatProbeLine_*`) lists the collectors each engine applies.
- A read the collector runs stays inside its family's deadline and stops on cancel (`PgTargetStageBudgetLiveTests`).
- Old majors: the collector works on every major that `PgCollectorsOnOldTargetsLiveTests` runs, down to 10. Gate newer functions and columns on the server version.
- Its alert metric needs a notification route (`NotificationRoutingTests`, section 8).
- First run: `PgSchemaGeneratorTests`, `DailyCollectorDetachTests`, `PgLogEventMetricsTests`, `StoreTableInventoryLiveTests`, `DarlingCliCommandsTests`, `PgCollectorsOnOldTargetsLiveTests`.

### 3. A store migration rung
Only a pre-approved lane adds one. The version bump obligations are in `migrations.md` and are not repeated here. `ViewerDataServiceTests` also holds one `AllTrueExcept(map, "has...")` assertion per rung.
- A rung with no backfill moves no data. A rung that updates rows joins the declared set in `MigrationDataMovingRungCensusPins`, which sets the migration lock wait.
- First run: `MigrationLadderPins`, `MigrationProbeLadderTests`, `ViewerSchemaVersionGateTests`, `ViewerDataServiceTests`.

### 4. An hourly rollup (#12062)
- `Exporter/PerformanceMonitor.Exporter/RollupSql.cs`: put each new column in a rule of its spec. A cumulative counter is `Counter`, a level is `Gauge`, a standard deviation or any figure that does not add is `Last`. A column left out on purpose goes in `StoreColumnCoverageTests.DroppedStoreColumns` with a reason.
- `Exporter/PerformanceMonitor.Exporter.Tests/Fixtures/RollupGrains/postgres-tables.sql`: the raw table gains the same columns.
- A table with no spec gets none unless the brief says so (#12059 added no rollup).
- Pins: `RollupSqlTests` (`A_late_added_store_column_is_a_column_of_its_rollups_output` takes one `InlineData` per late column, `Every_spec_executes_against_an_empty_raw_table_from_the_dump_ddl`), `StoreColumnCoverageTests` (needs the container), `HourlyRollupExporterTests`.
- A change to how `Counter` steps read NULL keeps the window-start bridge of a never-NULL counter unchanged (`HourlyRollupExporterTests`).
- First run: Exporter.Tests `RollupSqlTests`.

### 5. A new or extended MCP read (#12059, #12063)
- `Darling.Service/Mcp/DarlingMcp<Family>Tools.cs`: `[McpServerToolType]` on a new class and `[McpServerTool(Name = ...), Description(...)]` on the method.
- The Description reads `<head> <<GUIDE>> <reading guide>`. The served head plus the 31 character pointer stays at or under 620 characters (`McpToolGuideTests`), and under 1,000 in `McpToolsListBudgetTests`. The guide stays under `McpToolGuide.MaxGuideCharacters`. Column meanings, the NULL rule and the remedy go in the guide, not the head.
- Payload budget: `McpResponseBudget.DefaultBytes` is 32 KB. A read that adds fields per row or point lowers its cap, as `TrendBuckets.PgDatabaseMaxPoints` did in #12059. `TrendPayloadBudgetLiveTests` holds the widest answer under 320 KB.
- Tool counts come from `DarlingMcpInstructions.RegisteredToolNames()`, so no number is edited. `DarlingMcpInstructionsBudgetTests` caps the instruction text length.
- A new tool: a row in `DarlingMcpServedToolsPerPolicyTests` (`name 11111 FanOut server_name`), a row in `docs/darling/mcp-tool-tables.md`, and a `ServerPageTabsTests` entry (tool to collector table) for a server page read. A new guide family adds `McpToolGuideHeads.<Family>.cs`. An extended tool adds its phrase to the existing one (`McpToolGuideHeads.PgA.cs`).
- `DarlingPgReadSqlParsesLiveTests` is a census over every `DarlingPg*Reader` type. A new reader must declare the SQL statements it runs, or the census fails.
- C# cannot splice a `const int` into a `const string` with interpolation. Use a `static readonly string`, or write the number into the literal.
- Window contract: a windowed read reports `window_truncated` (`McpWindowMatrixLiveTests`) and its two halves count each row once (`McpEveryReadWindowPartitionLiveTests`). A read that is not windowed goes in `ExemptTools` with the reason.
- Core profile: a new tool in the core profile updates `DarlingCoreToolProfileTests.ClosureIsPinned`.
- Numbers are rounded to 6 decimals or fewer where the reply is built (`McpEveryReadFloatNoiseLiveTests`).
- `oldest_returned_*` and `newest_returned_*` go through the shared formatter, with the Z (`EffectiveStartUtcTests`).
- A trend read answers inside its deadline when the planner's row estimates are stale (`TrendStaleStatsLiveTests`).
- Front door instruction text stays under its budget (`DarlingFrontDoorFanOutBudgetTests`).
- First run: `McpToolGuideTests`, `McpToolsListBudgetTests`, `DarlingMcpServedToolsPerPolicyTests`, `DarlingMcpInstructionsBudgetTests`, `DarlingMcpToolTablesDocTests`, `McpWindowMatrixLiveTests`, `McpEveryReadFloatNoiseLiveTests`, `EffectiveStartUtcTests`.

### 6. An analysis fact and finding (#12062)
Copy the eviction fact: grep `ConfigStatStatementsEviction` and `EvictionFinding` and add your own beside each hit.
- `PerformanceMonitor.Analysis`: `<Name>Finding.cs`, `PgTargetFactKeys` (const, setting name switch, `ConfigAdvisoryRoots`), `PgTargetScorer.Config.cs`, `PgTargetAdvice.Config.cs`.
- `Darling.Analysis`: `PgTarget<Name>Read.cs` and its `Named(Read...)` entry in `PgTargetFactCollector`. A read of a collect table takes a lower bound on `collection_time` (`PgTargetConfigSnapshotBoundTests`).
- `Darling.Service/Mcp`: `PgConfigAuditRows.cs` and `PgConfigAuditText.cs` (in `Darling.Analysis`), `PgTargetToolRecommendations.cs` (tools that exist), the value display in `DarlingMcpTools.cs`.
- Pins: `PgConfigAuditTextTests` (add a `Case` with a healthy and a fired fact), `AnalysisTextPunctuationTests`, `PgTargetConfigSnapshotBoundTests`. Model your own tests on `PgStatementsEvictionFindingTests`.
- A key that starts `CONFIG_PG_` also appears as a setting row in `audit_config`. A fact that is not a setting takes a `PG_` key on its source.
- `ConfigAdvisoryRoots` has a census that allows only convention and posture keys. Score a new advisory above the 0.5 line instead of listing it there.
- A new fact source moves the pinned source counts. Grep the tests for the source count before the first build.
- `PgTargetMcpSurfaceTests` allows only `get_pg_*` or `get_analysis_*` tools in a PostgreSQL recommendation.
- First run: `PgConfigAuditTextTests`, `AnalysisTextPunctuationTests`, your finding class.

### 7. Web and Viewer panels (#12063)
- The text and layout rules for every screen are in `CONTRIBUTING.md`, "Screen Text and Layout" (#12805).
- `Darling.Service`: `DarlingWebEndpoints.WebReads.cs` (dispatch lambda), `DarlingWebEndpoints.ServerScope.cs` (the `/api/read/<tool>` route), `DarlingWebEndpoints.Views.cs` (Custom Views catalog), `WebReadReach.cs`.
- Storage: `CustomViewValidation.cs` and `CustomViewValidation.ReadParams.cs` (`DarlingCustomViewsTests`, `ReadToolRegistrationTests`).
- `wwwroot/js/pages`: the panel in `server-tabs.js`, its columns in `server-tabs/pg-activity.js`, the read name in `server-tab-reach.js`. `ServerPageTabsTests` checks each named read exists.
- WPF Viewer: `ViewerPostgresTabs.cs`, the XAML panel and load path if drawn (`ViewerPostgresTabsTests`), the reader in `ViewerDataService*.cs`.
- First run: `ServerPageTabsTests`, `WebReadReachTests`, `DarlingCustomViewsTests`.

### 8. A PostgreSQL alert (#12063)
- Mirror Replication Slot Retention in `PostgresAlertEvaluator`. Give the new check's read its own helper, so a failed read does not stop the other PostgreSQL alerts.
- Touch the read adapter interface and its implementation, `Tier0NewestSample`, `AlertFamily`, `InvestigationFamily`, the `DarlingTriageEndpoint` sections, and the docs row in `docs/darling/alerts-and-notifications.md`.
- Each read that a triage section uses needs an entry in `read-fields.js`. `AlertNotebookTableCatalogTests` is a Guard test that fails without it.
- `NotificationRoutingTests` holds the delivered-metric list.
- The read-failure pin wants a clock line directly above each counted `try`.
- First run: `AlertNotebookTableCatalogTests`, `NotificationRoutingTests`, your alert class.
