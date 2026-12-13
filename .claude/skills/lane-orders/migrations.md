## Store migrations

Only a lane pre-approved by name may add one. Take the next free version number when you push, and renumber if dev moved. A version bump also obliges:
- the sentinel in `ViewerDataService.StoreSchemaProbeSql`, plus its `MapProbedSchemaVersion` arm;
- the `GetBoolean` list in `GetStoreSchemaVersionAsync`, plus `ViewerSchemaVersionGateTests`;
- the entry for the new version at the end of `RungRewindArtifacts.Ladder` in `Darling/Darling.Tests/RungRewindArtifacts.cs`: its version, its probe parameter and its drop SQL. `MigrationProbeLadderTests` fails in CI without it. The drop SQL may be null when no live test rewinds a store below the new version through `DropSentinelsAboveAsync`, because that helper skips a rung with no drop SQL.
- no rung test class needs an edit for a new rung: `MigrationLadderPins` is the one place that says which rung is the top (`Scripts[^1]` equals `StorageVersion.SchemaVersion`). A rung's own class asserts only its name at its version, its SQL and its probe ordinal;
- a rung that changes how an older build reads or writes existing data: its line in the "Rolling back to an older build" list in `docs/darling/admin.md`, in the same PR, saying what the older build reads differently and what to do before rolling back past it. A rung that changes a table's kind (plain to partitioned) breaks some statements an older build still runs on it, for example an `INSERT ... RETURNING` of a system column, or an `ALTER TABLE ... SET` of storage parameters on the partitioned parent, so check every statement the older build runs on that table.

Never edit an existing migration.
