/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The keys of the monitor's own Query Store statements (#6750 part 3): one row per <c>(server_id, database_name, query_id)</c>
/// whose text in <c>collect.query_store_text</c> carries <see cref="QueryStoreSelfStatement.Marker"/>.
///
/// <para>The regressions read hides the monitor's own statement before its rank and cap. Testing the marker against the stored
/// text there is one primary-key probe of the TOAST-heavy text table per row (about 1.95 s cold at 168 hours on a large store).
/// The text writer records the marker test once, here, and the read probes this table's primary key instead.</para>
///
/// <para><b>Writers.</b> Two row triggers on <c>collect.query_store_text</c> (<see cref="TriggerSql"/>) keep it current for every
/// writer, including an older build after a rollback (<c>docs/darling/admin.md</c>, "Rolling back to an older build"). The update
/// trigger fires only when an update names <c>query_sql_text</c> and the text changed, so the liveness touch never fires it.
/// <see cref="BackfillSql"/> records the keys of text stored before the rung. Retention deletes keys whose text row is gone
/// (<see cref="PruneSql"/>) because the triggers have no DELETE arm.</para>
///
/// <para><b>The gate.</b> A read before the backfill finishes would list the monitor's statement (#6654). The read uses this table
/// only when <see cref="StateTableName"/> holds its row (<see cref="ReadyAsync"/>, inside the read's own snapshot) and keeps the
/// text probe until then. The gate read answers closed on a store without the state table.</para>
///
/// <para>A plain table, never a hypertable: about 2% of the text rows.</para>
/// </summary>
public static class QueryStoreSelfKeys
{
    public const string TableName = "collect.query_store_self_keys";

    /// <summary>The one-row record that the backfill has run (<c>backfilled_at</c>, naive UTC).</summary>
    public const string StateTableName = "collect.query_store_self_keys_state";

    /// <summary>The tables of the rung (V219). Both are new and empty, so they move no data.</summary>
    public const string CreateSql = @"
CREATE TABLE IF NOT EXISTS collect.query_store_self_keys (
    server_id integer NOT NULL,
    database_name text NOT NULL,
    query_id bigint NOT NULL,
    PRIMARY KEY (server_id, database_name, query_id)
);

CREATE TABLE IF NOT EXISTS collect.query_store_self_keys_state (
    id integer NOT NULL PRIMARY KEY CHECK (id = 1),
    backfilled_at timestamp NOT NULL
);";

    /// <summary>The trigger function's name, schema-qualified.</summary>
    public const string TrackFunctionName = "collect.query_store_self_keys_track";

    /// <summary>The insert trigger on <c>collect.query_store_text</c>.</summary>
    public const string InsertTriggerName = "trg_query_store_self_keys_ins";

    /// <summary>The update trigger on <c>collect.query_store_text</c>.</summary>
    public const string UpdateTriggerName = "trg_query_store_self_keys_upd";

    /// <summary>
    /// The triggers of the rung (V219) that keep the key table current for every writer of text (see the class summary). The marker
    /// test is <see cref="IsSelf"/>, so the keys and the text probe they replace are one definition.
    ///
    /// <para><c>AFTER INSERT ... WHEN</c> the new text carries the marker. <c>AFTER UPDATE OF query_sql_text ... WHEN</c> the text
    /// changed: <c>UPDATE OF</c> keeps it off the liveness touch, which is the text table's busiest write. An
    /// <c>ON CONFLICT DO UPDATE</c> fires the update trigger for updated rows and the insert trigger for inserted rows, so each
    /// landed row is tested once.</para>
    ///
    /// <para>Idempotent. <c>CREATE TRIGGER</c> takes a SHARE ROW EXCLUSIVE lock on the text table, so the rung sets V173's lock
    /// timeout.</para>
    /// </summary>
    public static readonly string TriggerSql = BuildTriggerSql(IsSelf);

    /// <summary>
    /// V219's trigger as it shipped: the marker test alone. V219 keeps running this text, so a migration that already ran is never
    /// edited (V248 replaces the function with <see cref="TriggerSql"/>, which also recognizes the old statements, #7730).
    /// </summary>
    public static readonly string MarkerOnlyTriggerSql = BuildTriggerSql(QueryStoreSelfStatement.SelfOfText);

    /// <summary>
    /// V248 (#7730): reopens the backfill by deleting the state row, so <see cref="ReadyAsync"/> answers false until
    /// <see cref="RunDelayedAsync"/> has run <see cref="BackfillAsync"/> again. The reads use the text probe meanwhile. The delete
    /// touches one row and scans no text, so it stays inside the migration.
    /// </summary>
    public const string ReopenBackfillSql = "DELETE FROM collect.query_store_self_keys_state;";

    private static string BuildTriggerSql(Func<string, string> isSelf) => @"
CREATE OR REPLACE FUNCTION " + TrackFunctionName + @"() RETURNS trigger
LANGUAGE plpgsql AS $f$
BEGIN
    IF " + isSelf("NEW.query_sql_text") + @" THEN
        INSERT INTO collect.query_store_self_keys (server_id, database_name, query_id)
        VALUES (NEW.server_id, NEW.database_name, NEW.query_id)
        ON CONFLICT (server_id, database_name, query_id) DO NOTHING;
    ELSE
        DELETE FROM collect.query_store_self_keys AS k
        WHERE k.server_id = NEW.server_id AND k.database_name = NEW.database_name AND k.query_id = NEW.query_id;
    END IF;
    RETURN NULL;
END
$f$;

DROP TRIGGER IF EXISTS " + InsertTriggerName + @" ON collect.query_store_text;
CREATE TRIGGER " + InsertTriggerName + @"
    AFTER INSERT ON collect.query_store_text
    FOR EACH ROW
    WHEN (" + isSelf("NEW.query_sql_text") + @")
    EXECUTE FUNCTION " + TrackFunctionName + @"();

DROP TRIGGER IF EXISTS " + UpdateTriggerName + @" ON collect.query_store_text;
CREATE TRIGGER " + UpdateTriggerName + @"
    AFTER UPDATE OF query_sql_text ON collect.query_store_text
    FOR EACH ROW
    WHEN (OLD.query_sql_text IS DISTINCT FROM NEW.query_sql_text)
    EXECUTE FUNCTION " + TrackFunctionName + @"();";

    /// <summary>The test over a text expression, true for the monitor's own statement: the marker, or one of the old statements the
    /// monitor sent before #7463 (<see cref="QueryStoreSelfStatement.SelfOrOldOfText"/>, #7730). The key triggers and the backfill use
    /// it, so the keys record both, and one definition feeds both.</summary>
    internal static string IsSelf(string textExpression) => QueryStoreSelfStatement.SelfOrOldOfText(textExpression);

    /// <summary>
    /// Records the keys of every stored text that carries the marker. One sequential scan of the text table (it reads the
    /// TOAST), so it runs in the background after start, never in the startup transaction. Idempotent. <see cref="StampSql"/>
    /// follows it in the same transaction, so a read never sees the gate open over a half-filled table.
    ///
    /// <para>The marker test is the <c>MATERIALIZED</c> CTE <c>m</c> so the filter runs before the sort (#6750 part 3). With the
    /// <c>ORDER BY</c> on the same <c>SELECT</c> the planner walked the primary key and read the heap and TOAST at random (452.9 s
    /// cold on a large store against 157.8 s). The sort stays so the insert goes in key order. <c>INSERT ... SELECT</c> gets no
    /// parallel plan.</para>
    ///
    /// <para>That timing is for the marker-only test. #7730 added the old-statement test (<see cref="IsSelf"/>), and its timing has
    /// not been taken.</para>
    /// </summary>
    public static readonly string BackfillSql = @"
WITH m AS MATERIALIZED (
    SELECT t.server_id, t.database_name, t.query_id
    FROM collect.query_store_text AS t
    WHERE " + IsSelf("t.query_sql_text") + @"
)
INSERT INTO collect.query_store_self_keys (server_id, database_name, query_id)
SELECT m.server_id, m.database_name, m.query_id
FROM m
ORDER BY m.server_id, m.database_name, m.query_id
ON CONFLICT (server_id, database_name, query_id) DO NOTHING";

    /// <summary>The backfill's stamp, the gate's state row. Written after <see cref="BackfillSql"/> in the same transaction.</summary>
    public const string StampSql = @"
INSERT INTO collect.query_store_self_keys_state (id, backfilled_at)
VALUES (1, now() AT TIME ZONE 'UTC')
ON CONFLICT (id) DO NOTHING";

    /// <summary>Whether the state table exists: the gate's first statement (<see cref="ReadyAsync"/>).</summary>
    public const string StateTableExistsSql = "SELECT to_regclass('" + StateTableName + "') IS NOT NULL";

    /// <summary>Whether the backfill has run: the read's gate, read only once <see cref="StateTableExistsSql"/> said the table is there.</summary>
    public const string ReadySql = "SELECT EXISTS (SELECT 1 FROM " + StateTableName + ")";

    /// <summary>Deletes the keys whose text row is gone (retention pruned it), as one anti-join against the text table's primary
    /// key. It runs with the text prune. <c>$1</c> is the retention pass's cutoff, which every purge statement is bound with. The
    /// test does not need it, and it is named only so the bind matches the statement.</summary>
    public const string PruneSql = @"
DELETE FROM collect.query_store_self_keys AS k
WHERE $1::timestamp IS NOT NULL
AND   NOT EXISTS (
    SELECT 1 FROM collect.query_store_text AS t
    WHERE t.server_id = k.server_id AND t.database_name = k.database_name AND t.query_id = k.query_id)";

    /// <summary>The backfill's own deadline: a sequential scan of a text table that can hold several GB of TOAST.</summary>
    public const int BackfillTimeoutSeconds = 3600;

    /// <summary>
    /// The gate, read on the read's own connection and transaction so it and the read are one snapshot.
    ///
    /// <para>It first asks whether the state table exists, as its own statement, and answers closed when it does not, with the
    /// transaction still usable. The MCP host answers while the migration ladder is still running
    /// (<c>DarlingMcpHostService</c> does not wait for it), and the Viewer's connect gate fails open, so a read can meet a store
    /// without the table.</para>
    /// </summary>
    public static async Task<bool> ReadyAsync(NpgsqlConnection connection, NpgsqlTransaction? transaction, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using (var exists = new NpgsqlCommand(StateTableExistsSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds })
        {
            if (await exists.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not true)
            {
                return false;
            }
        }

        await using var command = new NpgsqlCommand(ReadySql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
        return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true;
    }

    /// <summary>
    /// #7730: <paramref name="sql"/> with <see cref="QueryStoreSelfStatement.WithStoredTextKeyTest"/> applied once the backfill has run
    /// (<see cref="ReadyAsync"/>), else as it is. One gate for every read that tests
    /// <see cref="QueryStoreSelfStatement.SelfOfStoredText"/>. The gate opens once and stays open.
    /// </summary>
    public static async Task<string> WithStoredTextKeyTestWhenReadyAsync(NpgsqlConnection connection, NpgsqlTransaction? transaction, int commandTimeoutSeconds, string sql, CancellationToken cancellationToken) =>
        await ReadyAsync(connection, transaction, commandTimeoutSeconds, cancellationToken).ConfigureAwait(false)
            ? QueryStoreSelfStatement.WithStoredTextKeyTest(sql)
            : sql;

    /// <summary>Runs <see cref="BackfillSql"/> once, unless the state row already exists. Returns the keys it inserted, or
    /// null when the backfill had already run.</summary>
    public static async Task<int?> BackfillAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        if (await ReadyAsync(connection, null, 30, cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        int inserted;
        await using (var command = new NpgsqlCommand(BackfillSql, connection, transaction) { CommandTimeout = BackfillTimeoutSeconds })
        {
            inserted = await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await using (var stamp = new NpgsqlCommand(StampSql, connection, transaction) { CommandTimeout = 30 })
        {
            await stamp.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return inserted;
    }

    /// <summary>
    /// Waits <paramref name="delay"/> (off the post-restart IO burst, as <see cref="QueryStoreBackgroundIndexes"/> does), then runs
    /// <see cref="BackfillAsync"/> once. Never throws: a failure is a Warning, the gate stays closed, and the next start tries again.
    /// </summary>
    public static async Task RunDelayedAsync(NpgsqlDataSource postgres, ILogger logger, TimeSpan delay, CancellationToken cancellationToken)
    {
        try
        {
            await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.QueryStoreSelfKeys, cancellationToken).ConfigureAwait(false);
            var inserted = await BackfillAsync(connection, cancellationToken).ConfigureAwait(false);
            if (inserted is int n)
            {
                logger.LogInformation("Query Store self-statement keys backfilled ({Keys} key(s)); the regressions read now uses them.", n);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            logger.LogDebug("Query Store self-statement key backfill was cancelled at shutdown; the next start retries.");
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            logger.LogWarning(ex, "Query Store self-statement key backfill failed: {Message}. The regressions read keeps the text probe; the next start retries.", ex.Message);
        }
        catch (Exception ex)
        {
            logger.LogInformation("Query Store self-statement key backfill stopped at shutdown: {ExceptionType}: {Message}; the next start retries.", ex.GetType().Name, ex.Message);
        }
    }
}
