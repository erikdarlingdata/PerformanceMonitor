/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Runtime.ExceptionServices;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #12809: the pass of the <c>pg_schema_changes</c> collector. It reads the roles and databases, then each database's catalog, compares
/// them with the stored state and writes the change rows. One database's rows and state commit together, and a read that does not finish
/// writes nothing for that database.
/// </summary>
public static class DarlingPgSchemaCapture
{
    private static readonly TimeSpan s_passBudget = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan s_databaseBudget = TimeSpan.FromSeconds(120);
    private const int DefinitionBatch = 1000;

    public static async Task<CollectorRunResult> RunAsync(DarlingCollectorRunner runner, ServerRuntime server, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(runner);
        ArgumentNullException.ThrowIfNull(server);

        var pass = new Pass(runner, server, cancellationToken);
        await using var store = await runner.Store.OpenConnectionAsync(StoreSessionNames.SchemaCapture, cancellationToken);
        pass.Store = store;
        return await pass.RunAsync();
    }

    private sealed class Pass
    {
        private readonly DarlingCollectorRunner _runner;
        private readonly ServerRuntime _server;
        private readonly CancellationToken _ct;
        private readonly DateTime _passTime = DateTime.UtcNow;
        private readonly PassBudget _passBudget;
        private readonly TimeSpan _databaseBudget;
        private readonly int _major;
        private readonly Stopwatch _sql = new();
        private readonly Stopwatch _storage = new();
        private readonly List<string> _failed = [];
        private Dictionary<string, PgSchemaStateStore.Capture> _captures = new(StringComparer.Ordinal);
        private int _written;
        private int _started;
        private int _planned;
        private bool _budgetStopped;
        private int _finished;
        private ExceptionDispatchInfo? _firstFailure;

        public Pass(DarlingCollectorRunner runner, ServerRuntime server, CancellationToken ct)
        {
            _runner = runner;
            _server = server;
            _ct = ct;
            _major = server.Target.PostgresMajorVersion;
            var budgets = runner.SchemaBudgetsForTests;
            _passBudget = new PassBudget(budgets?.Pass ?? s_passBudget);
            _databaseBudget = budgets?.Database ?? s_databaseBudget;
        }

        public NpgsqlConnection Store { get; set; } = null!;

        public async Task<CollectorRunResult> RunAsync()
        {
            _captures = await Timed(_storage, () => PgSchemaStateStore.LoadCapturesAsync(Store, _server.ServerId, _ct));
            var provider = TargetProviders.For(_server.Target);

            await RunOneAsync("roles and databases", async token =>
            {
                await using var connection = (NpgsqlConnection)provider.CreateConnection(_server.ConnectionString);
                await Timed(_sql, async () => { await PostgresTargetProvider.OpenTargetAsync(connection, token); return 0; });
                var current = await CaptureAsync(connection, string.Empty, null, token);

                /* The server read is complete, so a stored database it does not list is gone. Its dropped row is written by now. */
                var listed = current.Where(o => o.Kind == "database").Select(o => o.Name).ToHashSet(StringComparer.Ordinal);
                foreach (var gone in _captures.Keys.Where(name => name.Length > 0 && !listed.Contains(name)).ToList())
                {
                    await using var transaction = await Store.BeginTransactionAsync(token);
                    await PgSchemaStateStore.ForgetAsync(Store, _server.ServerId, gone, captureToo: true, token);
                    await transaction.CommitAsync(token);
                }
            });

            var databases = await Timed(_sql, () => _runner.GetPostgresDatabaseListAsync(
                _server, _runner.DatabaseScopeFor(PgSchemaChangesCollector.Instance.Name, _server.ServerId), _ct));
            _planned = databases.Count;

            /* The database read longest ago goes first, so a spent budget never leaves the same ones behind. */
            foreach (var database in databases.Order(StringComparer.Ordinal).OrderBy(LastReached))
            {
                if (_started > 0 && _passBudget.Spent)
                {
                    _budgetStopped = true;
                    break;
                }

                _started++;
                _runner.NoteSchemaAttempt(_server.ServerId, database, _passTime);
                await RunOneAsync(database, async token =>
                {
                    await using var connection = (NpgsqlConnection)await Timed(
                        _sql, () => DarlingCollectorRunner.OpenDatabaseConnectionAsync(provider, _server, database, token));
                    await using var oidCommand = new NpgsqlCommand(
                        "SELECT d.oid::pg_catalog.int8 FROM pg_catalog.pg_database AS d WHERE d.datname = pg_catalog.current_database()", connection);
                    var oid = (long)(await oidCommand.ExecuteScalarAsync(token))!;
                    await CaptureAsync(connection, database, oid, token);
                });
            }

            await WriteSizeJumpsAsync();

            /* A pass that finished nothing is a failed run, with the first failure's own message and SQLSTATE. */
            if (_finished == 0)
            {
                _firstFailure?.Throw();
            }

            await Timed(_storage, async () =>
            {
                await PgSchemaStateStore.SavePlannedAsync(Store, _server.ServerId, [string.Empty, .. databases], _ct);
                /* A database out of the collection scope is not read on purpose, so its state would count as a missed read for good. */
                foreach (var left in _captures.Keys.Where(name => name.Length > 0 && !databases.Contains(name, StringComparer.Ordinal)))
                {
                    await using var transaction = await Store.BeginTransactionAsync(_ct);
                    await PgSchemaStateStore.ForgetAsync(Store, _server.ServerId, left, captureToo: true, _ct);
                    await transaction.CommitAsync(_ct);
                }

                return 0;
            });

            return new CollectorRunResult(_written, _sql.ElapsedMilliseconds, _storage.ElapsedMilliseconds, CollectorContext.NoMeasurements, Note());
        }

        private DateTime LastReached(string database)
        {
            var read = _captures.TryGetValue(database, out var capture) ? capture.LastCompleteReadAt ?? DateTime.MinValue : DateTime.MinValue;
            var tried = _runner.SchemaAttemptedAt(_server.ServerId, database) ?? DateTime.MinValue;
            return read > tried ? read : tried;
        }

        /* One part's failure never stops the others. A lost store connection fails the run: every later part needs it. */
        private async Task RunOneAsync(string name, Func<CancellationToken, Task> work)
        {
            _ct.ThrowIfCancellationRequested();
            using var budget = EnumeratedCollectorDriver.StartItemBudget(_databaseBudget, _ct);
            try
            {
                await work(budget?.Token ?? _ct);
                _finished++;
            }
            catch (Exception ex) when (!_ct.IsCancellationRequested && Store.State == ConnectionState.Open)
            {
                var reason = ex is OperationCanceledException
                    ? "not finished within " + ((int)_databaseBudget.TotalSeconds).ToString(CultureInfo.InvariantCulture) + " s"
                    : (ex as PostgresException)?.MessageText ?? ex.Message;
                _failed.Add(name + " (" + reason + ")");
                /* The run records no cancellation as a failure, so a spent time budget is rethrown as a timeout. */
                _firstFailure ??= ExceptionDispatchInfo.Capture(ex is OperationCanceledException ? new TimeoutException(name + ": " + reason, ex) : ex);
                _runner.Logger?.LogWarning("[{Server}] The schema change pass did not finish {Database}: {Message}", _server.Config.DisplayName, name, reason);
            }
        }

        /* One database, or with an empty name the roles and databases. Returns what the server holds now. */
        private async Task<List<PgSchemaObject>> CaptureAsync(NpgsqlConnection target, string database, long? databaseOid, CancellationToken token)
        {
            var server = database.Length == 0;
            var current = await ReadAsync(target, server ? PgSchemaCatalogSql.ServerHashes(_major) : PgSchemaCatalogSql.DatabaseHashes(_major), null, token);
            var baseline = !_captures.TryGetValue(database, out var capture)
                || capture.ServerMajor != _major || capture.DatabaseOid != databaseOid;

            IReadOnlyList<PgSchemaChange> changes = [];
            IReadOnlyList<PgSchemaObject> upserts;
            IReadOnlyList<PgSchemaObjectKey> deletes = [];
            if (baseline)
            {
                upserts = await DefinitionsAsync(target, server, current.Select(o => new PgSchemaObjectKey(o.Kind, o.Oid)).ToList(), token);
            }
            else
            {
                var stored = await Timed(_storage, () => PgSchemaStateStore.LoadObjectsAsync(Store, _server.ServerId, database, token));
                var (fromStore, fromServer) = PgSchemaDiff.DefinitionsNeeded(stored, current);
                var kept = await Timed(_storage, () => PgSchemaStateStore.LoadDefinitionsAsync(Store, _server.ServerId, database, fromStore, token));
                var read = (await DefinitionsAsync(target, server, fromServer, token)).ToDictionary(o => new PgSchemaObjectKey(o.Kind, o.Oid));
                var needed = fromServer.ToHashSet();

                /* An object dropped between the two reads is not in the second one and counts as dropped. */
                var now = new List<PgSchemaObject>(current.Count);
                foreach (var o in current)
                {
                    var key = new PgSchemaObjectKey(o.Kind, o.Oid);
                    if (!needed.Contains(key))
                    {
                        now.Add(o);
                    }
                    else if (read.TryGetValue(key, out var full))
                    {
                        now.Add(full);
                    }
                }

                var before = stored
                    .Select(o => kept.TryGetValue(new PgSchemaObjectKey(o.Kind, o.Oid), out var definition) ? o with { Definition = definition } : o)
                    .ToList();
                (changes, upserts, deletes) = PgSchemaDiff.Compare(database, before, now);
            }

            await Timed(_storage, async () =>
            {
                await using var transaction = await Store.BeginTransactionAsync(token);
                if (baseline)
                {
                    await PgSchemaStateStore.ForgetAsync(Store, _server.ServerId, database, captureToo: false, token);
                }

                await PgSchemaStateStore.WriteObjectsAsync(Store, _server.ServerId, database, deletes, upserts, _passTime, token);
                var written = await WriteRowsAsync(changes, token);
                await PgSchemaStateStore.SaveCaptureAsync(Store, _server.ServerId, database, databaseOid, _major, baseline, _passTime, token);
                await transaction.CommitAsync(token);
                _written += written;
                return 0;
            });
            return current;
        }

        private async Task<List<PgSchemaObject>> DefinitionsAsync(
            NpgsqlConnection target, bool server, IReadOnlyList<PgSchemaObjectKey> keys, CancellationToken token)
        {
            var objects = new List<PgSchemaObject>();
            foreach (var kind in keys.GroupBy(k => k.Kind))
            {
                var sql = server ? PgSchemaCatalogSql.ServerDefinitions(_major, kind.Key) : PgSchemaCatalogSql.DatabaseDefinitions(_major, kind.Key);
                /* pg_get_* locks each table until the statement's transaction ends, so a batch is bounded to fit the server's lock table. */
                foreach (var batch in kind.Select(k => k.Oid).Chunk(DefinitionBatch))
                {
                    objects.AddRange(await ReadAsync(target, sql, batch, token));
                }
            }

            return objects;
        }

        /* A failed batch leaves an aborted transaction on the connection: the caller gives the database up and disposes it. */
        private Task<List<PgSchemaObject>> ReadAsync(NpgsqlConnection target, string sql, long[]? oids, CancellationToken token) =>
            Timed(_sql, async () =>
            {
                await using var command = new NpgsqlCommand(sql, target) { CommandTimeout = (int)Math.Max(1, _databaseBudget.TotalSeconds) };
                if (oids is not null)
                {
                    command.Parameters.AddWithValue("oids", oids);
                }

                var rows = new List<PgSchemaObject>();
                await using var reader = await command.ExecuteReaderAsync(token);
                while (await reader.ReadAsync(token))
                {
                    rows.Add(new PgSchemaObject(
                        reader.GetString(0), reader.GetInt64(1), reader.GetString(2), reader.GetString(3),
                        reader.IsDBNull(4) ? null : reader.GetInt64(4), reader.IsDBNull(5) ? null : reader.GetString(5),
                        reader.GetString(6), reader.IsDBNull(7) ? null : reader.GetString(7)));
                }

                await reader.CloseAsync();
                return rows;
            });

        private Task<int> WriteRowsAsync(IReadOnlyList<PgSchemaChange> changes, CancellationToken token) =>
            changes.Count == 0
                ? Task.FromResult(0)
                : _runner.WritePgSchemaPassRowsAsync(
                    Store, changes.Select(c => new PgSchemaChangesCollector.Row(c)).ToList(), _server, _passTime, token);

        /* Reads the store only, and fails the pass only when the store connection is lost. */
        private async Task WriteSizeJumpsAsync()
        {
            try
            {
                var jumps = await Timed(_storage, () => PgSchemaStateStore.ReadSizeJumpsAsync(Store, _server.ServerId, _passTime, _ct));
                var changes = jumps.Select(j => new PgSchemaChange(
                    j.DatabaseName, "table", j.Oid, j.SchemaName, j.TableName, null, "size_jump", null,
                    new JsonObject { ["bytes_before"] = j.BytesBefore, ["bytes_after"] = j.BytesAfter }.ToJsonString())).ToList();
                _written += await Timed(_storage, () => WriteRowsAsync(changes, _ct));
            }
            catch (Exception ex) when (!_ct.IsCancellationRequested && Store.State == ConnectionState.Open)
            {
                _runner.Logger?.LogWarning("[{Server}] The schema change pass could not check table size jumps: {Message}", _server.Config.DisplayName, ex.Message);
            }
        }

        private string? Note()
        {
            string? note = null;
            if (_failed.Count > 0)
            {
                note = EnumeratedCollectorDriver.MergeNotes(note, "not finished: " + NoDatabaseAccessNote.NamedList(_failed));
            }

            if (_budgetStopped)
            {
                note = EnumeratedCollectorDriver.MergeNotes(note, string.Create(
                    CultureInfo.InvariantCulture,
                    $"pass budget ({_passBudget.BudgetSeconds} s) spent after {_started} of {CountText.Plural(_planned, "database")}; the rest are read on a later pass"));
            }

            return note;
        }

        private static async Task<T> Timed<T>(Stopwatch watch, Func<Task<T>> work)
        {
            watch.Start();
            try
            {
                return await work();
            }
            finally
            {
                watch.Stop();
            }
        }
    }
}
