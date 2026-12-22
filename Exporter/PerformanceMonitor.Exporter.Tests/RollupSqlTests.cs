using System.Text.RegularExpressions;
using DuckDB.NET.Data;
using PerformanceMonitor.Exporter;
using Xunit;

namespace PerformanceMonitor.Exporter.Tests;

public class RollupSqlTests
{
    private static string FixturePath(string name) =>
        Path.Combine(AppContext.BaseDirectory, "Fixtures", "RollupGrains", name);

    private static string ReadFixture(string name) => File.ReadAllText(FixturePath(name));

    private static DuckDBConnection OpenConnection()
    {
        var connection = new DuckDBConnection("Data Source=:memory:");
        connection.Open();
        Exec(connection, "CREATE SCHEMA collect");
        return connection;
    }

    private static void Exec(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    private static object?[] Row1(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var reader = command.ExecuteReader();
        Assert.True(reader.Read());
        var row = new object?[reader.FieldCount];
        for (var i = 0; i < reader.FieldCount; i++)
        {
            row[i] = reader.IsDBNull(i) ? null : reader.GetValue(i);
        }
        return row;
    }

    private static long ToLong(object? value) => value switch
    {
        null => 0,
        System.Numerics.BigInteger b => (long)b,
        _ => Convert.ToInt64(value),
    };

    private static int RowCount(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = $"SELECT count(*) FROM ({sql}) t";
        return Convert.ToInt32(command.ExecuteScalar());
    }

    // -- Every one of the 13 specs from design doc §2.3.3 exists. --

    [Fact]
    public void Specs_has_all_13_hourly_tables()
    {
        var expected = new[]
        {
            "memory_grant_stats_hourly", "cpu_scheduler_stats_hourly", "session_summary_stats_hourly",
            "ag_database_replica_states_hourly", "pg_statement_stats_hourly", "pg_database_stats_hourly",
            "pg_wait_stats_hourly", "pg_io_stats_hourly", "pg_cpu_utilization_hourly", "pg_write_stats_hourly",
            "pg_replication_stats_hourly", "pg_replication_slot_stats_hourly", "pg_xmin_horizon_hourly",
        };

        Assert.Equal(expected.Length, RollupSql.Specs.Count);
        foreach (var name in expected)
        {
            Assert.True(RollupSql.Specs.ContainsKey(name), $"missing spec: {name}");
        }
    }

    [Fact]
    public void Unknown_spec_name_throws()
    {
        Assert.Throws<ArgumentException>(() => RollupSql.Build("not_a_real_spec"));
    }

    // -- 12 planted samples give exact avg, max and last. --

    [Fact]
    public void Gauge_and_gaugemin_rules_give_exact_avg_max_min_last()
    {
        using var connection = OpenConnection();
        Exec(connection, ReadFixture("sqlserver-tables.sql"));
        Exec(connection, "CREATE TABLE raw AS SELECT * FROM collect.memory_grant_stats LIMIT 0");

        for (var i = 1; i <= 12; i++)
        {
            Exec(connection, $"""
                INSERT INTO raw
                    (collection_id, collection_time, server_id, server_name, resource_semaphore_id, pool_id,
                     granted_memory_mb, available_memory_mb, timeout_error_count_delta, forced_grant_count_delta,
                     timeout_error_count, forced_grant_count, sample_interval_seconds)
                VALUES ({i}, TIMESTAMP '2026-09-28 10:00:00' + INTERVAL '{i}' MINUTE, 1, 'srv1', 0, 1,
                        {i * 10}.0, {i * 5}.0, 1, 0, {i}, 0, 60)
                """);
        }

        var sql = RollupSql.Build("memory_grant_stats_hourly");
        var row = Row1(connection, sql);
        var columns = ColumnsOf(connection, sql);

        Assert.Equal(65.0, Convert.ToDouble(row[columns["granted_memory_mb_avg"]]), 3); // avg(10..120 step 10)
        Assert.Equal(120.0, Convert.ToDouble(row[columns["granted_memory_mb_max"]]), 3);
        Assert.Equal(120.0, Convert.ToDouble(row[columns["granted_memory_mb_last"]]), 3);
        Assert.Equal(32.5, Convert.ToDouble(row[columns["available_memory_mb_avg"]]), 3); // avg(5..60 step 5)
        Assert.Equal(5.0, Convert.ToDouble(row[columns["available_memory_mb_min"]]), 3);
        Assert.Equal(60.0, Convert.ToDouble(row[columns["available_memory_mb_last"]]), 3);
        Assert.Equal(12, Convert.ToInt32(row[columns["sample_count"]]));
        Assert.Equal(720L, ToLong(row[columns["sample_interval_seconds_sum"]]));  // 12 samples of 60 s, a BIGINT sum
        Assert.Equal(["server_name", "resource_semaphore_id", "pool_id", "hour"], new[] { "server_name", "resource_semaphore_id", "pool_id", "hour" }.Where(columns.ContainsKey));
    }

    private static Dictionary<string, int> ColumnsOf(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var reader = command.ExecuteReader();
        var map = new Dictionary<string, int>();
        for (var i = 0; i < reader.FieldCount; i++)
        {
            map[reader.GetName(i)] = i;
        }
        return map;
    }

    // -- delta_sum excludes rows with sample_interval_seconds = 0. --

    [Fact]
    public void DeltaSum_excludes_interval_zero_rows()
    {
        using var connection = OpenConnection();
        Exec(connection, ReadFixture("sqlserver-tables.sql"));
        Exec(connection, "CREATE TABLE raw AS SELECT * FROM collect.memory_grant_stats LIMIT 0");
        Exec(connection, """
            INSERT INTO raw
                (collection_id, collection_time, server_id, server_name, resource_semaphore_id, pool_id,
                 granted_memory_mb, available_memory_mb, timeout_error_count_delta, forced_grant_count_delta,
                 timeout_error_count, forced_grant_count, sample_interval_seconds)
            VALUES
                (1, TIMESTAMP '2026-09-28 10:00:00', 1, 'srv1', 0, 1, 1.0, 1.0, 5, 0, 5, 0, 60),
                (2, TIMESTAMP '2026-09-28 10:05:00', 1, 'srv1', 0, 1, 1.0, 1.0, 100, 0, 105, 0, 0)
            """);

        var sql = RollupSql.Build("memory_grant_stats_hourly");
        var row = Row1(connection, sql);
        var columns = ColumnsOf(connection, sql);

        Assert.Equal(5L, ToLong(row[columns["timeout_error_count_delta_sum"]]));
        Assert.Equal(60L, ToLong(row[columns["sample_interval_seconds_sum"]]));
        Assert.Equal(2, Convert.ToInt32(row[columns["sample_count"]]));   // the interval-0 sample is still a sample, only its delta is left out
    }

    // -- #7676: the small-query semaphore (id 1) has no max target. Its rollup row keeps NULL, never a 0 ceiling. --

    [Fact]
    public void MemoryGrants_rollup_keeps_a_null_max_target_null_for_the_small_query_semaphore()
    {
        using var connection = OpenConnection();
        Exec(connection, ReadFixture("sqlserver-tables.sql"));
        Exec(connection, "CREATE TABLE raw AS SELECT * FROM collect.memory_grant_stats LIMIT 0");
        Exec(connection, """
            INSERT INTO raw
                (collection_id, collection_time, server_id, server_name, resource_semaphore_id, pool_id,
                 max_target_memory_mb, granted_memory_mb, available_memory_mb, timeout_error_count_delta, forced_grant_count_delta,
                 timeout_error_count, forced_grant_count, sample_interval_seconds)
            VALUES
                (1, TIMESTAMP '2026-09-28 10:00:00', 1, 'srv1', 0, 1, 12000.0, 100.0, 1.0, 0, 0, 0, 0, 60),
                (2, TIMESTAMP '2026-09-28 10:00:00', 1, 'srv1', 1, 1, NULL, 7.0, 1.0, 0, 0, 0, 0, 60)
            """);

        var sql = RollupSql.Build("memory_grant_stats_hourly");
        Assert.Equal(2, RowCount(connection, sql));

        foreach (var (id, expected) in new[] { (0, 12000.0), (1, (double?)null) })
        {
            var one = $"SELECT * FROM ({sql}) WHERE resource_semaphore_id = {id}";
            var row = Row1(connection, one);
            var columns = ColumnsOf(connection, one);
            foreach (var suffix in new[] { "_avg", "_max", "_last" })
            {
                var value = row[columns["max_target_memory_mb" + suffix]];
                if (expected is null)
                {
                    Assert.Null(value);
                }
                else
                {
                    Assert.Equal(expected.Value, Convert.ToDouble(value), 3);
                }
            }
        }
    }

    // -- A counter reset: 100, 150, 20, 60 -> _delta_in_hour 110, _first 100, _last 60. --

    [Fact]
    public void Counter_rule_is_reset_safe()
    {
        using var connection = OpenConnection();
        Exec(connection, ReadFixture("postgres-tables.sql"));
        Exec(connection, "CREATE TABLE raw AS SELECT * FROM collect.pg_database_stats LIMIT 0");

        long[] values = [100, 150, 20, 60];
        for (var i = 0; i < values.Length; i++)
        {
            Exec(connection, $"""
                INSERT INTO raw
                    (collection_id, collection_time, server_id, server_name, database_name,
                     xact_commit, xact_rollback, blks_read, blks_hit, temp_files, temp_bytes, deadlocks,
                     stats_reset, numbackends)
                VALUES ({i}, TIMESTAMP '2026-09-28 10:00:00' + INTERVAL '{i * 10}' MINUTE, 1, 'srv1', 'db1',
                        {values[i]}, 0, 0, 0, 0, 0, 0, NULL, 1)
                """);
        }

        var sql = RollupSql.Build("pg_database_stats_hourly");
        var row = Row1(connection, sql);
        var columns = ColumnsOf(connection, sql);

        Assert.Equal(100L, ToLong(row[columns["xact_commit_first"]]));
        Assert.Equal(60L, ToLong(row[columns["xact_commit_last"]]));
        Assert.Equal(110L, ToLong(row[columns["xact_commit_delta_in_hour"]]));
    }

    // -- One row per (server, key, hour) across 2 servers. --

    [Fact]
    public void Grouping_gives_one_row_per_server_key_and_hour()
    {
        using var connection = OpenConnection();
        Exec(connection, ReadFixture("postgres-tables.sql"));
        Exec(connection, "CREATE TABLE raw AS SELECT * FROM collect.pg_wait_stats LIMIT 0");
        Exec(connection, """
            INSERT INTO raw
                (collection_id, collection_time, server_id, server_name, wait_type, wait_event,
                 waits, wait_time_us, delta_waits, delta_wait_time_us, sample_interval_seconds)
            VALUES
                (1, TIMESTAMP '2026-09-28 10:00:00', 1, 'srv1', 'IO', 'DataFileRead', 10, 100, 1, 10, 60),
                (2, TIMESTAMP '2026-09-28 10:05:00', 1, 'srv1', 'IO', 'DataFileRead', 11, 110, 1, 10, 60),
                (3, TIMESTAMP '2026-09-28 10:00:00', 2, 'srv2', 'IO', 'DataFileRead', 20, 200, 1, 10, 60),
                (4, TIMESTAMP '2026-09-28 11:00:00', 1, 'srv1', 'IO', 'DataFileRead', 12, 120, 1, 10, 60)
            """);

        var sql = RollupSql.Build("pg_wait_stats_hourly");
        Assert.Equal(3, RowCount(connection, sql)); // (srv1, 10:00), (srv2, 10:00), (srv1, 11:00)
    }

    // -- pg_statement_stats_hourly carries database_name as the last sample's value, without changing the grain. --

    [Fact]
    public void Pg_statement_stats_hourly_carries_the_last_database_name_and_keeps_one_row_per_key_and_hour()
    {
        using var connection = OpenConnection();
        Exec(connection, ReadFixture("postgres-tables.sql"));
        Exec(connection, "CREATE TABLE raw AS SELECT * FROM collect.pg_statement_stats LIMIT 0");
        // One key (queryid, database_id, user_id, toplevel) seen three times in the hour; the name was renamed in between, and the
        // samples are inserted out of time order. A second database_id is a second key.
        Exec(connection, """
            INSERT INTO raw
                (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel, calls, database_name)
            VALUES
                (1, TIMESTAMP '2026-09-28 10:40:00', 1, 'srv1', 7, 16384, 10, true, 30, 'renamed_db'),
                (2, TIMESTAMP '2026-09-28 10:10:00', 1, 'srv1', 7, 16384, 10, true, 10, 'old_db'),
                (3, TIMESTAMP '2026-09-28 10:25:00', 1, 'srv1', 7, 16384, 10, true, 20, 'old_db'),
                (4, TIMESTAMP '2026-09-28 10:25:00', 1, 'srv1', 7, 16385, 10, true, 5, 'other_db')
            """);

        var sql = RollupSql.Build("pg_statement_stats_hourly");
        var columns = ColumnsOf(connection, sql);
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var reader = command.ExecuteReader();
        var names = new Dictionary<long, string?>();
        var samples = new Dictionary<long, long>();
        while (reader.Read())
        {
            var databaseId = ToLong(reader.GetValue(columns["database_id"]));
            names[databaseId] = reader.IsDBNull(columns["database_name"]) ? null : reader.GetString(columns["database_name"]);
            samples[databaseId] = ToLong(reader.GetValue(columns["sample_count"]));
        }

        Assert.Equal(2, names.Count);                       // the grain is still (key, hour)
        Assert.Equal("renamed_db", names[16384]);           // the 10:40 sample's value, not the alphabetically or first-inserted one
        Assert.Equal("other_db", names[16385]);
        Assert.Equal(3L, samples[16384]);
    }

    // -- Columns a rollup spec took on later: each reaches the output of its spec. --

    [Theory]
    [InlineData("ag_database_replica_states_hourly", "is_local")]
    [InlineData("ag_database_replica_states_hourly", "is_suspended")]
    [InlineData("ag_database_replica_states_hourly", "suspend_reason_desc")]
    [InlineData("ag_database_replica_states_hourly", "availability_mode_desc")]
    [InlineData("ag_database_replica_states_hourly", "last_hardened_lsn")]
    [InlineData("ag_database_replica_states_hourly", "last_commit_lsn")]
    [InlineData("pg_database_stats_hourly", "tup_returned_delta_in_hour")]
    [InlineData("pg_database_stats_hourly", "session_time_delta_in_hour")]
    [InlineData("pg_database_stats_hourly", "sessions_killed_delta_in_hour")]
    [InlineData("pg_database_stats_hourly", "checksum_failures_delta_in_hour")]
    [InlineData("pg_database_stats_hourly", "parallel_workers_launched_delta_in_hour")]
    [InlineData("pg_wait_stats_hourly", "wait_type_id")]
    [InlineData("pg_wait_stats_hourly", "wait_event_id")]
    [InlineData("pg_cpu_utilization_hourly", "sample_time")]
    [InlineData("pg_cpu_utilization_hourly", "memory_percent_avg")]
    [InlineData("pg_replication_slot_stats_hourly", "active_pid")]
    [InlineData("pg_replication_slot_stats_hourly", "is_temporary")]
    [InlineData("pg_replication_slot_stats_hourly", "two_phase")]
    [InlineData("pg_replication_slot_stats_hourly", "spill_bytes_delta_in_hour")]
    // #12054 (V369): the JIT counters roll up as Counters, the stddev as the hour's newest value. A stddev does not difference, and the window's spread is
    // rebuilt from a sum of squares that calls, total_exec_time_ms (both Counters here) and this stddev give, so no sum of squares column is stored.
    [InlineData("pg_statement_stats_hourly", "jit_functions_delta_in_hour")]
    [InlineData("pg_statement_stats_hourly", "jit_time_ms_delta_in_hour")]
    [InlineData("pg_statement_stats_hourly", "stddev_exec_time_ms")]
    public void A_late_added_store_column_is_a_column_of_its_rollups_output(string specName, string column)
    {
        using var connection = OpenConnection();
        Exec(connection, ReadFixture("sqlserver-tables.sql"));
        Exec(connection, ReadFixture("postgres-tables.sql"));
        Exec(connection, $"CREATE TABLE raw AS SELECT * FROM collect.\"{SourceTableByOutput[specName]}\" LIMIT 0");

        Assert.Contains(column, ColumnsOf(connection, RollupSql.Build(specName)).Keys);
    }

    // -- group_id is part of the AG rollup's key; a NULL last sample is the last value. --

    [Fact]
    public void The_ag_database_replica_states_key_has_every_column_of_the_change_grain_key()
    {
        var changeKey = OptionalTables.TryGet("ag_database_replica_states")!.Change!.Key;
        var rollupKey = RollupSql.Specs["ag_database_replica_states_hourly"].Key.Prepend("server_name").ToHashSet();

        Assert.All(changeKey, column => Assert.Contains(column, rollupKey));
    }

    [Fact]
    public void Two_availability_groups_with_one_name_database_and_replica_roll_up_to_two_rows()
    {
        using var connection = OpenConnection();
        Exec(connection, ReadFixture("sqlserver-tables.sql"));
        Exec(connection, "CREATE TABLE raw AS SELECT * FROM collect.ag_database_replica_states LIMIT 0");
        Exec(connection, """
            INSERT INTO raw (collection_id, collection_time, server_id, server_name, ag_name, database_name, replica_server_name, group_id, redo_queue_size)
            VALUES
                (1, TIMESTAMP '2026-09-28 10:00:00', 1, 'srv1', 'ag', 'db', 'rep', 'group-1', 10),
                (2, TIMESTAMP '2026-09-28 10:00:00', 1, 'srv1', 'ag', 'db', 'rep', 'group-2', 20)
            """);

        Assert.Equal(2, RowCount(connection, RollupSql.Build("ag_database_replica_states_hourly")));
    }

    [Fact]
    public void A_null_last_sample_is_the_last_value_not_the_last_non_null_one()
    {
        using var connection = OpenConnection();
        Exec(connection, ReadFixture("sqlserver-tables.sql"));
        Exec(connection, "CREATE TABLE raw AS SELECT * FROM collect.ag_database_replica_states LIMIT 0");
        Exec(connection, """
            INSERT INTO raw (collection_id, collection_time, server_id, server_name, ag_name, database_name, replica_server_name, group_id,
                             redo_queue_size, synchronization_state_desc)
            VALUES
                (1, TIMESTAMP '2026-09-28 10:10:00', 1, 'srv1', 'ag', 'db', 'rep', 'g', 5, 'SYNCHRONIZED'),
                (2, TIMESTAMP '2026-09-28 10:20:00', 1, 'srv1', 'ag', 'db', 'rep', 'g', NULL, NULL)
            """);

        var sql = RollupSql.Build("ag_database_replica_states_hourly");
        var row = Row1(connection, sql);
        var columns = ColumnsOf(connection, sql);

        Assert.Null(row[columns["redo_queue_size_last"]]);
        Assert.Null(row[columns["synchronization_state_desc"]]);
        Assert.Equal(5L, ToLong(row[columns["redo_queue_size_avg"]]));
    }

    [Fact]
    public void A_counter_whose_last_sample_is_null_reports_the_last_value_it_had()
    {
        using var connection = OpenConnection();
        Exec(connection, ReadFixture("postgres-tables.sql"));
        Exec(connection, "CREATE TABLE raw AS SELECT * FROM collect.pg_database_stats LIMIT 0");
        Exec(connection, """
            INSERT INTO raw (collection_id, collection_time, server_id, server_name, database_name, xact_commit)
            VALUES
                (1, TIMESTAMP '2026-09-28 10:10:00', 1, 'srv1', 'db1', 100),
                (2, TIMESTAMP '2026-09-28 10:20:00', 1, 'srv1', 'db1', NULL)
            """);

        var sql = RollupSql.Build("pg_database_stats_hourly");
        var row = Row1(connection, sql);
        var columns = ColumnsOf(connection, sql);

        // #12053: a NULL sample is a capture the collector skipped, so _first and _last come from the filled rows.
        Assert.Equal(100L, ToLong(row[columns["xact_commit_first"]]));
        Assert.Equal(100L, ToLong(row[columns["xact_commit_last"]]));
    }

    [Fact]
    public void A_sparse_counter_takes_its_first_and_last_from_the_first_and_last_filled_rows_of_the_hour()
    {
        using var connection = OpenConnection();
        Exec(connection, ReadFixture("postgres-tables.sql"));
        Exec(connection, "CREATE TABLE raw AS SELECT * FROM collect.pg_database_stats LIMIT 0");
        // tup_returned is filled at 10:15 and 10:45 only: the hour's first and last raw rows hold NULL for it.
        // xact_commit is never NULL and keeps the first and last raw rows. An hour with no filled row stays NULL.
        Exec(connection, """
            INSERT INTO raw (collection_id, collection_time, server_id, server_name, database_name, xact_commit, tup_returned)
            VALUES
                (1, TIMESTAMP '2026-09-28 10:00:00', 1, 'srv1', 'db1', 1, NULL),
                (2, TIMESTAMP '2026-09-28 10:15:00', 1, 'srv1', 'db1', 2, 150),
                (3, TIMESTAMP '2026-09-28 10:30:00', 1, 'srv1', 'db1', 3, NULL),
                (4, TIMESTAMP '2026-09-28 10:45:00', 1, 'srv1', 'db1', 4, 450),
                (5, TIMESTAMP '2026-09-28 10:55:00', 1, 'srv1', 'db1', 5, NULL),
                (6, TIMESTAMP '2026-09-28 11:00:00', 1, 'srv1', 'db1', 6, NULL),
                (7, TIMESTAMP '2026-09-28 11:30:00', 1, 'srv1', 'db1', 7, NULL)
            """);

        var sql = $"SELECT * FROM ({RollupSql.Build("pg_database_stats_hourly")}) AS rolled ORDER BY \"hour\"";
        var columns = ColumnsOf(connection, sql);
        var rows = new List<object?[]>();
        using (var command = connection.CreateCommand())
        {
            command.CommandText = sql;
            using var reader = command.ExecuteReader();
            while (reader.Read())
            {
                var values = new object?[reader.FieldCount];
                for (var i = 0; i < values.Length; i++)
                {
                    values[i] = reader.IsDBNull(i) ? null : reader.GetValue(i);
                }
                rows.Add(values);
            }
        }

        Assert.Equal(2, rows.Count);
        Assert.Equal(150L, ToLong(rows[0][columns["tup_returned_first"]]));
        Assert.Equal(450L, ToLong(rows[0][columns["tup_returned_last"]]));
        Assert.Equal(1L, ToLong(rows[0][columns["xact_commit_first"]]));
        Assert.Equal(5L, ToLong(rows[0][columns["xact_commit_last"]]));
        Assert.Null(rows[1][columns["tup_returned_first"]]);
        Assert.Null(rows[1][columns["tup_returned_last"]]);
    }

    // -- #12053: the V367 counters are filled on one capture in fifteen minutes, so the rows between hold NULL. --

    [Fact]
    public void A_counter_filled_on_one_row_in_three_steps_between_its_filled_rows()
    {
        using var connection = OpenConnection();
        Exec(connection, ReadFixture("postgres-tables.sql"));
        Exec(connection, "CREATE TABLE raw AS SELECT * FROM collect.pg_database_stats LIMIT 0");
        Exec(connection, """
            INSERT INTO raw (collection_id, collection_time, server_id, server_name, database_name, xact_commit, tup_returned, session_time)
            VALUES
                (1, TIMESTAMP '2026-09-28 10:00:00', 1, 'srv1', 'db1', 1, 100, 1000.0),
                (2, TIMESTAMP '2026-09-28 10:05:00', 1, 'srv1', 'db1', 2, NULL, NULL),
                (3, TIMESTAMP '2026-09-28 10:10:00', 1, 'srv1', 'db1', 3, NULL, NULL),
                (4, TIMESTAMP '2026-09-28 10:15:00', 1, 'srv1', 'db1', 4, 400, 4000.0),
                (5, TIMESTAMP '2026-09-28 10:20:00', 1, 'srv1', 'db1', 5, NULL, NULL),
                (6, TIMESTAMP '2026-09-28 10:30:00', 1, 'srv1', 'db1', 6, 30, 50.0)
            """);

        var sql = RollupSql.Build("pg_database_stats_hourly");
        var row = Row1(connection, sql);
        var columns = ColumnsOf(connection, sql);

        // 100 -> 400 is a step of 300, and 400 -> 30 is a reset that counts the new value whole.
        Assert.Equal(330L, ToLong(row[columns["tup_returned_delta_in_hour"]]));
        Assert.Equal(3050.0, Convert.ToDouble(row[columns["session_time_delta_in_hour"]]), 3);
    }

    // -- CountFalse (pg_replication_slot_stats_hourly.inactive_samples). --

    [Fact]
    public void CountFalse_counts_rows_where_the_flag_is_false()
    {
        using var connection = OpenConnection();
        Exec(connection, ReadFixture("postgres-tables.sql"));
        Exec(connection, "CREATE TABLE raw AS SELECT * FROM collect.pg_replication_slot_stats LIMIT 0");
        Exec(connection, """
            INSERT INTO raw
                (collection_id, collection_time, server_id, server_name, slot_name, is_active,
                 retained_wal_bytes, xmin_age, catalog_xmin_age, safe_wal_size_bytes,
                 slot_type, plugin, database_name, wal_status, invalidation_reason, conflicting, inactive_since)
            VALUES
                (1, TIMESTAMP '2026-09-28 10:00:00', 1, 'srv1', 'slot1', true, 1, 1, 1, 1, 'physical', NULL, 'db1', 'reserved', NULL, false, NULL),
                (2, TIMESTAMP '2026-09-28 10:05:00', 1, 'srv1', 'slot1', false, 2, 2, 2, 2, 'physical', NULL, 'db1', 'reserved', NULL, false, NULL),
                (3, TIMESTAMP '2026-09-28 10:10:00', 1, 'srv1', 'slot1', false, 3, 3, 3, 3, 'physical', NULL, 'db1', 'reserved', NULL, false, NULL)
            """);

        var sql = RollupSql.Build("pg_replication_slot_stats_hourly");
        var row = Row1(connection, sql);
        var columns = ColumnsOf(connection, sql);

        Assert.Equal(2L, ToLong(row[columns["inactive_samples"]]));
    }

    // -- ArgMaxBy (pg_xmin_horizon_hourly.holder_at_max / detail_at_max). --

    [Fact]
    public void ArgMaxBy_picks_the_row_with_the_largest_order_column()
    {
        using var connection = OpenConnection();
        Exec(connection, ReadFixture("postgres-tables.sql"));
        Exec(connection, "CREATE TABLE raw AS SELECT * FROM collect.pg_xmin_horizon LIMIT 0");
        Exec(connection, """
            INSERT INTO raw
                (collection_id, collection_time, server_id, server_name, source, xmin_age, holder, detail, is_winner)
            VALUES
                (1, TIMESTAMP '2026-09-28 10:00:00', 1, 'srv1', 'replication_slot', 100, 'small-holder', 'small-detail', false),
                (2, TIMESTAMP '2026-09-28 10:05:00', 1, 'srv1', 'replication_slot', 500, 'big-holder', 'big-detail', true)
            """);

        var sql = RollupSql.Build("pg_xmin_horizon_hourly");
        var row = Row1(connection, sql);
        var columns = ColumnsOf(connection, sql);

        Assert.Equal(500L, ToLong(row[columns["xmin_age_max"]]));
        Assert.Equal("big-holder", row[columns["holder_at_max"]]);
        Assert.Equal("big-detail", row[columns["detail_at_max"]]);
        Assert.Equal(1L, ToLong(row[columns["is_winner_samples"]]));
    }

    // -- Every spec's SQL executes against an empty raw table built from the dump DDL. --

    public static IEnumerable<object[]> AllSpecNames() =>
        RollupSql.Specs.Keys.Select(name => new object[] { name });

    private static readonly Dictionary<string, string> SourceTableByOutput = new()
    {
        ["memory_grant_stats_hourly"] = "memory_grant_stats",
        ["cpu_scheduler_stats_hourly"] = "cpu_scheduler_stats",
        ["session_summary_stats_hourly"] = "session_summary_stats",
        ["ag_database_replica_states_hourly"] = "ag_database_replica_states",
        ["pg_statement_stats_hourly"] = "pg_statement_stats",
        ["pg_database_stats_hourly"] = "pg_database_stats",
        ["pg_wait_stats_hourly"] = "pg_wait_stats",
        ["pg_io_stats_hourly"] = "pg_io_stats",
        ["pg_cpu_utilization_hourly"] = "pg_cpu_utilization",
        ["pg_write_stats_hourly"] = "pg_write_stats",
        ["pg_replication_stats_hourly"] = "pg_replication_stats",
        ["pg_replication_slot_stats_hourly"] = "pg_replication_slot_stats",
        ["pg_xmin_horizon_hourly"] = "pg_xmin_horizon",
    };

    [Theory]
    [MemberData(nameof(AllSpecNames))]
    public void Every_spec_executes_against_an_empty_raw_table_from_the_dump_ddl(string specName)
    {
        using var connection = OpenConnection();
        Exec(connection, ReadFixture("sqlserver-tables.sql"));
        Exec(connection, ReadFixture("postgres-tables.sql"));

        var sourceTable = SourceTableByOutput[specName];
        Exec(connection, $"CREATE TABLE raw AS SELECT * FROM collect.\"{sourceTable}\" LIMIT 0");

        var sql = RollupSql.Build(specName);
        Assert.Equal(0, RowCount(connection, sql));
    }

    // -- Every spec column exists in the fixture or dump DDL. --

    [Theory]
    [MemberData(nameof(AllSpecNames))]
    public void Every_spec_column_exists_in_the_source_table_ddl(string specName)
    {
        using var connection = OpenConnection();
        Exec(connection, ReadFixture("sqlserver-tables.sql"));
        Exec(connection, ReadFixture("postgres-tables.sql"));

        var sourceTable = SourceTableByOutput[specName];
        var actualColumns = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        using (var command = connection.CreateCommand())
        {
            command.CommandText = $"SELECT * FROM collect.\"{sourceTable}\" LIMIT 0";
            using var reader = command.ExecuteReader();
            for (var i = 0; i < reader.FieldCount; i++)
            {
                actualColumns.Add(reader.GetName(i));
            }
        }

        var spec = RollupSql.Specs[specName];
        foreach (var key in spec.Key)
        {
            Assert.Contains(key, actualColumns);
        }

        foreach (var rule in spec.Rules)
        {
            foreach (var entry in rule.Columns)
            {
                // ArgMaxBy's first entry is an order column name, not a "col=alias" pair; every
                // other entry (and every entry for every other kind) may carry "=alias".
                var column = entry.Contains('=') ? entry[..entry.IndexOf('=')] : entry;
                Assert.Contains(column, actualColumns);
            }
        }
    }
}
