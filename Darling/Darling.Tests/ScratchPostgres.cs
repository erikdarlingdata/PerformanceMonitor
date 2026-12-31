using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Mints an isolated scratch DATABASE on the DARLING_TEST_PG server for tests that seed the
/// singleton config rows. <c>StoreConfigProvider.SeedIfEmptyAsync</c> deliberately no-ops on a
/// store any earlier test already seeded, so running these tests against the one shared CI
/// database made them order-dependent (caught live: the V20 round-trip read the V3 defaults an
/// earlier test seeded). Each such test gets its own database instead — created here, dropped on
/// dispose with <c>WITH (FORCE)</c> so a lingering connection can never wedge the drop.
///
/// <para><b>The scratch connection string pools (#8231).</b> A test's connections and data sources on it reuse their
/// physical connections, where an unpooled string opened a socket per statement and left it in TIME_WAIT, until a leg of
/// live classes ran its runner out of ephemeral ports. The dispose clears this process's pools for the string before the
/// drop, so no idle pooled backend is left for the FORCE to terminate and no dead physical connection stays in the pool
/// behind it. The database's default <c>search_path</c> is set at mint, before any test connection exists: a pooled
/// physical connection keeps the session defaults its backend started with, so one opened before the test's
/// <c>MigrateAsync</c> set that default would resolve no bare table name on a later lease. The connection string itself
/// stays bare, as an operator's would be. Npgsql resets the rest of a session's state (its GUCs, role, temporary tables,
/// advisory locks, prepared statements) when a connection is returned, and the string does not turn that off. A test that
/// needs a session of its own (a backend it terminates, a session lock released by closing, a count of the database's
/// backends, state set in a physical connection initializer) says so with <c>Pooling = false</c> on its own string, and a
/// test that drops and recreates a database under one name clears that name's pool first. The factory's own statements on
/// a scratch database run unpooled, so the only connections in a scratch string's pool are the test's.</para>
///
/// <para><b>A scratch database must not outlive its run (#4981).</b> Each one that has the TimescaleDB extension
/// holds a background-worker slot for its scheduler, and a long-lived local cluster has only a few, so databases
/// left behind eventually fail unrelated tests with "limit of 8 exceeded". Three layers keep that from happening.
/// <list type="number">
/// <item>The drop on dispose is retried and a failure is reported, no longer swallowed.</item>
/// <item>Every database this process creates is remembered until its drop succeeds. Whatever is still remembered
/// when the process exits (a test that failed before it could dispose, a drop that kept failing) is dropped then,
/// and named on stderr together with the test that created it.</item>
/// <item>The first create against a cluster sweeps that cluster for databases a killed run left behind
/// (<see cref="ScratchDatabaseSweep"/>), because a killed process runs neither of the layers above. The sweep runs on
/// whatever cluster <c>DARLING_TEST_PG</c> names, and that is safe because it drops only a database whose name matches
/// the factory's anchored pattern, that is at least 30 minutes old and idle, and that is not its own, with a plain
/// <c>DROP DATABASE</c>.</item>
/// </list></para>
/// </summary>
internal sealed class ScratchPostgres : IAsyncDisposable
{
    private readonly string _adminConnectionString;

    public string DatabaseName { get; }

    public string ConnectionString { get; }

    /// <summary>
    /// The same store WITHOUT the session time-zone pin, so a session opened through it reports the database's own
    /// default zone. It exists for tests that must observe that default (e.g. to prove the product pin overrides it).
    /// </summary>
    public string UnpinnedConnectionString { get; }

    /// <summary>
    /// Whether TimescaleDB is enabled in this database (#6317). True by default wherever the cluster has the library
    /// preloaded; false when the test opted out with <c>plainPostgres: true</c>, or when the cluster cannot load it.
    /// </summary>
    public bool TimescaleEnabled { get; private set; }

    private ScratchPostgres(string adminConnectionString, string databaseName, string connectionString, string unpinnedConnectionString)
    {
        UnpinnedConnectionString = unpinnedConnectionString;
        _adminConnectionString = adminConnectionString;
        DatabaseName = databaseName;
        ConnectionString = connectionString;
    }

    /// <summary>
    /// Every database this process created and has not yet dropped: name to the connection string that drops it, and
    /// the test that created it. An entry leaves only when its drop succeeds.
    /// </summary>
    private static readonly ConcurrentDictionary<string, (string AdminConnectionString, string Creator)> Remembered = new();

    /// <summary>One start-of-run sweep per cluster per process, keyed by host and port.</summary>
    private static readonly ConcurrentDictionary<string, Lazy<Task>> Sweeps = new();

    /// <summary>Clusters (host and port) where enabling TimescaleDB failed once; the rest of the run creates plain databases there (#6317).</summary>
    private static readonly ConcurrentDictionary<string, bool> ClustersWithoutTimescale = new();

    private static int _exitDrainHooked;

    /// <summary>Drop attempts on dispose: a transient refusal (a session that has not finished closing) should not leak.</summary>
    private const int DropAttempts = 3;

    /// <summary>
    /// Mints the scratch database. <b>TimescaleDB is on by default (#6317)</b>, the way the product's store always runs
    /// it, so a read or write a test makes goes through the planner production uses. A plain table in a database that has
    /// the extension can still be planned with a TimescaleDB-only plan (#6234: a SkipScan failed with
    /// <c>ScanKey for skip qual not found</c> in production while the same statement passed on plain PostgreSQL), so the
    /// extension itself, not only a converted hypertable, is what the default mirrors.
    ///
    /// <para>The extension goes in right after <c>CREATE DATABASE</c>, into <c>public</c> (the database has no <c>collect</c>
    /// schema yet, and creating one first makes <c>MigrateAsync</c> take the store for an already-moved one), and BEFORE the
    /// first <c>MigrateAsync</c>: the template's for a default store, the test's own for an <paramref name="emptyStore"/>. That is the order of a
    /// restarted service (extension from the last start, then migrate), not of a brand-new store (migrate, then extension,
    /// which the shared live-postgres store keeps: see <see cref="LivePostgresStoreFixture"/>). The only migration that
    /// branches on the extension is V23, and with the extension present it converts <c>collection_log</c> to a hypertable a
    /// step early instead of leaving it to <c>EnsureCollectionLogHypertableAsync</c>. A test that needs the store without
    /// the extension, or needs that table plain, passes <paramref name="plainPostgres"/>.</para>
    ///
    /// <para>A cluster that lacks the library is handled by <see cref="LiveTimescaleProbe"/>: it enables on its own
    /// connection, because a failed <c>CREATE EXTENSION</c> terminates the backend, and returns false, and the database is
    /// then plain PostgreSQL, which is what those tests ran on before.</para>
    /// </summary>
    /// <param name="plainPostgres">Leave TimescaleDB off. Only for a test whose subject is the store WITHOUT the extension.
    /// The database is created from <c>template0</c>, so it carries no extension row the cluster's <c>template1</c> holds (the
    /// TimescaleDB image installs the extension into <c>template1</c>, and a database cloned from it would answer the product's
    /// <c>pg_extension</c> probes as a TimescaleDB store). Such a database is also empty, as <paramref name="emptyStore"/> describes.</param>
    /// <param name="emptyStore">Leave the database unmigrated (#7097). By default the database is a clone of a template
    /// this process migrated once (see <see cref="GetTemplateAsync"/>), so the test's own <c>MigrateAsync</c> is a no-op:
    /// the same schema, journal and jobs at about half the cost. Pass this when the test applies part of the ladder,
    /// stages a store shape before migrating, asserts what <c>MigrateAsync</c> applied or never migrates at all.</param>
    /// <param name="scheduler">Start TimescaleDB's scheduler in a clone of the template at once (#10745). TimescaleDB's launcher starts
    /// a scheduler in every database that allows connections whenever it next wakes (each <c>CREATE DATABASE</c> and <c>DROP DATABASE</c>
    /// on the cluster wakes it), so every clone gets one and its policy jobs run whatever this says. Off by default, which skips the wait
    /// on the launcher at create (#7430). Pass this when the test needs a job to run promptly: a job the scheduler must launch, a worker
    /// it must see, a run the scheduler must write to <c>job_stats</c>. Every drop of a TimescaleDB clone quiesces its jobs first (#5480),
    /// whatever this says. A store made with <paramref name="emptyStore"/> always has a scheduler, because its <c>CREATE EXTENSION</c> starts one.</param>
    /// <param name="cCollation">Create the database with <c>LC_COLLATE</c> and <c>LC_CTYPE</c> <c>C</c>, the collation a managed store is
    /// initialised with (<c>--locale=C</c>), so a test of text order sees byte order wherever the cluster's own default is a
    /// locale (#7550). The database is unmigrated, as with <paramref name="emptyStore"/>.</param>
    /// <param name="localeClause">The locale part of <c>CREATE DATABASE ... TEMPLATE template0 ENCODING 'UTF8'</c> (for example
    /// <c>LOCALE_PROVIDER icu ICU_LOCALE 'und' LC_COLLATE 'C' LC_CTYPE 'C'</c>), for a test that needs a database whose default text
    /// order is linguistic, not byte order (#11735). The caller builds it from names it read out of <c>pg_collation</c>. The database
    /// is unmigrated, as with <paramref name="emptyStore"/>.</param>
    public static async Task<ScratchPostgres> CreateAsync(
        string baseConnectionString, CancellationToken cancellationToken, bool plainPostgres = false, bool emptyStore = false,
        bool cCollation = false, bool scheduler = false, string? localeClause = null)
    {
        HookExitDrain();
        await SweepOncePerClusterAsync(baseConnectionString, cancellationToken);

        if (plainPostgres || emptyStore || cCollation || localeClause is not null)
        {
            return await CreateEmptyAsync(baseConnectionString, plainPostgres, CurrentTestName(), cancellationToken, cCollation, localeClause);
        }

        var template = await GetTemplateAsync(baseConnectionString, cancellationToken);
        ScratchPostgres clone;
        try
        {
            clone = await MintAsync(baseConnectionString, template.Name, CurrentTestName(), cancellationToken);
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.InvalidCatalogName)
        {
            /* Another process's start-of-run sweep dropped the template: to the sweep it is an idle factory-named database
               past AbandonedAfter, which is what a killed run's template must look like for the sweep to remove it. Only a
               process that outlives AbandonedAfter next to a younger one gets here, and one more build answers it. */
            ForgetTemplate(baseConnectionString, template.Name);
            template = await GetTemplateAsync(baseConnectionString, cancellationToken);
            clone = await MintAsync(baseConnectionString, template.Name, CurrentTestName(), cancellationToken);
        }

        clone.TimescaleEnabled = template.TimescaleEnabled;
        if (template.TimescaleEnabled && scheduler)
        {
            try
            {
                /* The launcher starts a scheduler in every clone when it next wakes (#10745). This starts it now, for a test that
                   needs a job to run promptly instead of after the launcher's next poll. */
                await using var connection = PerformanceMonitor.Darling.Storage.PostgresTlsChainPolicy.CreateConnection(Unpooled(clone.ConnectionString));
                await connection.OpenAsync(cancellationToken);
                await StartSchedulerAsync(connection, cancellationToken);
            }
            catch
            {
                await TryDropAsync(baseConnectionString, clone.DatabaseName);
                throw;
            }
        }

        return clone;
    }

    /// <summary>
    /// Starts TimescaleDB's scheduler in the connection's database and waits until it has read its job list (#13945). A job added
    /// while the scheduler still reads the list can be missed for good: it clears its "list changed" flag after the read.
    /// </summary>
    internal static async Task StartSchedulerAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        object? started;
        await using (var start = new NpgsqlCommand("SELECT _timescaledb_functions.start_background_workers()", connection))
        {
            /* The call waits on TimescaleDB's launcher, which starts schedulers one at a time. With a parallel suite
               cloning databases on one cluster, a wait past Npgsql's default 30 seconds failed a test that had nothing
               to do with the scheduler (#7430). A slow start is not this fixture's question. */
            start.CommandTimeout = 120;
            started = await start.ExecuteScalarAsync(cancellationToken);
        }

        /* The scheduler reports idle for the first time after it has read the list and cleared the flag. */
        await using var idle = new NpgsqlCommand(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() "
            + "AND backend_type = 'TimescaleDB Background Worker Scheduler' AND state = 'idle')", connection);
        await TestWait.UntilAsync(
            async () => (bool)(await idle.ExecuteScalarAsync(cancellationToken))!,
            $"the TimescaleDB scheduler of {connection.Database} to read its job list (start_background_workers answered {started}, and the state shows only with track_activities on)",
            TimeSpan.FromSeconds(120), cancellationToken);
    }

    /// <summary>An empty database: <c>CREATE DATABASE</c>, then the extension unless <paramref name="plainPostgres"/>.</summary>
    private static async Task<ScratchPostgres> CreateEmptyAsync(
        string baseConnectionString, bool plainPostgres, string creator, CancellationToken cancellationToken, bool cCollation = false,
        string? localeClause = null)
    {
        var scratch = await MintAsync(baseConnectionString, template: null, creator, cancellationToken, cCollation, plainPostgres, localeClause: localeClause);
        var clusterKey = ClusterKey(baseConnectionString);
        if (!plainPostgres && !ClustersWithoutTimescale.ContainsKey(clusterKey))
        {
            try
            {
                scratch.TimescaleEnabled = await LiveTimescaleProbe.TryEnableAsync(Unpooled(scratch.ConnectionString), cancellationToken);
                if (!scratch.TimescaleEnabled)
                {
                    /* The cluster cannot load the library: do not pay a failed CREATE EXTENSION (it ends the backend) per database. */
                    ClustersWithoutTimescale[clusterKey] = true;
                }
            }
            catch
            {
                await TryDropAsync(baseConnectionString, scratch.DatabaseName);
                throw;
            }
        }

        return scratch;
    }

    /// <summary>Runs <c>CREATE DATABASE</c>, from <paramref name="template"/> when one is named, from <c>template0</c> for a
    /// <paramref name="cCollation"/> or <paramref name="plainPostgres"/> database, and returns its handle.</summary>
    internal static async Task<ScratchPostgres> MintAsync(
        string baseConnectionString, string? template, string creator, CancellationToken cancellationToken, bool cCollation = false,
        bool plainPostgres = false, Action<string>? holderReport = null, string? localeClause = null)
    {
        /* The factory's pattern (prefix, creation stamp, 12 hex): safe to interpolate as a quoted identifier. */
        var databaseName = ScratchDatabaseSweep.NewName(DateTime.UtcNow);

        /* Remembered BEFORE the create, so a failure or cancellation anywhere after it still has a drop queued; the
           exit drain uses IF EXISTS, so a name whose create never ran costs nothing. */
        Remembered[databaseName] = (baseConnectionString, creator);

        try
        {
            await using var admin = await LeaseAdminAsync(UnpooledAdminConnectionString(baseConnectionString), cancellationToken);
            await using var create = new NpgsqlCommand(
                /* STRATEGY = FILE_COPY (#10745): PostgreSQL 15 and later default to WAL_LOG, which writes every page of the template
                   to WAL. On the CI configuration (fsync off) a file copy plus its two checkpoints measured 25 to 30% faster per
                   clone, and the drop that follows is cheaper too, because the checkpoint already flushed the clone's pages. */
                template is not null ? $"CREATE DATABASE \"{databaseName}\" TEMPLATE \"{template}\" STRATEGY = FILE_COPY"
                : localeClause is not null ? $"CREATE DATABASE \"{databaseName}\" TEMPLATE template0 ENCODING 'UTF8' {localeClause}"
                : cCollation ? $"CREATE DATABASE \"{databaseName}\" TEMPLATE template0 ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C'"
                : plainPostgres ? $"CREATE DATABASE \"{databaseName}\" TEMPLATE template0"
                : $"CREATE DATABASE \"{databaseName}\"",
                admin.Connection);
            /* CREATE DATABASE ... TEMPLATE waits for the cluster to finish other databases' creates and drops, and with a
               parallel suite on one cluster it ran past Npgsql's default 30 seconds and failed a test whose question was not
               the create (#8699). The scheduler start call in StartSchedulerAsync allows 120 seconds for the same reason. */
            create.CommandTimeout = 120;
            try
            {
                await create.ExecuteNonQueryAsync(cancellationToken);
            }
            catch (PostgresException ex) when (template is not null && ex.SqlState == PostgresErrorCodes.ObjectInUse)
            {
                /* 55006 (#10274): a session is connected to the template. PostgreSQL waits about 5 seconds for it to leave
                   before it refuses, so the holder is no passing backend. Name it, so the failure says who it was, and write
                   the same text to the test output so a CI log names the holder even when the retry below succeeds. */
                var first = await DescribeTemplateHoldersAsync(admin.Connection, template);
                (holderReport ?? Report)($"CREATE DATABASE \"{databaseName}\" TEMPLATE \"{template}\" was refused with 55006 (#10274). Sessions in the template: {first}");

                /* A store template is closed with ALLOW_CONNECTIONS false once built. That keeps new sessions out but does not
                   end one already in, and no test uses a closed template except to clone it, so a session found in a closed
                   template is a stray, whoever holds it. End it and clone once more. The second try also covers an autovacuum
                   worker that started again during PostgreSQL's own wait. An open source (datallowconn true) is another test's
                   live database: its sessions are never ended here. */
                var retried = false;
                string? second = null;
                PostgresException? thrown = ex;
                if (!await TemplateAllowsConnectionsAsync(admin.Connection, template, cancellationToken))
                {
                    retried = true;
                    await EndTemplateSessionsAsync(admin.Connection, template, cancellationToken);
                    try
                    {
                        await create.ExecuteNonQueryAsync(cancellationToken);
                        thrown = null;
                    }
                    catch (PostgresException again) when (again.SqlState == PostgresErrorCodes.ObjectInUse)
                    {
                        second = await DescribeTemplateHoldersAsync(admin.Connection, template);
                        thrown = again;
                    }
                }

                if (thrown is not null)
                {
                    throw new InvalidOperationException(
                        $"CREATE DATABASE \"{databaseName}\" TEMPLATE \"{template}\" failed with 55006. Sessions in the template: {first}"
                        + (retried ? $" After ending them and creating again it failed with 55006 again. Sessions in the template then: {second}"
                                   : " The template allows connections, so its sessions were left alone."),
                        thrown);
                }
            }

            /* The store's database-default search_path, set before any test connection exists (#8231). MigrateAsync sets the
               same default, idempotently, but a pooled physical connection keeps the session defaults its backend started
               with, so a connection a test opened before its MigrateAsync ran would resolve no bare table name on a later
               lease. Set here, every backend of the database starts with it. The connection string itself stays bare, as an
               operator's would be: a test that must see no default resets it on the database. */
            await using var searchPath = new NpgsqlCommand(
                $"ALTER DATABASE \"{databaseName}\" SET search_path = {PerformanceMonitor.Darling.Storage.PgSchemaGenerator.SearchPath}",
                admin.Connection);
            await searchPath.ExecuteNonQueryAsync(cancellationToken);
        }
        catch
        {
            await TryDropAsync(baseConnectionString, databaseName);
            throw;
        }

        /* Pooled: see the class summary. */
        var builder = new NpgsqlConnectionStringBuilder(baseConnectionString)
        {
            Database = databaseName,
        };

        /* The base string can already carry the session pin (LiveStoreSessionTimeZone adds it to DARLING_TEST_PG),
           so the unpinned string drops it. */
        builder.Remove("Timezone");

        /* Pinned to UTC the way every product store connection is, so a cluster whose default zone is behind UTC
           cannot skew timestamp round trips (a chunk's range_end read back through a ::timestamp cast). Only the time zone:
           a scratch store resolves names through the path its own database has. */
        return new ScratchPostgres(
            baseConnectionString,
            databaseName,
            builder.ConnectionString + ";Timezone=UTC",
            builder.ConnectionString);
    }

    /// <summary>Whether <paramref name="template"/> accepts connections (<c>pg_database.datallowconn</c>). A store template is closed
    /// once built (#10274), so false is how a closed template is told from a live database another test holds.</summary>
    private static async Task<bool> TemplateAllowsConnectionsAsync(NpgsqlConnection admin, string template, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("SELECT datallowconn FROM pg_database WHERE datname = $1", admin);
        command.Parameters.AddWithValue(template);
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>Ends every session in <paramref name="template"/> and waits up to 10 seconds for pg_stat_activity to show none
    /// (#10274). A session that is still listed after that is left for the create to refuse again.</summary>
    private static async Task EndTemplateSessionsAsync(NpgsqlConnection admin, string template, CancellationToken cancellationToken)
    {
        await using (var terminate = new NpgsqlCommand(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()", admin))
        {
            terminate.Parameters.AddWithValue(template);
            await using var reader = await terminate.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
            }
        }

        var started = TimeProvider.System.GetTimestamp();
        while (TimeProvider.System.GetElapsedTime(started) < TimeSpan.FromSeconds(10))
        {
            await using var left = new NpgsqlCommand("SELECT count(*) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()", admin);
            left.Parameters.AddWithValue(template);
            if (Convert.ToInt64(await left.ExecuteScalarAsync(cancellationToken)) == 0)
            {
                return;
            }

            await Task.Delay(100, cancellationToken);
        }
    }

    /// <summary>The <c>pg_stat_activity</c> rows of <paramref name="template"/>, one line each, for a 55006 message. Never throws:
    /// the diagnostic must not hide the failure it describes.</summary>
    private static async Task<string> DescribeTemplateHoldersAsync(NpgsqlConnection admin, string template)
    {
        try
        {
            await using var command = new NpgsqlCommand(
                "SELECT pid, usename, application_name, backend_type, state, left(query, 120) FROM pg_stat_activity WHERE datname = $1",
                admin);
            command.Parameters.AddWithValue(template);
            await using var reader = await command.ExecuteReaderAsync();
            var rows = new List<string>();
            while (await reader.ReadAsync())
            {
                rows.Add(string.Join(" | ", Enumerable.Range(0, reader.FieldCount).Select(i => reader.IsDBNull(i) ? "(null)" : Convert.ToString(reader.GetValue(i)))));
            }

            return rows.Count == 0 ? "none listed (gone since the refusal)." : string.Join("; ", rows.Select(r => $"[{r}]"));
        }
        catch (Exception ex)
        {
            return $"could not be read ({ex.GetType().Name}: {ex.Message}).";
        }
    }

    /// <summary>The migrated database a process clones, and whether it has TimescaleDB. See <see cref="GetTemplateAsync"/>.</summary>
    internal sealed record StoreTemplate(string Name, bool TimescaleEnabled);

    /// <summary>
    /// The creator the exit drain sees for a template. A template is meant to live until the process exits, so unlike a
    /// test's database, its drop there is not a leak to report.
    /// </summary>
    private const string TemplateCreator = "this process's store template";

    /// <summary>
    /// One template per cluster, role and application name in this process. Evicted when its build fails or the database
    /// goes. The application name is there for a test that drops a template: its own name gets it one no parallel test clones.
    /// </summary>
    private static readonly ConcurrentDictionary<string, Lazy<Task<StoreTemplate>>> Templates = new();

    private static string TemplateKey(string baseConnectionString)
    {
        var builder = new NpgsqlConnectionStringBuilder(baseConnectionString);
        return $"{ClusterKey(baseConnectionString)}:{builder.Username}:{builder.ApplicationName}";
    }

    /// <summary>
    /// The template this process clones for this cluster and role, built on first use (#7097). Migrating every store
    /// was the largest part of a store's cost: a clone with its no-op <c>MigrateAsync</c> took 2.4 s where the build took
    /// 5.6 s, and 1.3 s against 2.7 s with four running at once.
    ///
    /// <para><b>Per process, not per cluster.</b> Test processes that share a cluster can be different builds with
    /// different ladders, so a shared template would need a build key and a lock across processes, to save about 5 s
    /// per process. A process drops its own template at exit, and the start-of-run sweep removes a killed run's.</para>
    ///
    /// <para><b>Closed, not marked a template.</b> A clone fails if any session is in the source, and TimescaleDB keeps a
    /// scheduler in every database with the extension. So the build stops the scheduler and sets
    /// <c>ALLOW_CONNECTIONS false</c>: the launcher skips such a database, and nothing can connect later. It does not set
    /// <c>IS_TEMPLATE</c>: the role that clones is the owner, which does not need it, and <c>DROP DATABASE</c> and the
    /// sweep refuse or skip a database that has it, so a killed run's template would stay.</para>
    ///
    /// <para><b>What a clone does not inherit.</b> <c>CREATE DATABASE</c> copies neither the database's own settings nor
    /// its grants; the factory sets the database-default <c>search_path</c> itself at mint (see <see cref="MintAsync"/>), and
    /// the grants arrive with the test's <c>MigrateAsync</c>, just as they do on a fresh store. Rows a rung stamps with
    /// <c>now()</c> carry the template's time, and a rung's random row is the
    /// same in every clone (<c>config.pseudonym_key</c>). A test that depends on either passes <c>emptyStore</c>.</para>
    /// </summary>
    internal static async Task<StoreTemplate> GetTemplateAsync(string baseConnectionString, CancellationToken cancellationToken)
    {
        var key = TemplateKey(baseConnectionString);

        /* The build runs on no caller's token: the test that happens to start it being cancelled must not fail the
           others waiting on it. */
        var build = Templates.GetOrAdd(key, _ => new Lazy<Task<StoreTemplate>>(() => BuildTemplateAsync(baseConnectionString)));
        try
        {
            return await build.Value.WaitAsync(cancellationToken);
        }
        catch when (build.Value.IsFaulted)
        {
            /* Not cached: a refused connection would otherwise fail every test left in the process. */
            Templates.TryRemove(new KeyValuePair<string, Lazy<Task<StoreTemplate>>>(key, build));
            throw;
        }
    }

    private static void ForgetTemplate(string baseConnectionString, string templateName)
    {
        var key = TemplateKey(baseConnectionString);
        if (Templates.TryGetValue(key, out var build)
            && build.Value.IsCompletedSuccessfully
            && build.Value.Result.Name == templateName)
        {
            Templates.TryRemove(new KeyValuePair<string, Lazy<Task<StoreTemplate>>>(key, build));
        }
    }

    /// <summary>
    /// #10541: takes back every grant the ladder made in the template to a role other than the builder. Several rungs grant
    /// to <c>viewer</c> and <c>mcp</c> only when those cluster-wide roles exist, so a template built while a test had them
    /// in place held grants to them. Every clone then carried those grants, and the template, which lives until the process
    /// exits, kept the roles from being dropped: CI's final phase runs the cluster-role classes in a fresh process, its first
    /// class created <c>mcp</c> and <c>viewer</c> before its first store built the template, and its DROP ROLE failed with
    /// 2BP01. Revoked here, a template is the same whichever roles exist when it is built, as it is when none do. A role the
    /// builder may not act for is left as it was.
    ///
    /// <para><b>Database-local on purpose.</b> <c>DROP OWNED BY</c> also revokes the role's privileges on shared objects
    /// (databases, tablespaces, parameters) across the whole cluster. A cluster that hosts a live store, or whose other
    /// tests grant CONNECT on their own database, lost those grants on every template build, and a concurrent test in
    /// another process could see it happen. So this revokes by object kind inside the template: tables, sequences and
    /// routines of every non-system schema (TimescaleDB's <c>_timescaledb_*</c> schemas included), the schemas, the
    /// template database's own ACL, and the template's default privileges. A role left with any ACL row in the template
    /// after that holds a kind of object not listed here, and the build fails naming it instead of passing quietly.</para>
    /// </summary>
    internal static async Task RevokeRoleGrantsAsync(NpgsqlConnection template)
    {
        const string TemplateAclRows =
            """
            d.refclassid = 'pg_catalog.pg_authid'::pg_catalog.regclass
            AND d.deptype = 'a'
            AND (d.dbid = (SELECT oid FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database())
                 OR (d.dbid = 0
                     AND d.classid = 'pg_catalog.pg_database'::pg_catalog.regclass
                     AND d.objid = (SELECT oid FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database())))
            """;

        var roles = new List<string>();
        await using (var find = new NpgsqlCommand(
            $"""
            SELECT DISTINCT r.rolname
            FROM pg_catalog.pg_shdepend AS d
            JOIN pg_catalog.pg_roles AS r ON r.oid = d.refobjid
            WHERE {TemplateAclRows}
              AND r.rolname <> current_user
              AND pg_catalog.pg_has_role(current_user, r.oid, 'USAGE')
            """, template))
        await using (var reader = await find.ExecuteReaderAsync())
        {
            while (await reader.ReadAsync())
            {
                roles.Add(reader.GetString(0));
            }
        }

        if (roles.Count == 0)
        {
            return;
        }

        string database;
        await using (var name = new NpgsqlCommand("SELECT pg_catalog.current_database()", template))
        {
            database = (string)(await name.ExecuteScalarAsync())!;
        }

        var schemas = new List<string>();
        await using (var find = new NpgsqlCommand(
            "SELECT nspname FROM pg_catalog.pg_namespace WHERE left(nspname, 3) <> 'pg_' AND nspname <> 'information_schema' ORDER BY nspname",
            template))
        await using (var reader = await find.ExecuteReaderAsync())
        {
            while (await reader.ReadAsync())
            {
                schemas.Add(reader.GetString(0));
            }
        }

        foreach (var role in roles)
        {
            var quotedRole = QuoteIdentifier(role);
            foreach (var schema in schemas)
            {
                var quotedSchema = QuoteIdentifier(schema);
                await using var revoke = new NpgsqlCommand(
                    $"REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA {quotedSchema} FROM {quotedRole};"
                    + $"REVOKE ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA {quotedSchema} FROM {quotedRole};"
                    + $"REVOKE ALL PRIVILEGES ON ALL ROUTINES IN SCHEMA {quotedSchema} FROM {quotedRole};"
                    + $"REVOKE ALL PRIVILEGES ON SCHEMA {quotedSchema} FROM {quotedRole}",
                    template);
                await revoke.ExecuteNonQueryAsync();
            }

            await using (var revokeDatabase = new NpgsqlCommand(
                $"REVOKE ALL PRIVILEGES ON DATABASE {QuoteIdentifier(database)} FROM {quotedRole}", template))
            {
                await revokeDatabase.ExecuteNonQueryAsync();
            }

            var defaults = new List<string>();
            await using (var find = new NpgsqlCommand(
                """
                SELECT pg_catalog.pg_get_userbyid(a.defaclrole), n.nspname, a.defaclobjtype
                FROM pg_catalog.pg_default_acl AS a
                LEFT JOIN pg_catalog.pg_namespace AS n ON n.oid = a.defaclnamespace
                WHERE EXISTS (
                    SELECT 1 FROM pg_catalog.aclexplode(a.defaclacl) AS x
                    WHERE x.grantee = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = $1))
                  AND pg_catalog.pg_has_role(current_user, a.defaclrole, 'USAGE')
                """, template))
            {
                find.Parameters.AddWithValue(role);
                await using var reader = await find.ExecuteReaderAsync();
                while (await reader.ReadAsync())
                {
                    var kind = reader.GetChar(2) switch
                    {
                        'r' => "TABLES",
                        'S' => "SEQUENCES",
                        'f' => "FUNCTIONS",
                        'T' => "TYPES",
                        'n' => "SCHEMAS",
                        var other => throw new InvalidOperationException($"Template default privileges of role {role} hold an object type this cleanup does not know ('{other}')."),
                    };
                    var inSchema = reader.IsDBNull(1) ? string.Empty : $" IN SCHEMA {QuoteIdentifier(reader.GetString(1))}";
                    defaults.Add($"ALTER DEFAULT PRIVILEGES FOR ROLE {QuoteIdentifier(reader.GetString(0))}{inSchema} REVOKE ALL ON {kind} FROM {quotedRole}");
                }
            }

            foreach (var statement in defaults)
            {
                await using var revokeDefault = new NpgsqlCommand(statement, template);
                await revokeDefault.ExecuteNonQueryAsync();
            }

            var left = new List<string>();
            await using (var check = new NpgsqlCommand(
                $"""
                SELECT pg_catalog.pg_describe_object(d.classid, d.objid, d.objsubid)
                FROM pg_catalog.pg_shdepend AS d
                WHERE {TemplateAclRows}
                  AND d.refobjid = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = $1)
                """, template))
            {
                check.Parameters.AddWithValue(role);
                await using var reader = await check.ExecuteReaderAsync();
                while (await reader.ReadAsync())
                {
                    left.Add(reader.GetString(0));
                }
            }

            if (left.Count > 0)
            {
                throw new InvalidOperationException(
                    $"The store template still holds grants to role {role} after the revokes (#10541): {string.Join("; ", left)}. "
                    + "The cleanup revokes tables, sequences, routines, schemas, the database and default privileges, so a grant on another kind of object needs its own revoke in ScratchPostgres.RevokeRoleGrantsAsync.");
            }
        }
    }

    private static string QuoteIdentifier(string identifier) => "\"" + identifier.Replace("\"", "\"\"") + "\"";

    /// <summary>
    /// Makes an UPDATE that changes the time column of a hypertable row (<c>collection_time</c> in most tables) fail in every test store. TimescaleDB refuses
    /// one only when the new time is in another chunk (23514), so a test that does it would fail only near midnight UTC.
    /// </summary>
    private static async Task RefuseMovedRowsAsync(NpgsqlConnection connection)
    {
        var sql = new System.Text.StringBuilder($@"
CREATE FUNCTION public.test_refuse_moved_row() RETURNS trigger LANGUAGE plpgsql AS $body$
BEGIN
    RAISE EXCEPTION 'An UPDATE may not change the time column of %.%: a hypertable row cannot move to another chunk. Use {nameof(DarlingMcpTestData)}.{nameof(DarlingMcpTestData.MoveRowsAsync)}.', TG_TABLE_SCHEMA, TG_TABLE_NAME;
END
$body$;
REVOKE EXECUTE ON FUNCTION public.test_refuse_moved_row() FROM PUBLIC;");
        foreach (var (table, time) in PerformanceMonitor.Darling.Storage.TimescaleSupport.HypertableTables
            .Select(t => (Name: t.TargetTable, Time: t.PrefixTimeColumnName)).Append((Name: "collection_log", Time: "collection_time")))
        {
            sql.Append($@"
CREATE TRIGGER test_refuse_moved_row BEFORE UPDATE OF {time} ON collect.{QuoteIdentifier(table)}
FOR EACH ROW WHEN (OLD.{time} IS DISTINCT FROM NEW.{time}) EXECUTE FUNCTION public.test_refuse_moved_row();");
        }

        await using var command = new NpgsqlCommand(sql.ToString(), connection);
        await command.ExecuteNonQueryAsync();
    }

    private static async Task<StoreTemplate> BuildTemplateAsync(string baseConnectionString)
    {
        var template = await CreateEmptyAsync(baseConnectionString, plainPostgres: false, TemplateCreator, CancellationToken.None);
        try
        {
            await using (var connection = PerformanceMonitor.Darling.Storage.PostgresTlsChainPolicy.CreateConnection(Unpooled(template.ConnectionString)))
            {
                await connection.OpenAsync();
                await PerformanceMonitor.Darling.Storage.PgMigrations.MigrateAsync(connection);
                await RefuseMovedRowsAsync(connection);
                await RevokeRoleGrantsAsync(connection);
                if (template.TimescaleEnabled)
                {
                    /* The answer is not checked: a cluster whose launcher is off answers false and has no scheduler. One left behind
                       after a false answer (the launcher's queue was full) is named by the refused clone (55006). */
                    await StopSchedulerAsync(connection, CancellationToken.None);
                }
            }

            await using var admin = await LeaseAdminAsync(UnpooledAdminConnectionString(baseConnectionString), CancellationToken.None);
            await using var close = new NpgsqlCommand($"ALTER DATABASE \"{template.DatabaseName}\" WITH ALLOW_CONNECTIONS false", admin.Connection);
            await close.ExecuteNonQueryAsync();
        }
        catch
        {
            await TryDropAsync(baseConnectionString, template.DatabaseName);
            throw;
        }

        return new StoreTemplate(template.DatabaseName, template.TimescaleEnabled);
    }

    /// <summary>
    /// Drops the database, retrying a transient refusal. A drop that still fails is reported and the database stays
    /// remembered for the exit drain; it does not fail the test, because failing a passing test in its cleanup would
    /// invert the signal, and the layers behind this one still remove it.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        ClearPools();
        for (var attempt = 1; attempt <= DropAttempts; attempt++)
        {
            try
            {
                await DropAsync(_adminConnectionString, DatabaseName);
                return;
            }
            catch (Exception ex) when (attempt < DropAttempts)
            {
                Report($"Scratch database {DatabaseName}: drop attempt {attempt} of {DropAttempts} failed ({ex.GetType().Name}: {ex.Message}); retrying.");
                await Task.Delay(TimeSpan.FromMilliseconds(250 * attempt));
            }
            catch (Exception ex)
            {
                Report($"Scratch database {DatabaseName}: drop failed after {DropAttempts} attempts ({ex.GetType().Name}: {ex.Message}); it stays queued for the exit drain.");
            }
        }
    }

    /// <summary>
    /// Closes this process's idle pooled connections on both scratch strings and dooms the ones a test still holds, so they
    /// close when returned. Before the drop: an idle pooled backend would otherwise be what <c>WITH (FORCE)</c> terminates,
    /// and its physical connection would then sit dead in the pool. A data source a test built on the string has a pool of
    /// its own, which its dispose clears.
    /// </summary>
    private void ClearPools()
    {
        using var pinned = new NpgsqlConnection(ConnectionString);
        NpgsqlConnection.ClearPool(pinned);
        using var unpinned = new NpgsqlConnection(UnpinnedConnectionString);
        NpgsqlConnection.ClearPool(unpinned);
    }

    /// <summary>
    /// <paramref name="connectionString"/> with pooling off, for the factory's own statements on a scratch database (a
    /// clone's scheduler start, the template's build, the extension probe). Each is one statement on a database no test has
    /// touched yet, and a pooled one would leave an idle backend, named after the base string, in the pool the test's first
    /// connection then draws from, and in the template's case a session the clone would refuse to copy from.
    /// </summary>
    private static string Unpooled(string connectionString) =>
        new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString;

    /// <summary>True while this process still has a drop pending for <paramref name="databaseName"/>.</summary>
    internal static bool IsRemembered(string databaseName) => Remembered.ContainsKey(databaseName);

    /// <summary>
    /// Drops the named databases if this process still remembers them, as the exit drain does for everything left.
    /// Exposed by name so a test can prove the drain on a database it leaked on purpose without dropping the databases
    /// that other tests, running in parallel, are still using.
    /// </summary>
    internal static async Task DropRememberedAsync(params string[] databaseNames)
    {
        foreach (var name in databaseNames)
        {
            if (Remembered.TryGetValue(name, out var entry))
            {
                await DropAsync(entry.AdminConnectionString, name);
            }
        }
    }

    /// <summary>
    /// Forgets every pending drop made through <paramref name="baseConnectionString"/>. For a test that mints through a
    /// connection string that can never create a database (so none exists), where the exit drain's drop would only fail
    /// and report a leak.
    /// </summary>
    internal static void ForgetRememberedFor(string baseConnectionString)
    {
        foreach (var (name, entry) in Remembered.ToArray())
        {
            if (entry.AdminConnectionString == baseConnectionString)
            {
                Remembered.TryRemove(name, out _);
            }
        }
    }

    /// <summary>
    /// <c>CREATE EXTENSION IF NOT EXISTS pg_stat_statements</c> in a TimescaleDB scratch database, then
    /// <see cref="StopSchedulerAsync"/>. The stop needs no wait for a scheduler that is still to come: the launcher keeps a
    /// stopped database stopped, also one it has started no scheduler for yet.
    /// </summary>
    internal static async Task CreatePgStatStatementsAndStopSchedulerAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using (var create = new NpgsqlCommand("CREATE EXTENSION IF NOT EXISTS pg_stat_statements", connection))
        {
            await create.ExecuteNonQueryAsync(cancellationToken);
        }

        await StopSchedulerAsync(connection, cancellationToken);
    }

    /// <summary>How long one stop may wait for its answer before <see cref="StopSchedulerAsync"/> sends the next.</summary>
    private static readonly TimeSpan SchedulerStopSendTimeout = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Stops the TimescaleDB scheduler of <paramref name="connection"/>'s database and returns true once none is left, or false when no
    /// launcher took the stop (#12984). The launcher can miss the wake-up of a stop that arrives while it starts a scheduler, so a stop
    /// with no answer is sent again on a new connection until <paramref name="limit"/>. <paramref name="send"/> is a test seam.
    /// </summary>
    internal static async Task<bool> StopSchedulerAsync(
        NpgsqlConnection connection, CancellationToken cancellationToken, TimeSpan? limit = null,
        Func<NpgsqlConnection, CancellationToken, Task<bool>>? send = null)
    {
        send ??= SendSchedulerStopAsync;
        var total = limit ?? TimeSpan.FromSeconds(120);
        var started = TimeProvider.System.GetTimestamp();
        for (var sends = 1; ; sends++)
        {
            Exception? noAnswer = null;
            try
            {
                /* CloneWith keeps the password and the TLS callback, which the connection string alone does not carry. */
                await using var fresh = connection.CloneWith(Unpooled(connection.ConnectionString));
                await fresh.OpenAsync(cancellationToken);
                if (!await send(fresh, cancellationToken))
                {
                    return false;
                }
            }
            catch (NpgsqlException ex) when (ex.InnerException is TimeoutException)
            {
                noAnswer = ex;
            }

            if (noAnswer is null && await SchedulerCountAsync(connection, cancellationToken) == 0)
            {
                return true;
            }

            if (TimeProvider.System.GetElapsedTime(started) >= total)
            {
                throw new TimeoutException(
                    $"The TimescaleDB scheduler of database {connection.Database} was not stopped after {sends} stop(s) in {total.TotalSeconds:F0} s (#12984); "
                    + (noAnswer is null ? "the last stop was answered but a scheduler is still there. " : "the last stop got no answer. ")
                    + $"pg_stat_activity: {await DescribeSchedulerSessionsAsync(connection)}",
                    noAnswer);
            }

            if (noAnswer is null)
            {
                await Task.Delay(100, cancellationToken);
            }
        }
    }

    /// <summary>Sends one stop on <paramref name="connection"/> and returns the launcher's answer.</summary>
    internal static async Task<bool> SendSchedulerStopAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection)
        {
            CommandTimeout = (int)SchedulerStopSendTimeout.TotalSeconds,
        };
        return (bool)(await stop.ExecuteScalarAsync(cancellationToken))!;
    }

    /// <summary>How many TimescaleDB schedulers run in <paramref name="connection"/>'s database.</summary>
    private static async Task<long> SchedulerCountAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var count = new NpgsqlCommand(
            "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
            "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", connection);
        return (long)(await count.ExecuteScalarAsync(cancellationToken))!;
    }

    /// <summary>The sessions of <paramref name="connection"/>'s database and every TimescaleDB launcher and scheduler, one entry
    /// each. Never throws: the diagnostic must not hide the failure it describes.</summary>
    private static async Task<string> DescribeSchedulerSessionsAsync(NpgsqlConnection connection)
    {
        try
        {
            await using var command = new NpgsqlCommand(
                """
                SELECT pg_catalog.concat_ws(' | ', pid, datname, backend_type, state, wait_event_type, wait_event, pg_catalog.left(query, 120))
                FROM pg_catalog.pg_stat_activity
                WHERE datname = pg_catalog.current_database() OR backend_type LIKE 'TimescaleDB%'
                """, connection);
            await using var reader = await command.ExecuteReaderAsync();
            var rows = new List<string>();
            while (await reader.ReadAsync())
            {
                rows.Add($"[{reader.GetString(0)}]");
            }

            return string.Join("; ", rows);
        }
        catch (Exception ex)
        {
            return $"could not be read ({ex.GetType().Name}: {ex.Message}).";
        }
    }

    /// <summary>Total time <see cref="QuiesceTimescaleJobsAsync"/> may spend before it lets the drop go ahead.</summary>
    internal static readonly TimeSpan QuiesceCap = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Unschedules every TimescaleDB job in <paramref name="databaseName"/>, then waits (up to
    /// <see cref="QuiesceCap"/>) for the job workers already running there to finish, so the
    /// <c>DROP DATABASE ... WITH (FORCE)</c> that follows does not SIGTERM a policy worker mid-run. CI saw the
    /// PostgreSQL postmaster log "terminated by exception 0xC0000005" for a TimescaleDB worker, twice, both times
    /// with a scratch-database FORCE drop in flight (PR #5480); no worker is running in the dropped database
    /// once this returns, so the drop has nothing to kill.
    /// <para>Best-effort and bounded: it never throws, never fails a test, and never skips the drop. A caller's
    /// <paramref name="cancellationToken"/> ends it early too, without a message (the exit drain passes its deadline). A database
    /// without the extension, or one already gone, returns at once. It does NOT call
    /// <c>_timescaledb_functions.stop_background_workers()</c>, which SIGTERMs running jobs, the very kill this
    /// avoids.</para>
    /// </summary>
    internal static async Task QuiesceTimescaleJobsAsync(string adminConnectionString, string databaseName, CancellationToken cancellationToken = default)
    {
        using var cap = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        cap.CancelAfter(QuiesceCap);
        try
        {
            var scratchBuilder = new NpgsqlConnectionStringBuilder(adminConnectionString)
            {
                Database = databaseName,
                Pooling = false,
                Timeout = 5,
            };
            var adminBuilder = new NpgsqlConnectionStringBuilder(adminConnectionString) { Pooling = false, Timeout = 5 };

            await using (var scratch = PerformanceMonitor.Darling.Storage.PostgresTlsChainPolicy.CreateConnection(scratchBuilder.ConnectionString))
            {
                await scratch.OpenAsync(cap.Token);
                await using var probe = new NpgsqlCommand("SELECT to_regclass('_timescaledb_config.bgw_job') IS NOT NULL", scratch);
                if (!(bool)(await probe.ExecuteScalarAsync(cap.Token))!)
                {
                    return;
                }

                await using var unschedule = new NpgsqlCommand(
                    "SELECT alter_job(job_id, scheduled => false) FROM timescaledb_information.jobs", scratch);
                await unschedule.ExecuteNonQueryAsync(cap.Token);
            }

            await using var admin = PerformanceMonitor.Darling.Storage.PostgresTlsChainPolicy.CreateConnection(adminBuilder.ConnectionString);
            await admin.OpenAsync(cap.Token);
            /* Two empty polls in a row: a worker the scheduler registered just before the unschedule can still be
               starting up and not yet show in pg_stat_activity on the first look. */
            var emptyPolls = 0;
            while (!cap.IsCancellationRequested)
            {
                emptyPolls = await JobWorkerCountAsync(admin, databaseName, cap.Token) == 0 ? emptyPolls + 1 : 0;
                if (emptyPolls >= 2)
                {
                    return;
                }

                await Task.Delay(TimeSpan.FromMilliseconds(100), cap.Token);
            }
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.InvalidCatalogName)
        {
            /* The database is already gone: nothing to quiesce, and the drop below is IF EXISTS. */
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.ObjectNotInPrerequisiteState)
        {
            /* ALLOW_CONNECTIONS false, which only a store template has (#7097): no scheduler, and so no job worker, runs there. */
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            /* The caller's own deadline (the exit drain's), not the cap: the caller decides whether the drop still runs. */
        }
        catch (Exception ex)
        {
            /* The cap, a missing database or a refused connect all land here. The drop that follows is the
               test's cleanup and it still runs; the retries behind it are unchanged. */
            Console.Error.WriteLine($"Scratch database {databaseName}: TimescaleDB jobs not quiesced before the drop ({ex.GetType().Name}: {ex.Message}).");
        }
    }

    /// <summary>
    /// How many TimescaleDB job workers (and any other non-client, non-scheduler, non-autovacuum backend) are
    /// attached to <paramref name="databaseName"/>. Job workers show up as e.g. <c>Retention Policy [1038]</c>.
    /// </summary>
    internal static async Task<long> JobWorkerCountAsync(NpgsqlConnection admin, string databaseName, CancellationToken cancellationToken)
    {
        await using var count = new NpgsqlCommand(
            @"SELECT count(*) FROM pg_stat_activity
              WHERE datname = $1
                AND backend_type NOT IN ('client backend', 'TimescaleDB Background Worker Scheduler', 'autovacuum worker')",
            admin);
        count.Parameters.AddWithValue(databaseName);
        return (long)(await count.ExecuteScalarAsync(cancellationToken))!;
    }

    private static async Task DropAsync(string adminConnectionString, string databaseName, bool quiesce = true)
    {
        if (quiesce)
        {
            await QuiesceTimescaleJobsAsync(adminConnectionString, databaseName);
        }

        await using var admin = await LeaseAdminAsync(UnpooledAdminConnectionString(adminConnectionString), CancellationToken.None);
        await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS \"{databaseName}\" WITH (FORCE)", admin.Connection);
        await drop.ExecuteNonQueryAsync();
        Remembered.TryRemove(databaseName, out _);
    }

    private static async Task TryDropAsync(string adminConnectionString, string databaseName)
    {
        try
        {
            await DropAsync(adminConnectionString, databaseName);
        }
        catch
        {
            /* The create itself failed, so the original exception is the story; the exit drain retries this drop. */
        }
    }

    /// <summary>
    /// Subscribes the exit drain once. A process-exit handler is the one place that runs for a failed test, a test
    /// that never disposed, and an interrupted run alike; it cannot run for a killed process, which is what the
    /// start-of-run sweep is for.
    /// </summary>
    private static void HookExitDrain()
    {
        if (Interlocked.Exchange(ref _exitDrainHooked, 1) == 0)
        {
            AppDomain.CurrentDomain.ProcessExit += (_, _) => DropEverythingRemembered();
        }
    }

    private static void DropEverythingRemembered()
    {
        var pending = new List<RememberedDatabase>();
        foreach (var (name, entry) in Remembered.ToArray())
        {
            pending.Add(new RememberedDatabase(name, entry.AdminConnectionString, entry.Creator));
        }

        DropRememberedAtExit(pending);
    }

    /// <summary>One database the exit drain was asked to drop: its name, the connection string that drops it, and the test that created it.</summary>
    internal readonly record struct RememberedDatabase(string Name, string AdminConnectionString, string Creator);

    /// <summary>
    /// What an exit drain did: connections it tried to open, databases it dropped, drops that failed, databases it left
    /// alone because their cluster did not answer, and databases it had not finished when its deadline passed.
    /// </summary>
    internal readonly record struct ExitDrainOutcome(int ConnectAttempts, int Dropped, int Failed, int Skipped, int Unfinished);

    /// <summary>
    /// How long the exit drain waits to connect to a cluster, in seconds. The default is 15, and the drain ran once per
    /// remembered database, so a cluster stopped before the process exited cost 15 seconds for each database the run
    /// still held (#4981).
    /// </summary>
    internal const int ExitDrainConnectTimeoutSeconds = 3;

    /// <summary>
    /// How long one drop at exit may run, in seconds. This stays at the library default on purpose: a dead cluster
    /// never gets as far as a command (its connect fails first), and a drop on a live cluster ends with an immediate
    /// checkpoint that took 11 seconds on a loaded local cluster, so a shorter limit cancelled a drop that was working
    /// and left the very database the drain exists to remove.
    /// </summary>
    internal const int ExitDrainCommandTimeoutSeconds = 30;

    /// <summary>
    /// #5549: the admin connection string with pooling off, for the CREATE DATABASE and the DROP DATABASE. The admin
    /// string is the caller's <c>DARLING_TEST_PG</c>, so a pooled admin connection went back into the pool every live
    /// test opens, and the next test took the backend that had just run the drop. CI's log showed one backend PID run
    /// <c>DROP DATABASE ... WITH (FORCE)</c> on a scratch database and, half a second later, the
    /// <c>CALL run_job(...)</c> of the retired-baseline race test. With pooling off, the backend that ran a create or a
    /// drop ends when the connection closes, and no other test ever runs on it.
    /// <para>#8206: the factory keeps the connections it opens with this string and runs its next create or drop on one of
    /// them (<see cref="LeaseAdminAsync"/>), so a leg that mints hundreds of scratch databases no longer pays a fresh socket,
    /// and an ephemeral port left in TIME_WAIT, per create and per drop: a leg ran its runner out of ports (WSAENOBUFS on a
    /// connect). The connections stay unpooled, so Npgsql never hands one to a test, and only the factory runs on them. The
    /// application name is what tells them apart in pg_stat_activity.</para>
    /// </summary>
    internal static string UnpooledAdminConnectionString(string adminConnectionString) =>
        new NpgsqlConnectionStringBuilder(adminConnectionString) { Pooling = false, ApplicationName = AdminApplicationName }.ConnectionString;

    /// <summary>The application name of the factory's admin connections (#8206).</summary>
    internal const string AdminApplicationName = "darling-tests-scratch-admin";

    /// <summary>The factory's open admin connections not in use, per unpooled admin connection string.</summary>
    private static readonly ConcurrentDictionary<string, ConcurrentBag<NpgsqlConnection>> IdleAdminConnections = new(StringComparer.Ordinal);

    /// <summary>
    /// An open admin connection on <paramref name="unpooledAdminConnectionString"/>: one the factory opened earlier and has
    /// finished with when there is one still open, a new one otherwise. Disposing the lease hands the connection back when it
    /// is still open and closes it when it is not.
    /// </summary>
    private static async Task<AdminLease> LeaseAdminAsync(string unpooledAdminConnectionString, CancellationToken cancellationToken)
    {
        var idle = IdleAdminConnections.GetOrAdd(unpooledAdminConnectionString, static _ => new ConcurrentBag<NpgsqlConnection>());
        while (idle.TryTake(out var reused))
        {
            if (reused.FullState == System.Data.ConnectionState.Open)
            {
                return new AdminLease(reused, idle);
            }

            await reused.DisposeAsync();
        }

        var connection = PerformanceMonitor.Darling.Storage.PostgresTlsChainPolicy.CreateConnection(unpooledAdminConnectionString);
        try
        {
            await connection.OpenAsync(cancellationToken);
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }

        return new AdminLease(connection, idle);
    }

    private sealed class AdminLease(NpgsqlConnection connection, ConcurrentBag<NpgsqlConnection> idle) : IAsyncDisposable
    {
        public NpgsqlConnection Connection { get; } = connection;

        public async ValueTask DisposeAsync()
        {
            if (Connection.FullState == System.Data.ConnectionState.Open)
            {
                idle.Add(Connection);
            }
            else
            {
                await Connection.DisposeAsync();
            }
        }
    }

    /// <summary>The admin connection string with the exit drain's own connect and command timeouts, and no pooling: one connection per drop.</summary>
    internal static string ExitDrainConnectionString(string adminConnectionString) =>
        new NpgsqlConnectionStringBuilder(adminConnectionString)
        {
            Timeout = ExitDrainConnectTimeoutSeconds,
            CommandTimeout = ExitDrainCommandTimeoutSeconds,
            Pooling = false,
        }.ConnectionString;

    /// <summary>
    /// How long the whole exit drain may take, in seconds, in-flight drops included. The drain is a ProcessExit handler,
    /// and xUnit v3 under Microsoft.Testing.Platform gives that stage 11 seconds after the run returns (one second, then
    /// its <c>shutdownForegroundThreadWaitSeconds</c> default of 10) before it prints "[FATAL ERROR] Foreground threads
    /// were left running, forcing process exit" and exits with code 1. No thread was left running: the 2026-10-08
    /// nightly passed every test and still failed because this drain, then dropping 39 leaked databases one at a time
    /// with a TimescaleDB quiesce before each (#5480), was still at work when that window closed. The drain returns when
    /// this passes even with a drop in flight (one DROP DATABASE waited 26 seconds for its checkpoint on a local rig), and
    /// names every database it did not finish; the next run's start-of-run sweep removes those, or they go with the
    /// throwaway cluster. Tests that mint a database must still drop it themselves (see
    /// <c>ScratchDatabaseDisposalCensusTests</c>); this budget only keeps a leak from failing a run.
    /// </summary>
    internal const int ExitDrainBudgetSeconds = 6;

    /// <summary>How many databases the exit drain quiesces and drops at once. Each holds at most two connections at a time.</summary>
    internal const int ExitDrainParallelism = 16;

    /// <summary>
    /// The exit drain's body, taking its list as a parameter so a test can run it without a process exit and without
    /// touching the databases that other tests, running in parallel, still hold.
    /// </summary>
    /// <remarks>
    /// <para>Clusters drain side by side, and within a live cluster up to <see cref="ExitDrainParallelism"/> databases
    /// drop at once, all under one <paramref name="budget"/> (default <see cref="ExitDrainBudgetSeconds"/> seconds).
    /// When it passes, the drain returns and names every
    /// database it did not finish. A drop already sent is not cancelled (an interrupted DROP DATABASE can leave an
    /// invalid database behind), but no new connect, quiesce or drop starts.</para>
    /// <para>The first database on each cluster goes alone and probes it. A connect that fails without the server
    /// answering (a stopped cluster, a refused or timed-out connection) marks the cluster dead, so N databases on it
    /// cost one short wait, not N, and the rest are skipped by name. A server that answers with an error (a bad
    /// password, a missing database) is not a dead cluster, and a failed drop on a live cluster never stops the
    /// others.</para>
    /// </remarks>
    internal static ExitDrainOutcome DropRememberedAtExit(IEnumerable<RememberedDatabase> remembered, TimeSpan? budget = null)
    {
        var deadline = budget ?? TimeSpan.FromSeconds(ExitDrainBudgetSeconds);
        var databases = remembered.ToList();
        var drain = new ExitDrain(databases.Count);
        using var stop = new CancellationTokenSource(deadline);
        using var gate = new SemaphoreSlim(ExitDrainParallelism);

        var clusters = databases
            .Select((db, index) => (Db: db, Index: index))
            .GroupBy(entry => ClusterKeyOrOwn(entry.Db), StringComparer.Ordinal)
            .Select(cluster => Task.Run(() => DrainClusterAsync(cluster.ToList(), drain, gate, stop.Token)))
            .ToArray();

        try
        {
            Task.WaitAll(clusters, deadline);
        }
        catch (AggregateException)
        {
            /* Every per-database step catches its own failure; nothing here should throw, and nothing may stop the exit. */
        }

        /* One snapshot: a drop sent before the deadline can still finish after this line, and the counts and the names
           printed below must agree. */
        var states = drain.Snapshot();
        for (var i = 0; i < databases.Count; i++)
        {
            if (states[i] == ExitDrain.Unsettled)
            {
                var db = databases[i];
                Console.Error.WriteLine($"Scratch database {db.Name} outlived its test ({db.Creator}) and was not dropped within the exit drain's {deadline.TotalSeconds:0.#}-second limit; the next run's start-of-run sweep removes it.");
            }
        }

        return new ExitDrainOutcome(
            Volatile.Read(ref drain.ConnectAttempts),
            states.Count(state => state == ExitDrain.Dropped),
            states.Count(state => state == ExitDrain.Failed),
            states.Count(state => state == ExitDrain.Skipped),
            states.Count(state => state == ExitDrain.Unsettled));
    }

    /// <summary>The database's cluster by host and port, or a key of its own when its connection string does not parse, so it fails alone.</summary>
    private static string ClusterKeyOrOwn(RememberedDatabase db)
    {
        try
        {
            return ClusterKey(db.AdminConnectionString);
        }
        catch (Exception)
        {
            return "unparsed:" + db.Name;
        }
    }

    private static async Task DrainClusterAsync(List<(RememberedDatabase Db, int Index)> cluster, ExitDrain drain, SemaphoreSlim gate, CancellationToken stop)
    {
        if (await DropOneAtExitAsync(cluster[0].Db, cluster[0].Index, drain, gate, stop) == ExitDrop.ClusterDead)
        {
            foreach (var (db, index) in cluster.Skip(1))
            {
                drain.Settle(index, ExitDrain.Skipped);
                Console.Error.WriteLine($"Scratch database {db.Name} outlived its test ({db.Creator}) and was not dropped at exit: its cluster did not answer an earlier connect.");
            }

            return;
        }

        await Task.WhenAll(cluster.Skip(1).Select(entry => DropOneAtExitAsync(entry.Db, entry.Index, drain, gate, stop)));
    }

    private static async Task<ExitDrop> DropOneAtExitAsync(RememberedDatabase db, int index, ExitDrain drain, SemaphoreSlim gate, CancellationToken stop)
    {
        try
        {
            await gate.WaitAsync(stop);
        }
        catch (OperationCanceledException)
        {
            return ExitDrop.OutOfTime;
        }

        try
        {
            Interlocked.Increment(ref drain.ConnectAttempts);
            var connectionString = ExitDrainConnectionString(db.AdminConnectionString);
            await using var admin = PerformanceMonitor.Darling.Storage.PostgresTlsChainPolicy.CreateConnection(connectionString);
            try
            {
                await admin.OpenAsync(stop);
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested)
            {
                return ExitDrop.OutOfTime;
            }
            catch (Exception ex) when (ex is not PostgresException)
            {
                drain.Settle(index, ExitDrain.Failed);
                Console.Error.WriteLine($"Scratch database {db.Name} outlived its test ({db.Creator}) and could not be dropped at exit: {ex.Message}");
                return ExitDrop.ClusterDead;
            }

            /* Bounded by its own cap and by the drain's deadline, and it never throws. */
            await QuiesceTimescaleJobsAsync(connectionString, db.Name, stop);
            if (stop.IsCancellationRequested)
            {
                return ExitDrop.OutOfTime;
            }

            await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS \"{db.Name}\" WITH (FORCE)", admin);
            await drop.ExecuteNonQueryAsync(CancellationToken.None);
            Remembered.TryRemove(db.Name, out _);
            drain.Settle(index, ExitDrain.Dropped);
            if (db.Creator != TemplateCreator)
            {
                Console.Error.WriteLine($"Scratch database {db.Name} outlived its test ({db.Creator}); dropped at process exit.");
            }

            return ExitDrop.Done;
        }
        catch (Exception ex)
        {
            drain.Settle(index, ExitDrain.Failed);
            Console.Error.WriteLine($"Scratch database {db.Name} outlived its test ({db.Creator}) and could not be dropped at exit: {ex.Message}");
            return ExitDrop.Done;
        }
        finally
        {
            gate.Release();
        }
    }

    /// <summary>How one database's exit drop ended, as far as the rest of its cluster is concerned.</summary>
    private enum ExitDrop
    {
        Done,
        ClusterDead,
        OutOfTime,
    }

    /// <summary>Each database's outcome in the drain, set once, and the connect count, safe to update from every drop at once.</summary>
    private sealed class ExitDrain(int count)
    {
        public const int Unsettled = 0;
        public const int Dropped = 1;
        public const int Failed = 2;
        public const int Skipped = 3;

        private readonly int[] _states = new int[count];

        public int ConnectAttempts;

        public void Settle(int index, int state) => Interlocked.CompareExchange(ref _states[index], state, Unsettled);

        public int[] Snapshot()
        {
            var copy = new int[_states.Length];
            for (var i = 0; i < copy.Length; i++)
            {
                copy[i] = Volatile.Read(ref _states[i]);
            }

            return copy;
        }
    }

    /// <summary>The cluster a connection string names, by host and port: what the start-of-run sweep and the exit drain each treat as one cluster.</summary>
    private static string ClusterKey(string connectionString)
    {
        var builder = new NpgsqlConnectionStringBuilder(connectionString);
        return $"{builder.Host}:{builder.Port}".ToUpperInvariant();
    }

    /// <summary>
    /// The first create against a cluster sweeps it once. Every later caller waits on the same task, so no scratch
    /// database is created mid-sweep, but a failed sweep never fails a test: it only means debris stays for the next run.
    /// </summary>
    private static async Task SweepOncePerClusterAsync(string baseConnectionString, CancellationToken cancellationToken)
    {
        var key = ClusterKey(baseConnectionString);
        var sweep = Sweeps.GetOrAdd(key, _ => new Lazy<Task>(() => RunSweepAsync(baseConnectionString)));
        await sweep.Value.WaitAsync(cancellationToken);
    }

    private static async Task RunSweepAsync(string baseConnectionString)
    {
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
            await ScratchDatabaseSweep.SweepAsync(
                baseConnectionString, DateTime.UtcNow, ScratchDatabaseSweep.AbandonedAfter, Report, timeout.Token);
        }
        catch (Exception ex)
        {
            Report($"The start-of-run sweep for abandoned scratch databases failed and was skipped: {ex.Message}");
        }
    }

    private static string CurrentTestName()
    {
        try
        {
            return TestContext.Current.Test?.TestDisplayName ?? "no test context";
        }
        catch
        {
            return "no test context";
        }
    }

    private static void Report(string message)
    {
        try
        {
            TestContext.Current.SendDiagnosticMessage(message);
        }
        catch
        {
            /* No test context to report to; the text is advisory. */
        }

        Console.Error.WriteLine(message);
    }
}
