using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The console client against a real PgBouncer. <c>DARLING_TEST_PGBOUNCER</c> is an Npgsql connection string to the pooler: its
/// <c>Username</c> is a <c>stats_users</c> login and its <c>Database</c> a pooled database with <c>pool_size=1</c> in transaction mode, which
/// the login <c>pgb_app</c> can use with the same password. The Linux test workflow sets it up.
/// </summary>
[Trait("Gate", "Env")]
public class PgBouncerConsoleLiveTests
{
    [Fact]
    public async Task ReadsAllSixCommands_AndSeesAClientWaitingForTheOnlyServerConnection()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PGBOUNCER");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PGBOUNCER to run the live PgBouncer console test.");
        var ct = TestContext.Current.CancellationToken;
        var target = new NpgsqlConnectionStringBuilder(connectionString);
        var options = new PgBouncerConsoleOptions(target.Host!, target.Port, target.Username!, target.Password!, PgBouncerTlsMode.Optional);
        var app = new NpgsqlConnectionStringBuilder(connectionString)
        {
            Username = "pgb_app",
            Pooling = false,
            SslMode = SslMode.Disable,
        };
        /* The keyword, not the ServerCompatibilityMode property, which is obsolete. */
        app["Server Compatibility Mode"] = "NoTypeLoading";

        await using var first = PostgresTlsChainPolicy.CreateConnection(app.ConnectionString);
        await using var second = PostgresTlsChainPolicy.CreateConnection(app.ConnectionString);
        await first.OpenAsync(ct);
        await second.OpenAsync(ct);
        using var sleeping = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var sleeps = new[] { SleepAsync(first, sleeping.Token), SleepAsync(second, sleeping.Token) };

        PgBouncerReading reading;
        try
        {
            /* The two statements reach the pooler on their own time, so the console is read until the second one is queued. */
            var tries = 0;
            while (true)
            {
                reading = await PgBouncerConsole.ReadAsync(options, Enum.GetValues<PgBouncerCommand>(), ct);
                Assert.Equal((PgBouncerStatus.Ok, ""), (reading.Status, reading.Message));
                var pool = reading.Results[PgBouncerCommand.Pools].Rows.SingleOrDefault(
                    r => r.GetText("database") == target.Database && r.GetLong("cl_waiting") > 0);
                if (pool is not null || ++tries == 100)
                {
                    Assert.NotNull(pool);
                    Assert.Equal(1, pool.GetLong("cl_waiting"));
                    Assert.Equal(1, pool.GetLong("cl_active"));
                    break;
                }

                await Task.Delay(100, ct);
            }
        }
        finally
        {
            sleeping.Cancel();
            await Task.WhenAll(sleeps);
        }

        TestContext.Current.TestOutputHelper?.WriteLine($"{reading.Version}");
        Assert.StartsWith("PgBouncer ", reading.Version, StringComparison.Ordinal);
        Assert.All(Enum.GetValues<PgBouncerCommand>(), command =>
        {
            Assert.Null(reading.Results[command].Error);
            Assert.NotEmpty(reading.Results[command].Rows);
        });
        Assert.Equal(
            ["default_pool_size", "max_client_conn", "query_wait_timeout", "so_reuseport"],
            reading.Results[PgBouncerCommand.Config].Rows.Select(r => r.GetText("key")).Order(StringComparer.Ordinal));
        /* The running client's wait is not zero: SHOW CLIENTS counts it from the start of its query (#13398). */
        var clients = reading.Results[PgBouncerCommand.Clients].Rows.Where(r => r.GetText("user") == "pgb_app").ToList();
        Assert.Equal(["active", "waiting"], clients.Select(r => r.GetText("state")).Order(StringComparer.Ordinal));
        Assert.All(clients, r => Assert.True((r.GetLong("wait") * 1_000_000) + r.GetLong("wait_us") > 0));
        var database = Assert.Single(reading.Results[PgBouncerCommand.Databases].Rows, r => r.GetText("name") == target.Database);
        Assert.Equal(1, database.GetLong("pool_size"));
        Assert.Contains(reading.Results[PgBouncerCommand.Stats].Rows, r => r.GetText("database") == target.Database && r.GetLong("total_query_count") is not null);
    }

    private static async Task SleepAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        try
        {
            await using var command = new NpgsqlCommand("SELECT pg_sleep(30)", connection);
            await command.ExecuteNonQueryAsync(ct);
        }
        catch (Exception ex) when (ex is OperationCanceledException or NpgsqlException)
        {
            /* The test cancels both once it has seen the queue. */
        }
    }
}
