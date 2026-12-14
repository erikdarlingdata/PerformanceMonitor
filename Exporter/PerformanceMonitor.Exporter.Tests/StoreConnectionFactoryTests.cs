using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using PerformanceMonitor.Exporter;
using Npgsql;
using Xunit;

namespace PerformanceMonitor.Exporter.Tests;

public class StoreConnectionFactoryTests
{
    // H9 (store-role plumbing): ApplySessionGuardsAsync's "is this already inherited" decision is
    // pure logic pulled out of the pg_settings SHOW round trip so it can be unit-tested without a
    // live connection. These reflect into the private ToKb helper directly (the connection-touching
    // parts stay covered by tests/guards/test_guards.py's case (c) against a real container).
    private static long InvokeToKb(long value, string? unit)
    {
        var method = typeof(StoreConnectionFactory).GetMethod(
            "ToKb", BindingFlags.NonPublic | BindingFlags.Static)!;
        return (long)method.Invoke(null, new object?[] { value, unit })!;
    }

    [Theory]
    [InlineData(16, "MB", 16384)]
    [InlineData(256, "MB", 262144)]
    [InlineData(1024, "kB", 1024)]
    [InlineData(1, "GB", 1048576)]
    [InlineData(-1, null, -1)]
    public void ToKb_normalizes_pg_settings_units_to_kilobytes(long value, string? unit, long expectedKb)
    {
        Assert.Equal(expectedKb, InvokeToKb(value, unit));
    }

    private static ExportOptions BuildOptions(int statementTimeoutSeconds, string pgHost = "127.0.0.1") => ExportOptions.Validate(
        store: "store_a",
        from: "2026-09-01T00:00:00Z",
        to: "2026-09-01T01:00:00Z",
        outDir: "/tmp/out",
        tablesCsv: "perfmon_stats",
        pgHost: pgHost,
        pgPort: 5641,
        pgDatabase: "darling",
        pgUser: "darling",
        pgCredentialFile: null,
        statementTimeoutSeconds: statementTimeoutSeconds,
        dryRun: false,
        allowOpenWindow: true,
        nowUtc: new DateTime(2026, 9, 2, 0, 0, 0, DateTimeKind.Utc));

    [Fact]
    public void Every_store_session_is_pinned_to_UTC_whatever_the_connection_string_says()
    {
        var options = BuildOptions(120);

        var fromParts = StoreConnectionFactory.BuildConnectionStringBuilder(options, "password");
        var fromString = StoreConnectionFactory.BuildFromConnectionString(
            options, "Host=h;Username=u;Password=p;Database=d;Timezone=Europe/Berlin");

        Assert.Equal("UTC", fromParts.Timezone);
        Assert.Equal("UTC", fromString.Timezone);
        Assert.Contains("Timezone=UTC", fromString.ConnectionString, StringComparison.Ordinal);
    }

    [Fact]
    public void BuildConnectionStringBuilder_applies_the_given_statement_timeout_to_the_startup_options_and_command_timeout()
    {
        // H9 item 4: the per-statement timeout (docs/store-read-budget.md §6, "sized to one slice") is applied
        // to every store command via both the startup `statement_timeout` option and Npgsql's CommandTimeout,
        // never a whole-day timeout. The scheduler's hourly path passes 120 (the hourly default).
        var options = BuildOptions(120);
        var builder = StoreConnectionFactory.BuildConnectionStringBuilder(options, "password");

        Assert.Contains("statement_timeout=120000", builder.Options);
        Assert.Equal(120, builder.CommandTimeout);
    }

    [Fact]
    public void BuildConnectionStringBuilder_keeps_lock_timeout_and_application_name_unchanged()
    {
        var options = BuildOptions(120);
        var builder = StoreConnectionFactory.BuildConnectionStringBuilder(options, "password");

        Assert.Contains("lock_timeout=5000", builder.Options);
        Assert.Equal("darling-export", builder.ApplicationName);
    }

    [Fact]
    public void BuildConnectionStringBuilder_scales_the_statement_timeout_with_the_option()
    {
        var options = BuildOptions(1800);
        var builder = StoreConnectionFactory.BuildConnectionStringBuilder(options, "password");

        Assert.Contains("statement_timeout=1800000", builder.Options);
        Assert.Equal(1800, builder.CommandTimeout);
    }

    private static NpgsqlConnectionStringBuilder RetryBuilder() => new()
    {
        Host = "127.0.0.1", Port = 5641, Database = "darling", Username = "u", Password = "p", Timeout = 30,
    };

    private static NpgsqlException ConnectTimeout() => new("connect timed out", new TimeoutException());

    [Fact]
    public async Task OpenWithConnectRetry_retries_once_after_a_connect_timeout()
    {
        var calls = 0;
        var connection = await StoreConnectionFactory.OpenWithConnectRetryAsync(RetryBuilder(), (c, t) =>
        {
            calls++;
            return calls == 1 ? Task.FromException(ConnectTimeout()) : Task.CompletedTask;
        }, CancellationToken.None);

        Assert.Equal(2, calls);
        Assert.NotNull(connection);
        await connection.DisposeAsync();
    }

    [Fact]
    public async Task OpenWithConnectRetry_propagates_the_second_timeout()
    {
        var calls = 0;
        var second = ConnectTimeout();
        var thrown = await Assert.ThrowsAsync<NpgsqlException>(() => StoreConnectionFactory.OpenWithConnectRetryAsync(
            RetryBuilder(), (c, t) =>
            {
                calls++;
                return Task.FromException(calls == 1 ? ConnectTimeout() : second);
            }, CancellationToken.None));

        Assert.Equal(2, calls);
        Assert.Same(second, thrown);
    }

    [Fact]
    public async Task OpenWithConnectRetry_does_not_retry_other_npgsql_exceptions()
    {
        var calls = 0;
        await Assert.ThrowsAsync<NpgsqlException>(() => StoreConnectionFactory.OpenWithConnectRetryAsync(
            RetryBuilder(), (c, t) =>
            {
                calls++;
                return Task.FromException(new NpgsqlException("auth failed", new InvalidOperationException()));
            }, CancellationToken.None));

        Assert.Equal(1, calls);
    }

    [Fact]
    public async Task OpenWithConnectRetry_does_not_retry_when_cancelled()
    {
        using var cts = new CancellationTokenSource();
        var calls = 0;
        await Assert.ThrowsAsync<NpgsqlException>(() => StoreConnectionFactory.OpenWithConnectRetryAsync(
            RetryBuilder(), (c, t) =>
            {
                calls++;
                cts.Cancel();
                return Task.FromException(ConnectTimeout());
            }, cts.Token));

        Assert.Equal(1, calls);
    }

    [Theory]
    [InlineData("/tmp", false)]
    [InlineData(@"C:\sock", false)]
    [InlineData("[::1", false)]
    [InlineData("localhost:5432,db.example.test", false)]
    [InlineData("[::1]:5432", true)]
    [InlineData("127.0.0.2", true)]
    public void AllHostsAreLoopback_edge_cases(string host, bool expected)
    {
        Assert.Equal(expected, StoreConnectionFactory.AllHostsAreLoopback(host));
    }

    private static NpgsqlConnectionStringBuilder AllowBuilder(SslMode mode)
    {
        var b = RetryBuilder();
        b.SslMode = mode;
        return b;
    }

    private static SslMode ModeOf(NpgsqlConnection c) => new NpgsqlConnectionStringBuilder(c.ConnectionString).SslMode;

    private static NpgsqlException NotPostgres() => new("SSL connection requested. No SSL enabled connection from this host is configured.");

    private static PostgresException ServerError() => new("password authentication failed", "FATAL", "FATAL", "28P01");

    [Fact]
    public async Task OpenWithConnectRetry_Allow_failure_then_Disable_surfaces_the_real_server_error()
    {
        var modes = new List<SslMode>();
        var real = ServerError();
        var thrown = await Assert.ThrowsAsync<PostgresException>(() => StoreConnectionFactory.OpenWithConnectRetryAsync(
            AllowBuilder(SslMode.Allow), (c, t) =>
            {
                modes.Add(ModeOf(c));
                return Task.FromException(modes.Count == 1 ? NotPostgres() : real);
            }, CancellationToken.None));

        Assert.Same(real, thrown);
        Assert.Equal(new[] { SslMode.Allow, SslMode.Disable }, modes);
    }

    [Fact]
    public async Task OpenWithConnectRetry_Allow_failure_then_Disable_success_returns_the_connection()
    {
        var modes = new List<SslMode>();
        var connection = await StoreConnectionFactory.OpenWithConnectRetryAsync(
            AllowBuilder(SslMode.Allow), (c, t) =>
            {
                modes.Add(ModeOf(c));
                return modes.Count == 1 ? Task.FromException(NotPostgres()) : Task.CompletedTask;
            }, CancellationToken.None);

        Assert.Equal(new[] { SslMode.Allow, SslMode.Disable }, modes);
        Assert.Equal(SslMode.Disable, ModeOf(connection));
        await connection.DisposeAsync();
    }

    [Fact]
    public async Task OpenWithConnectRetry_Allow_failure_then_Disable_28000_rethrows_the_first_error()
    {
        var modes = new List<SslMode>();
        var first = new NpgsqlException("Exception while performing SSL handshake", new System.Security.Authentication.AuthenticationException());
        var refused = new PostgresException("no pg_hba.conf entry", "FATAL", "FATAL", "28000");
        var thrown = await Assert.ThrowsAsync<NpgsqlException>(() => StoreConnectionFactory.OpenWithConnectRetryAsync(
            AllowBuilder(SslMode.Allow), (c, t) =>
            {
                modes.Add(ModeOf(c));
                return Task.FromException(modes.Count == 1 ? first : refused);
            }, CancellationToken.None));

        Assert.Same(first, thrown);
        Assert.Equal(new[] { SslMode.Allow, SslMode.Disable }, modes);
    }

    [Fact]
    public async Task OpenWithConnectRetry_Allow_no_ssl_server_with_no_pg_hba_line_surfaces_the_28000()
    {
        // ssl=off and no pg_hba line: Npgsql's Require retry throws "SSL connection requested" (no inner exception),
        // and the Disable attempt's 28000 is the real error.
        var modes = new List<SslMode>();
        var refused = new PostgresException("no pg_hba.conf entry", "FATAL", "FATAL", "28000");
        var thrown = await Assert.ThrowsAsync<PostgresException>(() => StoreConnectionFactory.OpenWithConnectRetryAsync(
            AllowBuilder(SslMode.Allow), (c, t) =>
            {
                modes.Add(ModeOf(c));
                return Task.FromException(modes.Count == 1 ? NotPostgres() : refused);
            }, CancellationToken.None));

        Assert.Same(refused, thrown);
        Assert.Equal(new[] { SslMode.Allow, SslMode.Disable }, modes);
    }

    [Fact]
    public async Task OpenWithConnectRetry_Allow_connect_timeout_retries_with_Allow_not_Disable()
    {
        var modes = new List<SslMode>();
        var connection = await StoreConnectionFactory.OpenWithConnectRetryAsync(
            AllowBuilder(SslMode.Allow), (c, t) =>
            {
                modes.Add(ModeOf(c));
                return modes.Count == 1 ? Task.FromException(ConnectTimeout()) : Task.CompletedTask;
            }, CancellationToken.None);

        Assert.Equal(new[] { SslMode.Allow, SslMode.Allow }, modes);
        await connection.DisposeAsync();
    }

    [Fact]
    public async Task OpenWithConnectRetry_Allow_cancelled_gets_no_Disable_retry()
    {
        var calls = 0;
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        await Assert.ThrowsAsync<NpgsqlException>(() => StoreConnectionFactory.OpenWithConnectRetryAsync(
            AllowBuilder(SslMode.Allow), (c, t) =>
            {
                calls++;
                return Task.FromException(NotPostgres());
            }, cts.Token));

        Assert.Equal(1, calls);
    }

    [Fact]
    public async Task OpenWithConnectRetry_Prefer_failure_gets_no_Disable_retry()
    {
        var calls = 0;
        await Assert.ThrowsAsync<NpgsqlException>(() => StoreConnectionFactory.OpenWithConnectRetryAsync(
            AllowBuilder(SslMode.Prefer), (c, t) =>
            {
                calls++;
                return Task.FromException(NotPostgres());
            }, CancellationToken.None));

        Assert.Equal(1, calls);
    }

    [Fact]
    public async Task OpenWithConnectRetry_Allow_with_a_PostgresException_gets_no_Disable_retry()
    {
        var calls = 0;
        await Assert.ThrowsAsync<PostgresException>(() => StoreConnectionFactory.OpenWithConnectRetryAsync(
            AllowBuilder(SslMode.Allow), (c, t) =>
            {
                calls++;
                return Task.FromException(ServerError());
            }, CancellationToken.None));

        Assert.Equal(1, calls);
    }

    [Theory]
    [InlineData("127.0.0.1")]
    [InlineData("127.1.2.3")]
    [InlineData("localhost")]
    [InlineData("LocalHost")]
    [InlineData("::1")]
    public void A_loopback_host_from_parts_reads_with_SslMode_Allow(string host)
    {
        var builder = StoreConnectionFactory.BuildConnectionStringBuilder(BuildOptions(120, host), "password");

        Assert.Equal(SslMode.Allow, builder.SslMode);
    }

    [Fact]
    public void A_remote_host_from_parts_keeps_the_Npgsql_default_SslMode()
    {
        var builder = StoreConnectionFactory.BuildConnectionStringBuilder(BuildOptions(120, "db.example.test"), "password");

        Assert.Equal(new NpgsqlConnectionStringBuilder().SslMode, builder.SslMode);
    }

    [Theory]
    [InlineData("Host=127.0.0.1")]
    [InlineData("Host=localhost:5432")]
    [InlineData("Host=[::1]")]
    [InlineData("Host=[::1]:5432")]
    [InlineData("Host=127.0.0.1,localhost,::1")]
    [InlineData("Server=127.0.0.1")]
    public void A_loopback_connection_string_without_an_SSL_key_gets_SslMode_Allow(string hostPart)
    {
        var builder = StoreConnectionFactory.BuildFromConnectionString(
            BuildOptions(120), hostPart + ";Username=u;Password=p;Database=d");

        Assert.Equal(SslMode.Allow, builder.SslMode);
    }

    [Theory]
    [InlineData("SSL Mode=Require", SslMode.Require)]
    [InlineData("SslMode=VerifyFull", SslMode.VerifyFull)]
    [InlineData("sslmode=verifyfull", SslMode.VerifyFull)]
    [InlineData("SslMode=Prefer", SslMode.Prefer)]
    [InlineData("SSL Mode=Disable", SslMode.Disable)]
    public void A_connection_string_that_names_an_SSL_mode_keeps_it_on_loopback(string sslPart, SslMode expected)
    {
        var builder = StoreConnectionFactory.BuildFromConnectionString(
            BuildOptions(120), "Host=127.0.0.1;Username=u;Password=p;Database=d;" + sslPart);

        Assert.Equal(expected, builder.SslMode);
    }

    [Theory]
    [InlineData("Host=127.0.0.1,db.example.test")]
    [InlineData("Host=db.example.test")]
    [InlineData("Host=db.example.test:5432,127.0.0.1")]
    [InlineData("Host=127.0.0.1.example.test")]
    [InlineData("Host=")]
    public void A_connection_string_with_a_non_loopback_host_keeps_the_Npgsql_default_SslMode(string hostPart)
    {
        var builder = StoreConnectionFactory.BuildFromConnectionString(
            BuildOptions(120), hostPart + ";Username=u;Password=p;Database=d");

        Assert.Equal(new NpgsqlConnectionStringBuilder().SslMode, builder.SslMode);
    }
}
