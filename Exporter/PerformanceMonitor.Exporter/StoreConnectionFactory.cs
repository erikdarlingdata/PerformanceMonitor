using System.Collections.Generic;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Exporter;

/// <summary>
/// Builds the Npgsql connection that reads a store: always read-only, always bounded by a statement timeout,
/// and the connection string is never logged (it embeds the password).
/// When every host is loopback and the caller named no SSL mode, the session uses <see cref="SslMode.Allow"/>.
/// A server whose pg_hba.conf accepts loopback only on hostssl lines still connects but logs one
/// "no pg_hba.conf entry" line per connection before the TLS retry: set an explicit SSL mode to avoid it.
/// </summary>
public static class StoreConnectionFactory
{
    /// <summary>
    /// Builds the read-only connection string for a store. `Options` sets default_transaction_read_only,
    /// a statement_timeout and a short lock_timeout. The parts never name an SSL mode.
    /// </summary>
    public static NpgsqlConnectionStringBuilder BuildConnectionStringBuilder(
        ExportOptions options, string password)
    {
        return ApplyGuards(new NpgsqlConnectionStringBuilder
        {
            Host = options.PgHost,
            Port = options.PgPort,
            Database = options.PgDatabase,
            Username = options.PgUser,
            Password = password,
        }, options, sslModeSetByCaller: false);
    }

    /// <summary>
    /// Builds the connection from a full connection string (config `store.connection_string_env`).
    /// The read-only, statement_timeout and lock_timeout `Options`, the application name and both timeouts are overwritten.
    /// An SSL mode the string names (`SSL Mode`, `SslMode`, `sslmode`) is kept, otherwise an all-loopback host gets <see cref="SslMode.Allow"/>.
    /// </summary>
    public static NpgsqlConnectionStringBuilder BuildFromConnectionString(ExportOptions options, string connectionString)
    {
        NpgsqlConnectionStringBuilder builder;
        bool sslModeSetByCaller;
        try
        {
            builder = new NpgsqlConnectionStringBuilder(connectionString);
            sslModeSetByCaller = ConnectionStringNamesSslMode(connectionString);
        }
        catch (Exception ex) when (ex is ArgumentException or FormatException or NotSupportedException)
        {
            // The message of an Npgsql parse error can quote part of the string; never pass it on.
            throw new CredentialException("store.connection_string_env: the connection string is not a valid Npgsql connection string");
        }

        return ApplyGuards(builder, options, sslModeSetByCaller);
    }

    /// <summary>
    /// The connection for <paramref name="options"/>: resolves the credential (a config source, or today's env var and
    /// DPAPI file when there is no config) and applies the guards.
    /// </summary>
    public static NpgsqlConnectionStringBuilder Build(ExportOptions options)
    {
        if (options.Credential is not { } spec)
        {
            return BuildConnectionStringBuilder(options, CredentialResolver.Resolve(options.PgCredentialFile));
        }

        var secret = CredentialResolver.Resolve(spec);
        return spec.Source == CredentialSources.ConnectionStringEnv
            ? BuildFromConnectionString(options, secret)
            : BuildConnectionStringBuilder(options, secret);
    }

    private static NpgsqlConnectionStringBuilder ApplyGuards(NpgsqlConnectionStringBuilder builder, ExportOptions options, bool sslModeSetByCaller)
    {
        // TLS on loopback protects nothing and costs real time on Windows (7.5 s with TLS vs 2.2 s without on a 1M-row read).
        // Allow, not Disable: Npgsql retries with Require when the plain attempt fails (NpgsqlConnector.OpenCore),
        // so a hostssl-only pg_hba.conf still connects. PostgresTlsChainPolicy covers that retry.
        if (!sslModeSetByCaller && AllHostsAreLoopback(builder.Host))
        {
            builder.SslMode = SslMode.Allow;
        }

        var statementTimeoutMs = options.StatementTimeoutSeconds * 1000;
        builder.ApplicationName = options.ApplicationName;
        builder.Options = $"-c default_transaction_read_only=on -c statement_timeout={statementTimeoutMs} -c lock_timeout=5000";
        // Every store session reads in UTC. Several reads compare a timestamptz (pg_stat_activity.xact_start, a chunk's
        // range_start) with a zone-less value from .NET, and Postgres reads the zone-less side in the session's TimeZone:
        // on a store or role set to another zone the comparison shifts by the offset. A connection string's own Timezone is overwritten.
        builder.Timezone = "UTC";
        builder.Timeout = 30;
        builder.CommandTimeout = options.StatementTimeoutSeconds;
        // The exporter never uses GSS encryption. With the default (prefer) Npgsql loads libgssapi_krb5 on every connect,
        // and a host without it prints a load error that reads like a failure.
        builder.GssEncryptionMode = GssEncryptionMode.Disable;
        return builder;
    }

    // Npgsql's ContainsKey is true for every known keyword, so read the string's own keys. Npgsql 11 accepts only
    // `sslmode` and `ssl mode` in any case (it rejects `SSL_Mode` before this runs), so compare with spaces removed.
    private static bool ConnectionStringNamesSslMode(string connectionString)
    {
        var keys = new System.Data.Common.DbConnectionStringBuilder { ConnectionString = connectionString };
        foreach (string key in keys.Keys)
        {
            var normalized = key.Replace(" ", "", StringComparison.Ordinal);
            if (normalized.Equals("sslmode", StringComparison.OrdinalIgnoreCase)) return true;
        }
        return false;
    }

    /// <summary>
    /// True when <paramref name="host"/> is a non-empty comma-separated list in which every entry (optionally with a
    /// `:port`, or in `[..]` brackets) is localhost, 127.x.x.x or ::1.
    /// </summary>
    internal static bool AllHostsAreLoopback(string? host)
    {
        if (string.IsNullOrWhiteSpace(host)) return false;
        foreach (var raw in host.Split(','))
        {
            var entry = raw.Trim();
            if (entry.StartsWith('['))
            {
                var close = entry.IndexOf(']', StringComparison.Ordinal);
                if (close < 0) return false;
                entry = entry.Substring(1, close - 1);
            }
            else if (entry.IndexOf(':', StringComparison.Ordinal) == entry.LastIndexOf(':') && entry.Contains(':', StringComparison.Ordinal))
            {
                entry = entry.Substring(0, entry.IndexOf(':', StringComparison.Ordinal)); // host:port
            }

            if (entry.Equals("localhost", StringComparison.OrdinalIgnoreCase)) continue;
            if (System.Net.IPAddress.TryParse(entry, out var ip) && System.Net.IPAddress.IsLoopback(ip)) continue;
            return false;
        }
        return true;
    }

    /// <summary>
    /// Opens a connection to the store, then applies the session guards.
    /// A connect timeout is retried once, because a one-off stall of the local TCP connect failed a run. Nothing else is retried.
    /// </summary>
    public static async Task<NpgsqlConnection> OpenAsync(NpgsqlConnectionStringBuilder builder, CancellationToken ct)
    {
        var connection = await OpenWithConnectRetryAsync(builder, (c, t) => c.OpenAsync(t), ct).ConfigureAwait(false);
        await ApplySessionGuardsAsync(connection, ct).ConfigureAwait(false);
        return connection;
    }

    /// <summary>
    /// The connect step of <see cref="OpenAsync"/>, with the open call as a seam so a test can fail it without a server.
    /// Retries once only for an NpgsqlException wrapping a TimeoutException while <paramref name="ct"/> is not cancelled.
    /// With SslMode.Allow, Npgsql drops the plain attempt's error and retries with Require, so an ssl=off server answers
    /// "SSL connection requested" in place of the real error. Any other NpgsqlException that is not a PostgresException
    /// repeats the open once with SslMode.Disable, which succeeds or throws the real error.
    /// When that Disable open throws SQLSTATE 28000, the first exception is rethrown (a hostssl-only pg_hba line makes the
    /// failed TLS handshake the real error), but only if the first exception wraps an inner one (the handshake failure).
    /// </summary>
    internal static async Task<NpgsqlConnection> OpenWithConnectRetryAsync(
        NpgsqlConnectionStringBuilder builder,
        Func<NpgsqlConnection, CancellationToken, Task> open,
        CancellationToken ct)
    {
        var connection = PostgresTlsChainPolicy.CreateConnection(builder.ConnectionString);
        try
        {
            await open(connection, ct).ConfigureAwait(false);
            return connection;
        }
        catch (NpgsqlException ex) when (ex.InnerException is TimeoutException && !ct.IsCancellationRequested)
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            Console.Error.WriteLine($"Warning: store connect timed out after {builder.Timeout} s; retrying once");
        }
        catch (NpgsqlException ex) when (builder.SslMode == SslMode.Allow && ex is not PostgresException && !ct.IsCancellationRequested)
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            var plain = new NpgsqlConnectionStringBuilder(builder.ConnectionString) { SslMode = SslMode.Disable };
            var plainConnection = PostgresTlsChainPolicy.CreateConnection(plain.ConnectionString);
            try
            {
                await open(plainConnection, ct).ConfigureAwait(false);
                return plainConnection;
            }
            catch (PostgresException pg) when (pg.SqlState == PostgresErrorCodes.InvalidAuthorizationSpecification && ex.InnerException is not null)
            {
                await plainConnection.DisposeAsync().ConfigureAwait(false);
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(ex).Throw();
                throw;
            }
            catch
            {
                await plainConnection.DisposeAsync().ConfigureAwait(false);
                throw;
            }
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }

        var retry = PostgresTlsChainPolicy.CreateConnection(builder.ConnectionString);
        try
        {
            await open(retry, ct).ConfigureAwait(false);
            return retry;
        }
        catch
        {
            await retry.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Applies the session-level guards after connecting. Order matters: `work_mem` and `max_parallel_workers_per_gather` first,
    /// `temp_file_limit` last because it is superuser-only. On SQLSTATE 42501 for `temp_file_limit` it logs one
    /// warning to stderr and continues: a guard must never fail the connection.
    /// One combined SHOW (pg_settings, tagged `/* darling-export:session_guard */`) reads the current values first,
    /// and a guard already at least as strict (role-level defaults) is not re-SET.
    /// </summary>
    public static async Task ApplySessionGuardsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var current = await ReadCurrentGuardSettingsAsync(connection, ct).ConfigureAwait(false);
        var inheritedGuards = new List<string>();
        var appliedGuards = new List<string>();

        if (current.WorkMemKb.HasValue && current.WorkMemKb.Value <= 16 * 1024)
        {
            inheritedGuards.Add($"work_mem={current.WorkMemKb.Value}kB");
        }
        else
        {
            await using (var workMemCommand = new NpgsqlCommand(
                "/* darling-export:session_guard.work_mem */ SET work_mem = '16MB'", connection))
            {
                await workMemCommand.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
            appliedGuards.Add("work_mem=16MB");
        }

        if (current.MaxParallelWorkersPerGather.HasValue && current.MaxParallelWorkersPerGather.Value == 0)
        {
            inheritedGuards.Add("max_parallel_workers_per_gather=0");
        }
        else
        {
            await using (var parallelCommand = new NpgsqlCommand(
                "/* darling-export:session_guard.max_parallel_workers_per_gather */ SET max_parallel_workers_per_gather = 0", connection))
            {
                await parallelCommand.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
            appliedGuards.Add("max_parallel_workers_per_gather=0");
        }

        // temp_file_limit's setting value is -1 (disabled) or a size in KB; "already strict enough" means a finite
        // limit at or below 256MB. -1 (no limit) is never inherited as sufficient.
        if (current.TempFileLimitKb.HasValue && current.TempFileLimitKb.Value >= 0 && current.TempFileLimitKb.Value <= 256 * 1024)
        {
            inheritedGuards.Add($"temp_file_limit={current.TempFileLimitKb.Value}kB");
        }
        else
        {
            try
            {
                await using var tempFileLimitCommand = new NpgsqlCommand(
                    "/* darling-export:session_guard.temp_file_limit */ SET temp_file_limit = '256MB'", connection);
                await tempFileLimitCommand.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                appliedGuards.Add("temp_file_limit=256MB");
            }
            catch (PostgresException ex) when (ex.SqlState == "42501")
            {
                // insufficient_privilege: temp_file_limit is superuser-only. The role may not be a superuser; the run
                // continues without this guard rather than refusing the connection and breaking the whole export.
                // Every connection hits this, so the warning is written once per process.
                ExporterLog.WarnOnce(
                    "temp_file_limit",
                    "Warning: could not SET temp_file_limit (insufficient privilege). Ask Darling to run " +
                    "ALTER ROLE <exporter role> SET temp_file_limit = '256MB'. Continuing without this guard.");
            }
        }

        // Debug line (--verbose) listing guards applied vs inherited, so a test can prove this ran without a second session.
        ExporterLog.Debug(
            $"session_guard applied: {(appliedGuards.Count > 0 ? string.Join(", ", appliedGuards) : "(none)")}; " +
            $"inherited: {(inheritedGuards.Count > 0 ? string.Join(", ", inheritedGuards) : "(none)")}");
    }

    private sealed class CurrentGuardSettings
    {
        public int? WorkMemKb;
        public int? MaxParallelWorkersPerGather;
        public long? TempFileLimitKb;
    }

    /// <summary>
    /// One combined pg_settings round trip, tagged `/* darling-export:session_guard */`, for the three guard settings.
    /// </summary>
    private static async Task<CurrentGuardSettings> ReadCurrentGuardSettingsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var result = new CurrentGuardSettings();

        await using var command = new NpgsqlCommand(
            "/* darling-export:session_guard */ SELECT name, setting, unit FROM pg_settings " +
            "WHERE name IN ('work_mem', 'max_parallel_workers_per_gather', 'temp_file_limit')", connection);
        await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            var name = reader.GetString(0);
            var settingText = reader.IsDBNull(1) ? null : reader.GetString(1);
            var unit = reader.IsDBNull(2) ? null : reader.GetString(2);
            if (settingText is null || !long.TryParse(settingText, out var settingValue)) continue;

            // pg_settings reports work_mem/temp_file_limit's unit as "kB" (kibibytes) unless the DBA has
            // overridden it to a coarser unit; anything else is treated as already-in-kB (kB is standard).
            switch (name)
            {
                case "work_mem":
                    result.WorkMemKb = (int)ToKb(settingValue, unit);
                    break;
                case "max_parallel_workers_per_gather":
                    result.MaxParallelWorkersPerGather = (int)settingValue;
                    break;
                case "temp_file_limit":
                    result.TempFileLimitKb = settingValue < 0 ? settingValue : ToKb(settingValue, unit);
                    break;
            }
        }
        return result;
    }

    private static long ToKb(long value, string? unit) => unit switch
    {
        "kB" or null => value,
        "MB" => value * 1024,
        "GB" => value * 1024 * 1024,
        "8kB" => value * 8,
        _ => value,
    };
}
