using System.Globalization;
using System.Text.Json;

namespace PerformanceMonitor.Exporter.Run;

/// <summary>
/// Maps the JSON config (<see cref="ExporterConfig"/>) to the <see cref="RunSettings"/> the `run` verb
/// executes. One function, so `run --config F` and `run --settings F` share every rule after this point.
/// </summary>
public static class RunConfigMapping
{
    /// <summary>
    /// The settings for <paramref name="config"/>, loaded from <paramref name="configPath"/>. Throws a
    /// <see cref="ConfigException"/> (exit 2) for a config the scheduler cannot run yet.
    /// <para>The child is the flags-only `export ...` call when the config says only what the flags can say (a dpapi_file
    /// password, the default host, port and database, any application_name). The login pair is added only for a non-default
    /// login. Otherwise, or when the destination cannot be an `--upload` value (S3 endpoint, path style, checksum or credentials,
    /// Azure Blob), the child is `export --config F ...` and reads those from the file.</para>
    /// </summary>
    public static RunSettings ToRunSettings(ExporterConfig config, string configPath)
    {
        if (config.Schedule.HourlyStartMinute != 20)
        {
            throw new ConfigException($"schedule.hourly_start_minute: run supports only 20 for now, got {config.Schedule.HourlyStartMinute}");
        }

        var (upload, region, fromConfig) = UploadFor(config);
        var store = config.Store;
        var flagsOnly = !fromConfig && store.ConnectionStringEnv is null
            && store.Password is { Source: CredentialSources.DpapiFile }
            && store.Host == "127.0.0.1" && store.Port == 5641 && store.Database == "darling";

        string? pgUser = null, pgCredentialFile = null, applicationName = null;
        List<string> baseArgs = ["export"];
        if (flagsOnly)
        {
            applicationName = store.ApplicationName;
            var credentialFile = store.Password!.Path!;
            if (store.User != "darling" || !string.Equals(credentialFile, ExportOptions.DefaultCredentialFile, StringComparison.OrdinalIgnoreCase))
            {
                pgUser = store.User;
                pgCredentialFile = credentialFile;
            }
        }
        else
        {
            baseArgs = ["export", "--config", Path.GetFullPath(configPath)];
        }

        DateTime? startUtc = null;
        if (config.Schedule.StartUtc is { } start)
        {
            startUtc = DateTime.Parse(start, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal);
        }

        var families = config.Families;
        return new RunSettings
        {
            Store = store.Name,
            OutDir = config.Paths.Out,
            StateDir = config.Paths.State,
            LogDir = config.Paths.Logs,
            Upload = upload,
            UploadDestination = fromConfig,
            ChildExe = null,
            ChildBaseArgs = baseArgs,
            PgUser = pgUser,
            PgCredentialFile = pgCredentialFile,
            // The exporter's own defaults (shadow, raw) pass no flag, as an absent config\*.txt file does today.
            ProcedurePlanReuse = config.Export.ProcedurePlanReuse == "shadow" ? null : config.Export.ProcedurePlanReuse,
            QueryStoreSource = !families.QueryStore.Enabled || families.QueryStore.Source == "raw" ? null : families.QueryStore.Source,
            // Every call names the state folder. The region is named only when the destination sets one.
            ExportStateDir = config.Paths.State,
            AwsRegion = region,
            ApplicationName = applicationName,
            StatementTimeoutSeconds = store.StatementTimeoutSeconds,
            DuckdbMemoryLimit = config.Export.DuckdbMemoryLimit,
            DuckdbThreads = config.Export.DuckdbThreads,
            Families = new FamilySettings
            {
                FreshTables = families.Fresh.Tables?.ToList(),
                QueryStoreEnabled = families.QueryStore.Enabled,
                OptionalTables = families.Fresh.OptionalTables.ToList(),
                OptionalTablesFile = families.Fresh.OptionalTablesFile,
                // The defaults (3 and 15) map to null, which the plan reports as source "default".
                QueryStoreLagHours = families.QueryStore.LagHours == Planner.DefaultQueryStoreLag ? null : families.QueryStore.LagHours,
                FastWindowMinutes = families.Fast.WindowMinutes,
                LateRowMarginMinutes = families.Fast.LateRowMarginMinutes == Planner.DefaultLateMargin ? null : families.Fast.LateRowMarginMinutes,
            },
            Schedule = new ScheduleSettings
            {
                MaxWindowsPerFamily = config.Schedule.MaxWindowsPerFamily,
                MaxWindowAgeHours = config.Schedule.MaxWindowAgeHours,
                CutoffMinute = config.Schedule.CutoffMinute,
                StartUtc = startUtc,
            },
            MemoryGuard = new MemoryGuardSettings
            {
                Enabled = config.MemoryGuard.Enabled,
                MinFreeMb = config.MemoryGuard.MinFreeMb,
                StartMultiplier = config.MemoryGuard.StartMultiplier,
            },
            Restart = new RestartSettings
            {
                DelayMinutes = config.RestartDelay.Minutes,
                Detector = config.RestartDelay.Detector,
                DarlingServiceName = config.RestartDelay.DarlingServiceName,
                DarlingRuntimePath = config.RestartDelay.DarlingRuntimePath,
                File = config.RestartDelay.File,
                Command = config.RestartDelay.Command?.ToList(),
            },
            Retention = new RetentionSettings
            {
                LogDays = config.Retention.LogDays,
                LeftoverHours = config.Retention.LeftoverHours,
                OutHours = config.Retention.OutHours,
                TempHours = config.Retention.TempHours,
            },
            PostRun = config.PostRun is { } hook
                ? new PostRunSettings { Name = hook.Name, Command = hook.Command.ToList(), TimeoutSeconds = hook.TimeoutSeconds }
                : null,
        };
    }

    /// <summary>
    /// How the child uploads to `destination`. A bare s3 bucket, prefix and region is `--upload s3://bucket[/prefix]` with
    /// `--aws-region` (none when unset, so the AWS SDK resolves it). local is the folder joined with its prefix. No destination
    /// is the local folder next to paths.out. Every other form is FromConfig: the child reads the config file.
    /// hive_store_folder is refused.
    /// </summary>
    internal static (string? Upload, string? Region, bool FromConfig) UploadFor(ExporterConfig config)
    {
        if (config.Destination is not { } d)
        {
            var parent = Path.GetDirectoryName(Path.TrimEndingDirectorySeparator(config.Paths.Out)) ?? config.Paths.Out;
            return (Path.Combine(parent, "landing"), null, false);
        }

        Upload.UploadSettings parsed;
        try { parsed = Upload.UploadSettings.FromJson(d); }
        catch (ArgumentException ex) { throw new ConfigException(ex.Message); }

        switch (parsed)
        {
            case Upload.UploadSettings.S3 s3:
                if (s3.HiveStoreFolder) throw new ConfigException(HiveRefused);
                if (s3.EndpointUrl is not null || s3.ForcePathStyle || s3.Checksum != Upload.S3Checksum.Sha256
                    || s3.Credentials is not (null or Upload.S3Credentials.Default))
                {
                    return (null, null, true);
                }
                var prefix = s3.Prefix.Trim('/');
                return (prefix.Length == 0 ? $"s3://{s3.Bucket}" : $"s3://{s3.Bucket}/{prefix}", string.IsNullOrWhiteSpace(s3.Region) ? null : s3.Region, false);
            case Upload.UploadSettings.Local local:
                if (local.HiveStoreFolder) throw new ConfigException(HiveRefused);
                var path = LocalRoot(local);
                if (string.IsNullOrWhiteSpace(path)) throw new ConfigException("destination.path: must not be empty");
                return (path, null, false);
            case Upload.UploadSettings.AzureBlob azure:
                if (azure.HiveStoreFolder) throw new ConfigException(HiveRefused);
                return (null, null, true);
            default:
                throw new ConfigException($"destination.type: run does not support '{d.GetProperty("type").GetString()}'");
        }
    }

    private const string HiveRefused = "destination.hive_store_folder: run does not support it for now";

    private static string LocalRoot(Upload.UploadSettings.Local local) =>
        local.Prefix.Length == 0 ? local.Path : Path.Combine(local.Path, local.Prefix.Replace('/', Path.DirectorySeparatorChar));

    /// <summary>
    /// The local folder `run` uploads to, with the config key that names it: the destination's path joined with its prefix,
    /// or the default `landing` folder next to paths.out. Null for every other destination.
    /// </summary>
    public static (string Root, string Key)? LocalUploadRoot(ExporterConfig config)
    {
        if (config.Destination is not { } d)
        {
            var parent = Path.GetDirectoryName(Path.TrimEndingDirectorySeparator(config.Paths.Out)) ?? config.Paths.Out;
            return (Path.Combine(parent, "landing"), "paths.out");
        }

        try
        {
            return Upload.UploadSettings.FromJson(d) is Upload.UploadSettings.Local local && LocalRoot(local) is { Length: > 0 } root
                ? (root, "destination.path")
                : null;
        }
        catch (ArgumentException)
        {
            return null;
        }
    }

    /// <summary>Loads and maps a config file. Every failure is a <see cref="ConfigException"/>.</summary>
    public static RunSettings Load(string configPath, bool? isWindows = null) => LoadWithConfig(configPath, isWindows).Settings;

    /// <summary>Loads a config file and maps it, returning both. Every failure is a <see cref="ConfigException"/>.</summary>
    public static (RunSettings Settings, ExporterConfig Config) LoadWithConfig(string configPath, bool? isWindows = null)
    {
        try
        {
            var config = ConfigLoader.Load(configPath, isWindows);
            return (ToRunSettings(config, configPath), config);
        }
        catch (JsonException ex)
        {
            throw new ConfigException($"config: {ex.Message}");
        }
    }
}
