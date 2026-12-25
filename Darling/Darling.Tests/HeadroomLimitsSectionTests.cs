/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10526: the get_headroom_projection limits section built from read facts, with no store: its bound, narrowing and status, and the
/// storage files note beside it.
/// </summary>
public sealed class HeadroomLimitsSectionTests
{
    private static readonly DateTime AsOf = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);

    private static readonly SqlServerEditionInfo Standard2022 = new(PerfCastPlatform.SqlServer, 16, "Standard Edition (64-bit)", 2);

    private static SqlLimitsStoreFacts Facts(IReadOnlyList<DatabaseFileSize> files, IReadOnlyList<IdentityCapacityLink>? identity = null) =>
        new(DarlingSqlLimitsReader.StatusOk, null, Standard2022, 2, 8, null,
            files.Count == 0 ? null : files.Select(f => f.DatabaseName).Distinct(StringComparer.Ordinal).Count(),
            [new WorkerThreadSample(AsOf.AddHours(-1), 20, 960, 0)], files, identity ?? [], 1, 8, AsOf.AddDays(-1), null, AsOf.AddDays(-1));

    /* A CPU answer at today's queries with a 50% weekly peak of 8 CPUs, as the CPU slice gives it. */
    private static CpuProjection Projection() =>
        new(null, 8, 2, 1.0, 50, [], [], null, null, null,
            new PerfCastSummary(new PerfCastSubject("server", "s"), 40, new PerfCastLimit("cpu", 80, "percent of today's CPUs", "80% of today's 8 CPUs"),
                new PerfCastHeadroom(PerfCastHeadroomState.NotReached, "queries", null, 1, null, "s"), [], false, null),
            false);

    private static readonly CpuProjectionRequest CpuRequest = new([], [], [], AsOf);

    private static JsonElement Section(HeadroomLimitsSection section) =>
        JsonDocument.Parse(JsonSerializer.Serialize(section.Limits)).RootElement;

    private static List<JsonElement> Findings(JsonElement section, string kind) =>
        section.GetProperty("findings").EnumerateArray().Where(f => f.GetProperty("kind").GetString() == kind).ToList();

    /// <summary>#13191: the page prints each basis and sentence and, with no finding listed, findings_note, so none holds a tool, column or
    /// argument name. next_call names what an MCP client can use, and is null when nothing needs a further call.</summary>
    [Fact]
    public void TheLimitsTextsHoldNoCodeName_AndNextCallNamesTheTools()
    {
        var identity = new IdentityCapacityLink("db1", "dbo", "orders", "id", 100, AtLimit: true, AsOf.AddDays(-1), null);
        var one = new DatabaseFileSize("db1", "half", false, 50, 100);
        var many = Enumerable.Range(1, 20).Select(i => new DatabaseFileSize("db1", "half" + i, false, 50, 100)).ToList();

        var whole = Section(DarlingMcpHeadroomLimits.Build(Facts([one], [identity]), CpuRequest, Projection(), null));
        var cut = Section(DarlingMcpHeadroomLimits.Build(Facts(many, [identity]), CpuRequest, Projection(), null));
        var plain = Section(DarlingMcpHeadroomLimits.Build(Facts([one]), CpuRequest, Projection(), null));

        foreach (var section in new[] { whole, cut, plain })
        {
            var texts = section.GetProperty("findings").EnumerateArray()
                .SelectMany(f => new[] { f.GetProperty("sentence").GetString(), f.GetProperty("limit").GetProperty("basis").GetString() })
                .Concat(section.GetProperty("assumptions").EnumerateArray().Select(a => a.GetProperty("sentence").GetString()))
                .Append(section.GetProperty("findings_note").GetString());
            Assert.All(texts, t => Assert.DoesNotMatch("[a-z]_[a-z]", t ?? string.Empty));
        }

        Assert.Single(Findings(whole, "identity_column"));
        Assert.Single(Findings(whole, "worker_threads"));
        Assert.Contains("get_identity_capacity", whole.GetProperty("next_call").GetString(), StringComparison.Ordinal);
        Assert.All(new[] { "database_name", "get_database_sizes", "get_identity_capacity" },
            name => Assert.Contains(name, cut.GetProperty("next_call").GetString(), StringComparison.Ordinal));
        Assert.Equal(JsonValueKind.Null, plain.GetProperty("next_call").ValueKind);
    }

    [Fact]
    public void ManyCrossedFilesAreCountedAndAFixedNumberListedCrossedFirst()
    {
        // 300 full growth-disabled files cross and 5 files at half their max do not.
        var files = Enumerable.Range(1, 300).Select(i => new DatabaseFileSize("db1", "full_" + i, false, 100, -1, 100, GrowthDisabled: true))
            .Concat(Enumerable.Range(1, 5).Select(i => new DatabaseFileSize("db1", "half_" + i, false, 50, 100)))
            .ToList();
        var section = DarlingMcpHeadroomLimits.Build(Facts(files), CpuRequest, Projection(), null);

        Assert.Equal(DarlingSqlLimitsReader.StatusOk, section.Status);
        Assert.Null(section.Note);
        var root = Section(section);
        var listed = Findings(root, "file_size");
        Assert.Equal(DarlingMcpHeadroomLimits.FilesListed, listed.Count);
        Assert.All(listed, f => Assert.True(f.GetProperty("crossed").GetBoolean()));
        Assert.Equal(300, root.GetProperty("findings_crossed").GetInt32());
        Assert.True(root.GetProperty("findings_total").GetInt32() >= 305);
        Assert.Contains("295 more files (290 crossed)", root.GetProperty("findings_note").GetString(), StringComparison.Ordinal);
        Assert.Single(Findings(root, "worker_threads"));
    }

    [Fact]
    public void EveryFileIsCountedOnceAndTheLeftOutFilesHaveOneCount()
    {
        // 5 full growth-disabled files cross and 20 files at half their max do not: 25 files evaluated, 10 listed, 15 left out.
        var files = Enumerable.Range(1, 5).Select(i => new DatabaseFileSize("db1", "full_" + i, false, 100, -1, 100, GrowthDisabled: true))
            .Concat(Enumerable.Range(1, 20).Select(i => new DatabaseFileSize("db1", "half_" + i, false, 50, 100)))
            .ToList();
        var root = Section(DarlingMcpHeadroomLimits.Build(Facts(files), CpuRequest, Projection(), null));
        var findings = root.GetProperty("findings").GetArrayLength();
        var listedFiles = Findings(root, "file_size");
        var note = root.GetProperty("findings_note").GetString();

        Assert.Equal(DarlingMcpHeadroomLimits.FilesListed, listedFiles.Count);
        Assert.Equal(5, listedFiles.Count(f => f.GetProperty("crossed").GetBoolean()));
        // Every other kind lists all of its findings here, so the total is the 25 files plus the other findings listed.
        Assert.Equal(25 + findings - listedFiles.Count, root.GetProperty("findings_total").GetInt32());
        Assert.Contains("Not listed: 15 more files (0 crossed).", note, StringComparison.Ordinal);
        Assert.DoesNotContain("files_not_listed", root.GetProperty("assumptions").EnumerateArray().Select(a => a.GetProperty("key").GetString()));

        // With no file crossed, the 10 files left out are still counted and named in the note.
        var uncrossed = Enumerable.Range(1, 20).Select(i => new DatabaseFileSize("db1", "half_" + i, false, 50, 100)).ToList();
        var quiet = Section(DarlingMcpHeadroomLimits.Build(Facts(uncrossed), CpuRequest, Projection(), null));
        Assert.Equal(20 + quiet.GetProperty("findings").GetArrayLength() - DarlingMcpHeadroomLimits.FilesListed, quiet.GetProperty("findings_total").GetInt32());
        Assert.Equal(JsonValueKind.String, quiet.GetProperty("findings_note").ValueKind);
        Assert.Contains("Not listed: 10 more files (0 crossed).", quiet.GetProperty("findings_note").GetString(), StringComparison.Ordinal);
        Assert.DoesNotContain("files_not_listed", quiet.GetProperty("assumptions").EnumerateArray().Select(a => a.GetProperty("key").GetString()));
    }

    private static string UnmeasuredSentence(JsonElement section) =>
        section.GetProperty("assumptions").EnumerateArray()
            .Single(a => a.GetProperty("key").GetString() == "file_used_not_collected").GetProperty("sentence").GetString()!;

    [Fact]
    public void TheUnmeasuredFileSentenceMatchesWhatTheListingShows()
    {
        /* #10651: 10 measured files fill the 10 file slots, and a growth-disabled file with no used space ranks after them, so the cap
           cuts it. Its assumption must not say it is listed, and the findings note counts it. */
        var measured = Enumerable.Range(1, DarlingMcpHeadroomLimits.FilesListed).Select(i => new DatabaseFileSize("db1", "half_" + i, false, 50, 100)).ToList();
        var unmeasured = new DatabaseFileSize("db1", "fixed", false, 100, -1, null, GrowthDisabled: true);

        var cut = Section(DarlingMcpHeadroomLimits.Build(Facts([.. measured, unmeasured]), CpuRequest, Projection(), null));
        var cutFiles = Findings(cut, "file_size");
        var cutSentence = UnmeasuredSentence(cut);
        Assert.Equal(DarlingMcpHeadroomLimits.FilesListed, cutFiles.Count);
        Assert.DoesNotContain(cutFiles, f => f.GetProperty("subject").GetString() == "db1 fixed");
        Assert.DoesNotContain("listed", cutSentence, StringComparison.Ordinal);
        Assert.EndsWith("it is ranked after the measured files.", cutSentence, StringComparison.Ordinal);
        Assert.Contains("Not listed: 1 more file (0 crossed).", cut.GetProperty("findings_note").GetString(), StringComparison.Ordinal);

        /* With one measured file fewer it fits, and the listing shows it after every measured file, the rank the same sentence gives. */
        var fits = Section(DarlingMcpHeadroomLimits.Build(Facts([.. measured.Skip(1), unmeasured]), CpuRequest, Projection(), null));
        var fitFiles = Findings(fits, "file_size");
        Assert.Equal(DarlingMcpHeadroomLimits.FilesListed, fitFiles.Count);
        Assert.Equal("db1 fixed", fitFiles[^1].GetProperty("subject").GetString());
        Assert.Equal(JsonValueKind.Null, fitFiles[^1].GetProperty("used").ValueKind);
        Assert.All(fitFiles.Take(fitFiles.Count - 1), f => Assert.Equal(JsonValueKind.Number, f.GetProperty("used").ValueKind));
        Assert.Equal(cutSentence, UnmeasuredSentence(fits));
    }

    [Fact]
    public void TwoUnmeasuredFilesAreRankedAfterTheMeasuredFilesInThePlural()
    {
        var files = new[]
        {
            new DatabaseFileSize("db1", "half", false, 50, 100),
            new DatabaseFileSize("db1", "fixed_1", false, 100, -1, null, GrowthDisabled: true),
            new DatabaseFileSize("db1", "fixed_2", false, 100, -1, null, GrowthDisabled: true),
        };
        var root = Section(DarlingMcpHeadroomLimits.Build(Facts(files), CpuRequest, Projection(), null));
        Assert.Contains("2 files", UnmeasuredSentence(root), StringComparison.Ordinal);
        Assert.Contains("growth is disabled", UnmeasuredSentence(root), StringComparison.Ordinal);
        Assert.Contains("after the measured files", UnmeasuredSentence(root), StringComparison.Ordinal);
    }

    private static List<string?> Keys(JsonElement section) =>
        section.GetProperty("assumptions").EnumerateArray().Select(a => a.GetProperty("key").GetString()).ToList();

    [Fact]
    public void ADatabaseLeftOutAsDroppedGetsItsSentence_EvenWhenEveryFileRowWasLeftOut()
    {
        /* #10651: database_name names Gone, whose rows the reader left out as a dropped database's. */
        var expected = $"No file size collection of Gone is read: none in the {SqlLimitsEngine.FileSizeDaysBack} days before the end of the window falls within {StorageHeadroomProjection.RecentSampleDays} days of the newest collection of the databases that remain, or the newest database states snapshot no longer lists it and none is newer than that snapshot, so no file or database size is checked for it.";
        string NotInFiles(JsonElement section) =>
            section.GetProperty("assumptions").EnumerateArray()
                .Single(a => a.GetProperty("key").GetString() == "database_not_in_files").GetProperty("sentence").GetString()!;

        // Kept's files are read.
        var some = Section(DarlingMcpHeadroomLimits.Build(
            Facts([new DatabaseFileSize("Kept", "Kept_data", false, 50, 100)]) with { FilesLeftOutAsDropped = true }, CpuRequest, Projection(), "Gone"));
        Assert.Equal(expected, NotInFiles(some));
        Assert.DoesNotContain("files_not_collected", Keys(some));

        // Every file row was Gone's, so no file is read, and file sizes were still collected.
        var all = Section(DarlingMcpHeadroomLimits.Build(Facts([]) with { FilesLeftOutAsDropped = true }, CpuRequest, Projection(), "Gone"));
        Assert.Equal(expected, NotInFiles(all));
        Assert.DoesNotContain("files_not_collected", Keys(all));
        Assert.Empty(Findings(all, "file_size"));

        // With no file row read at all, no file size was collected.
        var none = Section(DarlingMcpHeadroomLimits.Build(Facts([]), CpuRequest, Projection(), "Gone"));
        Assert.Contains("files_not_collected", Keys(none));
        Assert.DoesNotContain("database_not_in_files", Keys(none));
    }

    [Fact]
    public void EveryFileRowLeftOutAsDroppedSaysSoWithNoDatabaseName()
    {
        /* #10651: with no database_name and every file row a dropped database's, file sizes were collected, so files_not_collected's
           sentence (none collected in the last 7 days) is not so. */
        var all = Section(DarlingMcpHeadroomLimits.Build(Facts([]) with { FilesLeftOutAsDropped = true }, CpuRequest, Projection(), null));
        Assert.DoesNotContain("files_not_collected", Keys(all));
        Assert.Equal(
            $"Every database file size collection read in the {SqlLimitsEngine.FileSizeDaysBack} days before the end of the window is of a database the newest database states snapshot no longer lists, with none newer than that snapshot, so no file or database size is checked.",
            all.GetProperty("assumptions").EnumerateArray()
                .Single(a => a.GetProperty("key").GetString() == "files_only_dropped_databases").GetProperty("sentence").GetString());
        Assert.Empty(Findings(all, "file_size"));

        // With some files kept, the rows left out change nothing here.
        var some = Section(DarlingMcpHeadroomLimits.Build(
            Facts([new DatabaseFileSize("Kept", "Kept_data", false, 50, 100)]) with { FilesLeftOutAsDropped = true }, CpuRequest, Projection(), null));
        Assert.DoesNotContain("files_only_dropped_databases", Keys(some));
        Assert.Single(Findings(some, "file_size"));
    }

    [Fact]
    public void ANeedInLogicalCpusOverACapInCoresRendersNoUseAndNoVerdict()
    {
        /* #10651: 8 sockets of 4 cores on a physical host with no logical CPU count, on Standard (4 sockets, so a 16-core cap). The CPU
           slice's 50% weekly peak of 40 CPUs is a need of 20 logical CPUs, which does not convert to cores, so the rendered finding has no
           used and the state no_data, never 20 against 16 as not_reached. */
        var facts = Facts([]) with { CpuCount = null, SocketCount = 8, CoresPerSocket = 4, VirtualMachineType = "NONE" };
        JsonElement Needed(int todayCpus) =>
            Findings(Section(DarlingMcpHeadroomLimits.Build(facts, CpuRequest, Projection() with { TodayCpuCount = todayCpus }, null)), "edition_cores")
                .Single(f => f.GetProperty("subject").GetString() == SqlLimitsEngine.CoresNeededSubject);

        var over = Needed(40);
        Assert.Equal(JsonValueKind.Null, over.GetProperty("used").ValueKind);
        Assert.Equal("no_data", over.GetProperty("state").GetString());
        Assert.False(over.GetProperty("crossed").GetBoolean());
        Assert.Equal(16.0, over.GetProperty("limit").GetProperty("value").GetDouble());
        Assert.Equal(
            "At today's queries, CPU needs 20 logical CPUs on this physical host, more than the 16 cores this edition can use. The store has no logical CPU count for this server, so the need does not convert to cores and no crossing is claimed.",
            over.GetProperty("sentence").GetString());

        // A need of 12 logical CPUs is within the 16 cores, a logical CPU being at most one core, so it keeps its use and verdict.
        var within = Needed(24);
        Assert.Equal(12.0, within.GetProperty("used").GetDouble());
        Assert.Equal("not_reached", within.GetProperty("state").GetString());
    }

    [Fact]
    public void TheStorageFilesNoteReadsRightForOneFile()
    {
        Assert.StartsWith("The 1 file nearest its limit is listed: ", DarlingMcpHeadroomTools.StorageFilesNote(1, 2, budgetCut: true), StringComparison.Ordinal);
        Assert.StartsWith("The 2 files nearest their limit are listed: ", DarlingMcpHeadroomTools.StorageFilesNote(2, 3, budgetCut: false), StringComparison.Ordinal);
        Assert.Null(DarlingMcpHeadroomTools.StorageFilesNote(3, 3, budgetCut: false));
    }

    [Fact]
    public void FewFindingsAreAllListedWithNoNote()
    {
        var section = DarlingMcpHeadroomLimits.Build(Facts([new DatabaseFileSize("db1", "f1", false, 50, 100)]), CpuRequest, Projection(), null);
        var root = Section(section);
        Assert.Equal(root.GetProperty("findings").GetArrayLength(), root.GetProperty("findings_total").GetInt32());
        Assert.Equal(JsonValueKind.Null, root.GetProperty("findings_note").ValueKind);
        Assert.Equal("SQL Server 2022 Standard", root.GetProperty("edition").GetProperty("product").GetString());
    }

    [Fact]
    public void DatabaseNameNarrowsFilesAndIdentityColumnsAndKeepsTheServerLimits()
    {
        var files = new[]
        {
            new DatabaseFileSize("db1", "a", false, 50, 100),
            new DatabaseFileSize("db2", "b", false, 60, 100),
        };
        var identity = new[]
        {
            new IdentityCapacityLink("db1", "dbo", "t1", "id", 10, false, AsOf, null),
            new IdentityCapacityLink("db2", "dbo", "t2", "id", 20, false, AsOf, null),
        };
        var root = Section(DarlingMcpHeadroomLimits.Build(Facts(files, identity), CpuRequest, Projection(), "db2"));

        Assert.Equal("db2 b", Assert.Single(Findings(root, "file_size")).GetProperty("subject").GetString());
        Assert.Equal("db2.dbo.t2.id", Assert.Single(Findings(root, "identity_column")).GetProperty("subject").GetString());
        Assert.Single(Findings(root, "worker_threads"));
        Assert.Equal(2.0, Assert.Single(Findings(root, "databases_per_instance")).GetProperty("used").GetDouble());

        // Spaces around the name are trimmed, as the storage section and the reply's database field trim them.
        var padded = Section(DarlingMcpHeadroomLimits.Build(Facts(files, identity), CpuRequest, Projection(), " db2 "));
        Assert.Equal("db2 b", Assert.Single(Findings(padded, "file_size")).GetProperty("subject").GetString());

        // Then the name is matched exactly: another case is another database.
        var other = Section(DarlingMcpHeadroomLimits.Build(Facts(files, identity), CpuRequest, Projection(), "DB2"));
        Assert.Empty(Findings(other, "file_size"));
        var keys = other.GetProperty("assumptions").EnumerateArray().Select(a => a.GetProperty("key").GetString()).ToList();
        Assert.Contains("database_not_in_files", keys);
        Assert.DoesNotContain("files_not_collected", keys);
    }

    [Fact]
    public void ReaderStatusesOtherThanOkGiveNoSectionAndTheReadersReason()
    {
        var facts = new SqlLimitsStoreFacts(DarlingSqlLimitsReader.StatusUnavailable, "no row yet", null, null, null, null, null, [], [], [], null, null, null, null, null);
        var section = DarlingMcpHeadroomLimits.Build(facts, CpuRequest, Projection(), null);
        Assert.Equal(DarlingSqlLimitsReader.StatusUnavailable, section.Status);
        Assert.Null(section.Limits);
        Assert.Equal("no row yet", section.Note);
    }

    /* #11008: a file withheld as another database's (its database's files carry another guid than a server properties row with a later
       collection time) shows no limit value, only the basis saying it is not known, while another database's file that cannot grow and
       whose used space was not collected keeps its own size as its limit. */
    [Fact]
    public void AFileWithheldAsAnotherDatabasesShowsNoLimitValue()
    {
        var azure = new SqlServerEditionInfo(PerfCastPlatform.AzureSqlDatabase, null, "Business Critical", 5, "BC_DC_16", "app") with { FilesOfAnotherDatabase = true };
        var files = new[]
        {
            new DatabaseFileSize("app", "app_capped", false, 20_480, 20_480),
            new DatabaseFileSize("app", "app_full", false, 8_000, -1, UsedSizeMb: 8_000, GrowthDisabled: true),
            new DatabaseFileSize("other", "other_frozen", false, 6_000, -1, GrowthDisabled: true),
        };
        var facts = new SqlLimitsStoreFacts(DarlingSqlLimitsReader.StatusOk, null, azure, 16, 16, null, 2, [], files, [], null, null,
            AsOf.AddDays(-1), null, AsOf.AddDays(-1));
        var rows = Findings(Section(DarlingMcpHeadroomLimits.Build(facts, CpuRequest, Projection(), null)), "file_size");

        foreach (var subject in new[] { "app app_capped", "app app_full" })
        {
            var row = Assert.Single(rows, r => r.GetProperty("subject").GetString() == subject);
            var limit = row.GetProperty("limit");
            Assert.Equal(JsonValueKind.Null, limit.GetProperty("value").ValueKind);
            Assert.Equal("not known, because the file may be another database's", limit.GetProperty("basis").GetString());
            Assert.Equal(JsonValueKind.Null, row.GetProperty("used").ValueKind);
            Assert.Equal("no_data", row.GetProperty("state").GetString());
        }

        var frozen = Assert.Single(rows, r => r.GetProperty("subject").GetString() == "other other_frozen");
        Assert.Equal(6_000d, frozen.GetProperty("limit").GetProperty("value").GetDouble());
        Assert.Equal("the file's current size, because its growth is disabled", frozen.GetProperty("limit").GetProperty("basis").GetString());
        Assert.Equal(JsonValueKind.Null, frozen.GetProperty("used").ValueKind);
    }

    /* #10905: a General Purpose Managed Instance at the classic 100 user databases and under Next-gen's 500 keeps its row in the section:
       no date, with its count as used, no crossing, and counted in findings_total, beside the between-caps assumption. */
    [Fact]
    public void AManagedInstanceRowBetweenTheCaps_ReachesTheSectionAsNoDate_WithItsUse()
    {
        var generalPurpose = new SqlServerEditionInfo(PerfCastPlatform.AzureSqlManagedInstance, null, "General Purpose", 8);
        var files = new[] { "master", "model", "msdb", "tempdb", "Sales" }.Select(d => new DatabaseFileSize(d, d + "_data", false, 25, null)).ToList();
        var facts = new SqlLimitsStoreFacts(DarlingSqlLimitsReader.StatusOk, null, generalPurpose, 8, 8, null, 100, [], files, [], null, null,
            AsOf.AddDays(-1), null, AsOf.AddDays(-1));
        var root = Section(DarlingMcpHeadroomLimits.Build(facts, CpuRequest, Projection(), null));

        var row = Assert.Single(Findings(root, "databases_per_instance"));
        Assert.Equal("no_date", row.GetProperty("state").GetString());
        Assert.Equal(100d, row.GetProperty("used").GetDouble());
        Assert.False(row.GetProperty("crossed").GetBoolean());
        Assert.Equal(root.GetProperty("findings").GetArrayLength(), root.GetProperty("findings_total").GetInt32());
        Assert.Contains(root.GetProperty("assumptions").EnumerateArray(), a => a.GetProperty("key").GetString() == "managed_instance_databases_between_caps");
    }

    [Fact]
    public void CoresNeededAreTheProjectedPeakShareOfTodaysCpus()
    {
        Assert.Equal(4.0, DarlingMcpHeadroomLimits.CoresNeeded(Projection()));
        Assert.Null(DarlingMcpHeadroomLimits.CoresNeeded(Projection() with { TodayCpuCount = null }));
        Assert.Null(DarlingMcpHeadroomLimits.CoresNeeded(Projection() with { NoProjectionReason = "none" }));
    }
}
