/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Reflection;
using System.Text.RegularExpressions;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4773: <c>ManagedConfMigrationSteps.FailBetweenSteps</c> is one static field for the whole test process, and
/// two test classes set it to throw. If they run at the same time, one class's simulated crash lands inside the
/// other class's <c>WriteTwoSteps</c> call and fails a test that never asked for it. Both classes carry
/// <c>[Collection("managed-conf-crash-hook")]</c>, a collection that also runs alone, so nothing else can meet
/// the hook. These two tests fail when that stops being true, whether by removing the attribute, by dropping
/// <c>DisableParallelization</c>, or by adding a third class that sets the hook without joining the collection.
/// </summary>
public sealed class ManagedConfCrashHookCollectionTests
{
    private const string CollectionName = "managed-conf-crash-hook";

    /// <summary>
    /// An assignment of anything but <c>null</c> to the hook: the assignment that arms a crash. <c>(?!=)</c> keeps
    /// out a comparison (<c>== null</c>). The last lookahead also refuses whitespace, so the run of spaces before
    /// the value cannot give characters back and let <c>null</c> look like something else: it only passes once
    /// it has seen past all of them.
    /// </summary>
    private static readonly Regex ArmsTheHook = new(
        @"ManagedConfMigrationSteps\s*\.\s*FailBetweenSteps\s*=(?!=)\s*(?!\s|null\b)",
        RegexOptions.CultureInvariant);

    [Fact]
    public void TheClassesThatArmTheHook_ShareOneCollection_ThatRunsAlone()
    {
        foreach (var type in new[] { typeof(ManagedConfMigrationStepsTests), typeof(ManagedConfMigrationRunnerTests) })
        {
            var collection = type.GetCustomAttribute<CollectionAttribute>();
            Assert.True(
                collection is not null && collection.Name == CollectionName,
                $"{type.Name} sets ManagedConfMigrationSteps.FailBetweenSteps, a static shared by the whole test "
                + $"process, so it must carry [Collection(\"{CollectionName}\")]; found "
                + $"{(collection is null ? "no [Collection] attribute" : $"[Collection(\"{collection.Name}\")]")}.");
        }

        var definition = typeof(ManagedConfCrashHookCollection).GetCustomAttribute<CollectionDefinitionAttribute>();
        Assert.NotNull(definition);
        Assert.Equal(CollectionName, definition.Name);
        Assert.True(
            definition.DisableParallelization,
            $"The \"{CollectionName}\" collection must disable parallelization: without it the two classes are "
            + "serialized against each other only, and any other class that reaches WriteTwoSteps can still meet "
            + "a crash that was armed for someone else.");
    }


    /// <summary>
    /// The scan's pattern, run on strings. A test class that only clears the hook (<c>= null</c>, however it is
    /// spaced) or compares it (<c>== null</c>) cannot crash another class, so it must not count as arming the
    /// hook, or the scan would tell that class to join the collection. An assignment of a lambda arms it,
    /// whatever the lambda starts with.
    /// </summary>
    [Theory]
    [InlineData(" = null;", false)]
    [InlineData("=null;", false)]
    [InlineData(" =  null;", false)]
    [InlineData(" =\r\n            null;", false)]
    [InlineData(" == null", false)]
    [InlineData(" = () => throw new IOException()", true)]
    [InlineData(" = _ => throw new IOException()", true)]
    [InlineData(" =\r\n            () => throw new IOException()", true)]
    public void ArmsTheHook_MatchesAnAssignmentThatArms_NotOneThatClearsOrComparesTheHook(string afterTheName, bool expected)
    {
        Assert.Equal(expected, ArmsTheHook.IsMatch("ManagedConfMigrationSteps.FailBetweenSteps" + afterTheName));
    }

}
