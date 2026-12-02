/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Reflection.Emit;
using System.Reflection.Metadata;
using System.Reflection.Metadata.Ecma335;
using System.Reflection.PortableExecutable;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Every Darling.Tests class that reads the live SQL Server host variable (#10276) is either in the nightly live SQL leg
/// or names why one SQL Server container cannot run it. The class says which with one trait: <c>[Trait("LiveSql", "leg")]</c>
/// puts it in the leg (nightly.yml, <c>darling-live-sql</c>, which runs the classes that carry the trait, one test host each),
/// and <c>[Trait("LiveSql", "cannot-run: &lt;reason&gt;")]</c> keeps it out with the reason in the trait value.
///
/// <para>The readers are found in the compiled test assembly, not in source text: a class reads the variable when the
/// IL of any of its methods (its lambdas and async state machines are nested types, mapped back to the class that declares
/// them) loads the string literal that names it. The variable is spelled from three parts here so that this file's own IL
/// does not hold the literal. A scan that finds no reader at all, or misses a class that is labelled and does read it,
/// fails too, so a broken scan cannot pass for an empty list.</para>
/// </summary>
[Trait("Stage", "Guard")]
public sealed class LiveSqlLegCensusTests
{
    /// <summary>
    /// The trait the leg runs, <c>Name=Value</c>, read from the one file the leg's script reads too
    /// (<c>.github/scripts/live-sql-leg-trait.txt</c>, copied beside the test binary), so the script and this census cannot name different labels.
    /// </summary>
    private static (string Name, string Value) LegTrait()
    {
        var path = Path.Combine(AppContext.BaseDirectory, "Fixtures", "live-sql-leg-trait.txt");
        Assert.True(
            File.Exists(path),
            "live-sql-leg-trait.txt was not copied beside the test binary. Darling.Tests.csproj links .github/scripts/live-sql-leg-trait.txt into Fixtures; restore that item.");
        var text = File.ReadAllText(path).Trim();
        var split = text.IndexOf('=', StringComparison.Ordinal);
        Assert.True(split > 0 && split < text.Length - 1, $"live-sql-leg-trait.txt holds \"{text}\"; it takes one line, Name=Value.");
        return (text[..split], text[(split + 1)..]);
    }

    /// <summary>The trait that labels a class.</summary>
    private static string TraitName => LegTrait().Name;

    /// <summary>The trait value of a class the leg runs.</summary>
    private static string InLeg => LegTrait().Value;

    /// <summary>The start of the trait value of a class the leg cannot run, followed by the reason.</summary>
    private const string CannotRunPrefix = "cannot-run: ";

    private static readonly string s_hostVariable = string.Join("_", "DARLING", "TEST", "SQL");

    private static readonly Assembly s_testAssembly = typeof(LiveSqlLegCensusTests).Assembly;

    private static string LabelOf(Type type)
    {
        var labels = type.GetCustomAttributes<TraitAttribute>(inherit: false)
            .Where(trait => string.Equals(trait.Name, TraitName, StringComparison.Ordinal))
            .Select(trait => trait.Value)
            .ToList();
        return labels.Count switch
        {
            0 => string.Empty,
            1 => labels[0],
            _ => throw new InvalidOperationException($"{type.FullName} carries the {TraitName} trait {labels.Count} times; it takes one."),
        };
    }

    /// <summary>
    /// A trait value is a label when it is the leg's value, or the cannot-run prefix followed by a reason of ten characters or more (a word the
    /// reader can act on, not a placeholder).
    /// </summary>
    private static bool IsLabel(string label) =>
        label == InLeg
        || (label.StartsWith(CannotRunPrefix, StringComparison.Ordinal) && label.Length >= CannotRunPrefix.Length + 10);

    [Fact]
    public void TheScan_FindsTheClassesThatReadTheHost_AndTheRemediationClassIsOne()
    {
        var readers = LiveSqlReaderScan.TopLevelTypesLoadingString(s_testAssembly, s_hostVariable);

        Assert.NotEmpty(readers);
        Assert.Contains(typeof(RemediationLiveSqlTests).FullName!, readers);
        Assert.DoesNotContain(typeof(LiveSqlLegCensusTests).FullName!, readers);
        Assert.Contains(readers, name => LabelOf(s_testAssembly.GetType(name, throwOnError: true)!) == InLeg);
    }

    [Theory]
    [InlineData("cannot-run: needs an availability group with two replicas", true)]
    [InlineData("cannot-run: 0123456789", true)]
    [InlineData("cannot-run: 012345678", false)]
    [InlineData("cannot-run: short", false)]
    [InlineData("cannot-run: ", false)]
    [InlineData("cannot-run:needs two replicas of one group", false)]
    [InlineData("Cannot-run: needs two replicas of one group", false)]
    [InlineData("cannot-run", false)]
    [InlineData("needs two replicas of one group", false)]
    [InlineData("", false)]
    public void TheLabelCheck_TakesACannotRunWithAReason_AndRefusesTheMalformedOnes(string label, bool accepted)
    {
        Assert.Equal(accepted, IsLabel(label));
    }

    [Fact]
    public void TheLabelCheck_TakesTheLegValueTheFileNames_AndNothingThatOnlyLooksLikeIt()
    {
        Assert.True(IsLabel(InLeg));
        Assert.False(IsLabel(InLeg.ToUpperInvariant()));
        Assert.False(IsLabel(InLeg + " "));
        Assert.False(IsLabel(InLeg + "s"));
        Assert.False(IsLabel(InLeg[..^1]));
    }

    [Fact]
    public void EveryClassThatReadsTheHost_IsInTheLegOrNamesWhyItCannotRun()
    {
        var readers = LiveSqlReaderScan.TopLevelTypesLoadingString(s_testAssembly, s_hostVariable);

        var unlabelled = new List<string>();
        var malformed = new List<string>();
        foreach (var name in readers)
        {
            var type = s_testAssembly.GetType(name, throwOnError: true)!;
            var label = LabelOf(type);
            if (label.Length == 0)
            {
                unlabelled.Add(name);
            }
            else if (!IsLabel(label))
            {
                malformed.Add($"{name} carries \"{label}\"");
            }
        }

        Assert.True(
            unlabelled.Count == 0,
            $"These Darling.Tests classes read {s_hostVariable} and carry no [Trait(\"{TraitName}\", ...)]: {string.Join(", ", unlabelled)}. "
            + $"Add [Trait(\"{TraitName}\", \"{InLeg}\")] to run the class in the nightly live SQL leg (nightly.yml, darling-live-sql), "
            + $"or [Trait(\"{TraitName}\", \"{CannotRunPrefix}<what one SQL Server container cannot give it>\")] and let the class skip with the same reason.");
        Assert.True(
            malformed.Count == 0,
            $"The {TraitName} trait takes \"{InLeg}\" or \"{CannotRunPrefix}\" and a reason of ten characters or more: {string.Join("; ", malformed)}.");
    }

    [Fact]
    public void EveryLabelledClass_ReadsTheHostInItsOwnCode()
    {
        var readers = LiveSqlReaderScan.TopLevelTypesLoadingString(s_testAssembly, s_hostVariable);

        var staleLabels = s_testAssembly.GetTypes()
            .Where(type => !type.IsNested && LabelOf(type).Length > 0 && !readers.Contains(type.FullName!))
            .Select(type => type.FullName!)
            .OrderBy(name => name, StringComparer.Ordinal)
            .ToList();

        Assert.True(
            staleLabels.Count == 0,
            $"These classes carry a [Trait(\"{TraitName}\", ...)] but no method of theirs loads {s_hostVariable}, so the census cannot see their reads any more "
            + $"(a read moved into a shared helper hides the class from the scan): {string.Join(", ", staleLabels)}.");
    }
}

/// <summary>
/// Finds the top-level types of an assembly whose compiled code loads one string literal. It walks the IL of every method
/// body with the opcode table, so an operand that happens to look like a string token is never read as one, and it takes
/// the declaring type of nested types (async state machines, closures) so a class owns what its lambdas load.
/// </summary>
internal static class LiveSqlReaderScan
{
    private static readonly OpCode[] s_oneByte = new OpCode[256];

    private static readonly OpCode[] s_twoByte = new OpCode[256];

    static LiveSqlReaderScan()
    {
        foreach (var field in typeof(OpCodes).GetFields(BindingFlags.Public | BindingFlags.Static))
        {
            if (field.GetValue(null) is not OpCode opCode)
            {
                continue;
            }

            var value = (ushort)opCode.Value;
            if (opCode.Size == 1)
            {
                s_oneByte[value & 0xFF] = opCode;
            }
            else
            {
                s_twoByte[value & 0xFF] = opCode;
            }
        }
    }

    internal static SortedSet<string> TopLevelTypesLoadingString(Assembly assembly, string literal)
    {
        var found = new SortedSet<string>(StringComparer.Ordinal);
        using var stream = File.OpenRead(assembly.Location);
        using var peReader = new PEReader(stream);
        var metadata = peReader.GetMetadataReader();

        foreach (var typeHandle in metadata.TypeDefinitions)
        {
            var type = metadata.GetTypeDefinition(typeHandle);
            foreach (var methodHandle in type.GetMethods())
            {
                var method = metadata.GetMethodDefinition(methodHandle);
                if (method.RelativeVirtualAddress == 0)
                {
                    continue;
                }

                var il = peReader.GetMethodBody(method.RelativeVirtualAddress).GetILBytes();
                if (il is not null && LoadsString(metadata, il, literal))
                {
                    found.Add(TopLevelName(metadata, typeHandle));
                    break;
                }
            }
        }

        return found;
    }

    private static string TopLevelName(MetadataReader metadata, TypeDefinitionHandle handle)
    {
        var type = metadata.GetTypeDefinition(handle);
        while (!type.GetDeclaringType().IsNil)
        {
            type = metadata.GetTypeDefinition(type.GetDeclaringType());
        }

        var ns = metadata.GetString(type.Namespace);
        var name = metadata.GetString(type.Name);
        return ns.Length == 0 ? name : ns + "." + name;
    }

    private static bool LoadsString(MetadataReader metadata, byte[] il, string literal)
    {
        var at = 0;
        while (at < il.Length)
        {
            var first = il[at++];
            var opCode = first == 0xFE ? s_twoByte[il[at++]] : s_oneByte[first];
            switch (opCode.OperandType)
            {
                case OperandType.InlineNone:
                    break;
                case OperandType.ShortInlineBrTarget:
                case OperandType.ShortInlineI:
                case OperandType.ShortInlineVar:
                    at += 1;
                    break;
                case OperandType.InlineVar:
                    at += 2;
                    break;
                case OperandType.InlineI8:
                case OperandType.InlineR:
                    at += 8;
                    break;
                case OperandType.InlineSwitch:
                    at += 4 + (4 * BitConverter.ToInt32(il, at));
                    break;
                case OperandType.InlineString:
                    var token = BitConverter.ToInt32(il, at);
                    at += 4;
                    var handle = MetadataTokens.UserStringHandle(token & 0x00FFFFFF);
                    if (string.Equals(metadata.GetUserString(handle), literal, StringComparison.Ordinal))
                    {
                        return true;
                    }

                    break;
                default:
                    at += 4;
                    break;
            }
        }

        return false;
    }
}
