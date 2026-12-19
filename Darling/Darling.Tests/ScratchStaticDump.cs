using System;
using System.IO;
using System.Linq;
using System.Text;
using PerformanceMonitor.Analysis;
using Xunit;

namespace Darling.Tests;

public sealed class ScratchStaticDump
{
    [Fact]
    public void Dump()
    {
        var keys = typeof(PgTargetFactKeys).GetFields().Where(f => f.IsLiteral && f.FieldType == typeof(string)).Select(f => (string)f.GetRawConstantValue()!)
            .Where(k => k.StartsWith("PG_", StringComparison.Ordinal) || k.StartsWith("CONFIG_PG_", StringComparison.Ordinal) || k.StartsWith("ANOMALY_PG_", StringComparison.Ordinal))
            .Concat(new[] { "PG_WAIT_LWLock", "PG_BAD_ACTOR_QUERY", "CONFIG_PG_FOO", "ANOMALY_PG_FOO" }).Distinct().ToList();
        var sb = new StringBuilder();
        foreach (var k in keys)
        {
            var b = PgTargetAdvice.Static(k);
            sb.AppendLine("=== " + k + (b is null ? " NULL" : ""));
            if (b is null) continue;
            sb.AppendLine("H: " + b.Headline);
            sb.AppendLine("I: " + b.Investigation);
            sb.AppendLine("R: " + b.Remediation);
        }
        File.WriteAllText("static-dump.txt", sb.ToString());
    }
}
