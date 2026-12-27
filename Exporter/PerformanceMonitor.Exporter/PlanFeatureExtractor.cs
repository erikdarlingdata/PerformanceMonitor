using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.ExceptionServices;
using System.Text;
using System.Threading;
using System.Xml;
using System.Xml.Linq;
using PerformanceMonitor.PlanAnalysis;

namespace PerformanceMonitor.Exporter;

/// <summary>
/// One row per output table for a single plan_digest: the flat statement-level features (<see cref="PlanFeatureRow"/>) and
/// the two child tables (<see cref="PlanWarningRow"/>, <see cref="PlanMissingIndexRow"/>).
/// </summary>
public sealed record PlanFeatureResult(
    IReadOnlyList<PlanFeatureRow> Features,
    IReadOnlyList<PlanWarningRow> Warnings,
    IReadOnlyList<PlanMissingIndexRow> MissingIndexes);

public sealed record PlanFeatureRow(
    string PlanDigest,
    int StatementOrdinal,
    int FeatureVersion,
    string ExtractionStatus,
    string? QueryPlanHash,
    string? QueryHash,
    string? StatementType,
    int? CardinalityEstimationModel,
    long? CompileTimeMs,
    long? CompileMemoryKb,
    long? CompileCpuMs,
    int? DegreeOfParallelism,
    int? EffectiveDop,
    double? EstimatedSubtreeCost,
    double? EstimatedRows,
    long? MemoryGrantRequestedKb,
    long? MemoryGrantGrantedKb,
    long? MemoryGrantMaxUsedKb,
    long? MemoryGrantWaitMs,
    bool? RetrievedFromCache,
    string? NonParallelReason,
    long? CachedPlanSizeKb,
    int? OperatorCount,
    string? PhysicalOps,
    int? MissingIndexCount,
    int? WarningCount,
    long PlanXmlBytes);

public sealed record PlanWarningRow(
    string PlanDigest,
    int StatementOrdinal,
    int FeatureVersion,
    int WarningSeq,
    string WarningType,
    string Severity,
    string Message,
    double? MaxBenefitPercent,
    string? SpillType,
    long? SpillGrantedKb,
    long? SpillUsedKb,
    long? SpillWritesToTempDb,
    long? SpillReadsFromTempDb);

public sealed record PlanMissingIndexRow(
    string PlanDigest,
    int StatementOrdinal,
    int FeatureVersion,
    int IndexSeq,
    string DatabaseName,
    string SchemaName,
    string TableName,
    double Impact,
    string? EqualityColumns,
    string? InequalityColumns,
    string? IncludeColumns,
    string CreateStatement);

/// <summary>
/// Turns one SQL Server showplan XML document into rows for plan_features, plan_warnings and plan_missing_indexes. Pure:
/// no store or upload I/O. Never throws: a parse or analysis failure becomes an <c>ExtractionStatus</c>, because a bad plan
/// must not stop the export run that carries it. A stack overflow cannot be caught and ends the process, so recursion is
/// bounded: a plan nested deeper than <see cref="MaxRelOpDepth"/> or <see cref="MaxElementDepth"/> is not parsed
/// (<c>too_deep</c>), and every parse runs on a thread with a <see cref="ParseStackBytes"/> stack.
/// </summary>
public static class PlanFeatureExtractor
{
    /// <summary>
    /// Bump when the rows for the same plan XML change (a warning message or its number format, an analyzer or parser rule,
    /// the PlanAnalysis build), so each digest is parsed again and old and new rows stay apart in the lake.
    /// </summary>
    public const int FeatureVersion = 9;

    /// <summary>
    /// Parse cap (16 MiB). Measured real plans top out at 3.6 MB; this guards against a runaway document: it is never
    /// parsed.
    /// </summary>
    public const int MaxParseChars = 16 * 1024 * 1024;

    /// <summary>
    /// Deepest RelOp nesting that is parsed. <c>ShowPlanParser.ParseRelOp</c> recurses once per RelOp with a frame of about
    /// 12 KB, so 512 levels need about 8 MB of the <see cref="ParseStackBytes"/> stack. A 1 MB stack overflows at 80 levels.
    /// </summary>
    public const int MaxRelOpDepth = 512;

    /// <summary>
    /// Deepest XML element nesting that is parsed. The parser and analyzer also recurse through nested scalar operators
    /// (<c>ScopedDescendants</c> nests one iterator per level, about 0.4 KB), so 8,192 levels need about 4 MB.
    /// </summary>
    public const int MaxElementDepth = 8192;

    /// <summary>
    /// Stack of the thread that parses and analyzes one plan. Thread-pool threads and the main thread on Windows have 1 MB, and
    /// a stack overflow ends the process. 64 MB is reserved address space, committed only when used, and over 4 times what the
    /// depth limits above need together.
    /// </summary>
    public const int ParseStackBytes = 64 * 1024 * 1024;

    public static PlanFeatureResult Extract(string planDigest, string xml)
    {
        var planXmlBytes = (long)Encoding.UTF8.GetByteCount(xml);
        if (xml.Length > MaxParseChars)
        {
            return StatusOnly(planDigest, "oversized", planXmlBytes);
        }

        // The parser recurses on nesting depth, so a plan nested deeper than the limits is never handed to it.
        if (ExceedsDepthLimits(xml))
        {
            return StatusOnly(planDigest, "too_deep", planXmlBytes);
        }

        // Parse and analyze on a thread with a known, large stack instead of whatever stack the caller is on.
        PlanFeatureResult? result = null;
        ExceptionDispatchInfo? failure = null;
        var thread = new Thread(
            () =>
            {
                try
                {
                    result = ExtractCore(planDigest, xml, planXmlBytes);
                }
                catch (Exception ex)
                {
                    failure = ExceptionDispatchInfo.Capture(ex);
                }
            },
            ParseStackBytes)
        {
            IsBackground = true,
            Name = "plan-feature-extract",
        };
        thread.Start();
        thread.Join();
        failure?.Throw();
        return result!;
    }

    private static PlanFeatureResult StatusOnly(string planDigest, string status, long planXmlBytes) =>
        new(
            new[] { EmptyRow(planDigest, status, planXmlBytes) },
            Array.Empty<PlanWarningRow>(),
            Array.Empty<PlanMissingIndexRow>());

    /// <summary>
    /// One forward-only <see cref="XmlReader"/> pass (no recursion, no DOM) that reports whether the document nests deeper than
    /// <see cref="MaxElementDepth"/> elements or <see cref="MaxRelOpDepth"/> RelOp elements. A document the reader cannot read to
    /// the end is not reported here: the parser turns it into <c>parse_failed</c>.
    /// </summary>
    internal static bool ExceedsDepthLimits(string xml)
    {
        try
        {
            var settings = new XmlReaderSettings
            {
                DtdProcessing = DtdProcessing.Prohibit,
                XmlResolver = null,
            };
            using var stringReader = new System.IO.StringReader(xml);
            using var reader = XmlReader.Create(stringReader, settings);

            // Element depth of each open RelOp, so the RelOp depth is the count of open RelOps.
            var openRelOpDepths = new Stack<int>();
            while (reader.Read())
            {
                switch (reader.NodeType)
                {
                    case XmlNodeType.Element:
                        if (reader.Depth + 1 > MaxElementDepth)
                            return true;
                        if (reader.LocalName == "RelOp" && !reader.IsEmptyElement)
                        {
                            openRelOpDepths.Push(reader.Depth);
                            if (openRelOpDepths.Count > MaxRelOpDepth)
                                return true;
                        }
                        break;
                    case XmlNodeType.EndElement:
                        if (openRelOpDepths.Count > 0 && openRelOpDepths.Peek() == reader.Depth && reader.LocalName == "RelOp")
                            openRelOpDepths.Pop();
                        break;
                }
            }
        }
        catch (XmlException)
        {
            // Malformed XML: ShowPlanParser.Parse reports it as parse_failed.
        }

        return false;
    }

    private static PlanFeatureResult ExtractCore(string planDigest, string xml, long planXmlBytes)
    {
        ParsedPlan plan;
        try
        {
            plan = ShowPlanParser.Parse(xml);
            // The analyzer only, never PlanAnalysisPipeline.Run: scoring would fill max_benefit_percent and change the exported
            // rows. A change of that kind is a feature_version bump, not a refactor. BenefitScorerWiringTests lists this file
            // as its one exception for that reason.
            PlanAnalyzer.Analyze(plan);
        }
        catch
        {
            return StatusOnly(planDigest, "parse_failed", planXmlBytes);
        }

        // ShowPlanParser.Parse does not throw: a malformed document, a plan past its depth limit and any exception in the tree
        // walk set ParseError and leave the partial plan, so none of it is reported as features.
        // A well-formed non-showplan document has no batches and no Version. Checking that instead of a second XDocument.Parse
        // keeps the parse count at one per plan.
        if (!string.IsNullOrWhiteSpace(plan.ParseError) || (plan.Batches.Count == 0 && plan.BuildVersion is null))
        {
            return new PlanFeatureResult(
                new[] { EmptyRow(planDigest, "parse_failed", planXmlBytes) },
                Array.Empty<PlanWarningRow>(),
                Array.Empty<PlanMissingIndexRow>());
        }

        var statements = plan.Batches.SelectMany(b => b.Statements).ToList();

        if (statements.Count == 0)
        {
            return new PlanFeatureResult(
                new[] { EmptyRow(planDigest, "no_statements", planXmlBytes) },
                Array.Empty<PlanWarningRow>(),
                Array.Empty<PlanMissingIndexRow>());
        }

        var features = new List<PlanFeatureRow>(statements.Count);
        var warnings = new List<PlanWarningRow>();
        var missingIndexes = new List<PlanMissingIndexRow>();

        var ordinal = 0;
        foreach (var statement in statements)
        {
            ordinal++;

            var operatorCount = CountNodes(statement.RootNode);
            var physicalOps = string.Join(',', DistinctPhysicalOps(statement.RootNode));
            var statementWarnings = StatementWarnings(statement).ToList();

            features.Add(new PlanFeatureRow(
                PlanDigest: planDigest,
                StatementOrdinal: ordinal,
                FeatureVersion: FeatureVersion,
                ExtractionStatus: "ok",
                QueryPlanHash: statement.QueryPlanHash,
                QueryHash: statement.QueryHash,
                StatementType: statement.StatementType,
                CardinalityEstimationModel: statement.CardinalityEstimationModelVersion > 0 ? statement.CardinalityEstimationModelVersion : null, // #13740: 0 is a plan that names no model
                CompileTimeMs: statement.CompileTimeMs,
                CompileMemoryKb: statement.CompileMemoryKB,
                CompileCpuMs: statement.CompileCPUMs,
                DegreeOfParallelism: statement.DegreeOfParallelism,
                EffectiveDop: statement.EffectiveDOP,
                EstimatedSubtreeCost: statement.StatementSubTreeCost,
                EstimatedRows: statement.StatementEstRows,
                MemoryGrantRequestedKb: statement.MemoryGrant?.RequestedMemoryKB,
                MemoryGrantGrantedKb: statement.MemoryGrant?.GrantedMemoryKB,
                MemoryGrantMaxUsedKb: statement.MemoryGrant?.MaxUsedMemoryKB,
                MemoryGrantWaitMs: statement.MemoryGrant?.GrantWaitTimeMs,
                RetrievedFromCache: statement.RetrievedFromCache,
                NonParallelReason: statement.NonParallelPlanReason,
                CachedPlanSizeKb: statement.CachedPlanSizeKB,
                OperatorCount: operatorCount,
                PhysicalOps: physicalOps.Length == 0 ? null : physicalOps,
                MissingIndexCount: statement.MissingIndexes.Count,
                WarningCount: statementWarnings.Count,
                PlanXmlBytes: planXmlBytes));

            var warningSeq = 0;
            foreach (var warning in statementWarnings)
            {
                warningSeq++;
                warnings.Add(new PlanWarningRow(
                    PlanDigest: planDigest,
                    StatementOrdinal: ordinal,
                    FeatureVersion: FeatureVersion,
                    WarningSeq: warningSeq,
                    WarningType: warning.WarningType,
                    Severity: warning.Severity.ToString(),
                    Message: warning.Message,
                    MaxBenefitPercent: warning.MaxBenefitPercent,
                    SpillType: warning.SpillDetails?.SpillType,
                    SpillGrantedKb: warning.SpillDetails?.GrantedMemoryKB,
                    SpillUsedKb: warning.SpillDetails?.UsedMemoryKB,
                    SpillWritesToTempDb: warning.SpillDetails?.WritesToTempDb,
                    SpillReadsFromTempDb: warning.SpillDetails?.ReadsFromTempDb));
            }

            var indexSeq = 0;
            foreach (var index in statement.MissingIndexes)
            {
                indexSeq++;
                missingIndexes.Add(new PlanMissingIndexRow(
                    PlanDigest: planDigest,
                    StatementOrdinal: ordinal,
                    FeatureVersion: FeatureVersion,
                    IndexSeq: indexSeq,
                    DatabaseName: index.Database,
                    SchemaName: index.Schema,
                    TableName: index.Table,
                    Impact: index.Impact,
                    EqualityColumns: JoinOrNull(index.EqualityColumns),
                    InequalityColumns: JoinOrNull(index.InequalityColumns),
                    IncludeColumns: JoinOrNull(index.IncludeColumns),
                    CreateStatement: index.CreateStatement));
            }
        }

        return new PlanFeatureResult(features, warnings, missingIndexes);
    }

    private static PlanFeatureRow EmptyRow(string planDigest, string extractionStatus, long planXmlBytes) =>
        new(
            PlanDigest: planDigest,
            StatementOrdinal: 0,
            FeatureVersion: FeatureVersion,
            ExtractionStatus: extractionStatus,
            QueryPlanHash: null,
            QueryHash: null,
            StatementType: null,
            CardinalityEstimationModel: null,
            CompileTimeMs: null,
            CompileMemoryKb: null,
            CompileCpuMs: null,
            DegreeOfParallelism: null,
            EffectiveDop: null,
            EstimatedSubtreeCost: null,
            EstimatedRows: null,
            MemoryGrantRequestedKb: null,
            MemoryGrantGrantedKb: null,
            MemoryGrantMaxUsedKb: null,
            MemoryGrantWaitMs: null,
            RetrievedFromCache: null,
            NonParallelReason: null,
            CachedPlanSizeKb: null,
            OperatorCount: null,
            PhysicalOps: null,
            MissingIndexCount: null,
            WarningCount: null,
            PlanXmlBytes: planXmlBytes);

    /// <summary>
    /// Statement-level warnings plus every operator-level warning in the statement's node tree — the same
    /// gather <see cref="ParsedPlan.AllWarnings"/> does, scoped to one statement instead of the whole plan.
    /// </summary>
    private static IEnumerable<PlanWarning> StatementWarnings(PlanStatement statement) =>
        statement.PlanWarnings.Concat(NodeWarnings(statement.RootNode));

    private static IEnumerable<PlanWarning> NodeWarnings(PlanNode? node)
    {
        if (node is null)
            yield break;

        foreach (var warning in node.Warnings)
            yield return warning;

        foreach (var child in node.Children)
            foreach (var warning in NodeWarnings(child))
                yield return warning;
    }

    private static int CountNodes(PlanNode? node)
    {
        if (node is null)
            return 0;

        var count = 1;
        foreach (var child in node.Children)
            count += CountNodes(child);
        return count;
    }

    private static IEnumerable<string> DistinctPhysicalOps(PlanNode? node)
    {
        if (node is null)
            return Array.Empty<string>();

        var ops = new SortedSet<string>(StringComparer.Ordinal);
        void Walk(PlanNode n)
        {
            if (!string.IsNullOrEmpty(n.PhysicalOp))
                ops.Add(n.PhysicalOp);
            foreach (var child in n.Children)
                Walk(child);
        }
        Walk(node);
        return ops;
    }

    private static string? JoinOrNull(List<string> values) =>
        values.Count == 0 ? null : string.Join(',', values);
}
