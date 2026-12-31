using System;
using System.IO;
using System.Reflection.PortableExecutable;
using Xunit;

namespace PerformanceMonitorLite.Tests;

public class LiteHeapThresholdTests
{
    [Fact]
    public void BuiltExe_SendsHeapBlocksAbove64KbStraightToWindows()
    {
        using var exe = new PEReader(File.OpenRead(Path.Combine(AppContext.BaseDirectory, "PerformanceMonitorLite.exe")));
        var header = exe.PEHeaders.PEHeader!;
        Assert.Equal(PEMagic.PE32Plus, header.Magic);

        var loadConfig = exe.GetSectionData(header.LoadConfigTableDirectory.RelativeVirtualAddress).GetReader();
        Assert.True(loadConfig.ReadUInt32() >= 64, "The load configuration is too short to hold VirtualMemoryThreshold.");

        // IMAGE_LOAD_CONFIG_DIRECTORY64.VirtualMemoryThreshold (#14347).
        loadConfig.Offset = 56;
        Assert.Equal(0x10000UL, loadConfig.ReadUInt64());
    }
}
