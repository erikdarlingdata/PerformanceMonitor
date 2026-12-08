Add-Type -TypeDefinition @"
using System;
using System.Runtime.InteropServices;
public static class Purge {
  [DllImport("ntdll.dll")] public static extern int NtSetSystemInformation(int cls, IntPtr info, int len);
  [DllImport("advapi32.dll", SetLastError=true)] static extern bool OpenProcessToken(IntPtr p, uint acc, out IntPtr tok);
  [DllImport("advapi32.dll", SetLastError=true, CharSet=CharSet.Unicode)] static extern bool LookupPrivilegeValue(string sys, string name, out long luid);
  [DllImport("advapi32.dll", SetLastError=true)] static extern bool AdjustTokenPrivileges(IntPtr tok, bool dis, ref TP tp, int len, IntPtr prev, IntPtr ret);
  [DllImport("kernel32.dll")] static extern IntPtr GetCurrentProcess();
  [StructLayout(LayoutKind.Sequential, Pack=1)] struct TP { public int Count; public long Luid; public int Attr; }
  public static string Run() {
    IntPtr tok; if (!OpenProcessToken(GetCurrentProcess(), 0x28, out tok)) return "token fail";
    long luid; LookupPrivilegeValue(null, "SeProfileSingleProcessPrivilege", out luid);
    TP tp = new TP { Count = 1, Luid = luid, Attr = 2 };
    AdjustTokenPrivileges(tok, false, ref tp, 0, IntPtr.Zero, IntPtr.Zero);
    int err = Marshal.GetLastWin32Error();
    IntPtr m = Marshal.AllocHGlobal(4); Marshal.WriteInt32(m, 4);
    int st = NtSetSystemInformation(80, m, 4);
    return "priv err=" + err + " purge status=0x" + st.ToString("X");
  }
}
"@
[Purge]::Run()
