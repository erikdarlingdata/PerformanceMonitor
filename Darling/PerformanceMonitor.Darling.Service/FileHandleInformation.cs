/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;

namespace PerformanceMonitor.Darling.Service;

/// <summary><c>BY_HANDLE_FILE_INFORMATION</c>: each <c>FILETIME</c> as its two <c>DWORD</c> halves, so nothing
/// realigns the struct to 8 bytes.</summary>
[StructLayout(LayoutKind.Sequential)]
internal struct FileHandleInformation
{
    public uint FileAttributes;
    public uint CreationTimeLow;
    public uint CreationTimeHigh;
    public uint LastAccessTimeLow;
    public uint LastAccessTimeHigh;
    public uint LastWriteTimeLow;
    public uint LastWriteTimeHigh;
    public uint VolumeSerialNumber;
    public uint FileSizeHigh;
    public uint FileSizeLow;
    public uint NumberOfLinks;
    public uint FileIndexHigh;
    public uint FileIndexLow;

    [DllImport("kernel32.dll", SetLastError = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    internal static extern bool GetFileInformationByHandle(SafeFileHandle file, out FileHandleInformation information);
}
