# Installs Windows x64 Cataly from signed assets and adds its bin folder to the user PATH.
# Does not write config or register sign-in startup. Only -PrepareOmp opts into OMP preparation.
# Setup passes -Update for an existing installation to restart a running hub on the new release.
#
#   .\install.ps1                              # newest stable Cataly release
#   .\install.ps1 -Tag v1.2.3                   # exact release, including prereleases
#   .\install.ps1 -From C:\path\to\assets        # signed local folder
#   .\install.ps1 -Prefix 'C:\path\to\Cataly'    # alternate program folder
#   .\install.ps1 -NoPath                      # leave the user and current shell PATH unchanged
[CmdletBinding(DefaultParameterSetName = 'Release')]
param(
    [Parameter(ParameterSetName = 'Local', Mandatory = $true)][string] $From,
    [Parameter(ParameterSetName = 'Release')][string] $Tag,
    [string] $Prefix,
    [switch] $NoPath,
    [switch] $Update,
    [switch] $SetupProgress,
    [switch] $PrepareOmp
)

$ErrorActionPreference = 'Stop'
$InstallClock = [Diagnostics.Stopwatch]::StartNew()
$InstallLimitMs = 30 * 60 * 1000
$StageState = @{ Active = $false }
function Get-RemainingMs {
    $Remaining = $InstallLimitMs - $InstallClock.ElapsedMilliseconds
    if ($Remaining -le 0) {
        # Windows PowerShell 5.1 reads this file in the system code page. Setup localizes exit 124.
        throw [TimeoutException]::new('Setup timed out. Work may still be running. Wait for it to finish, then reopen Setup to check the result. Do not delete CatalyData.')
    }
    return [int]$Remaining
}
$ReleaseKey = 'b35b95383bf865e896c2bdcc0b5b4580c4c55a23b5cd401fdafc63ead72a3b9d'
$Repo = 'vntrevx/Cataly'
$CoreVersion = '[0-9]{1,9}\.[0-9]{1,9}\.[0-9]{1,9}'
$VersionPattern = "$CoreVersion(?:-[0-9A-Za-z.]{1,32})?"
$Arch = $env:PROCESSOR_ARCHITECTURE
if ($env:PROCESSOR_ARCHITEW6432) { $Arch = $env:PROCESSOR_ARCHITEW6432 }
if ($env:OS -ne 'Windows_NT' -or $Arch -ne 'AMD64') {
    throw 'Cataly install.ps1 requires native x64 Windows'
}
if ($Tag -and $Tag -cnotmatch "^v$VersionPattern$") {
    throw 'Pass an exact release tag such as v0.2.0'
}
if ($From) {
    $Local = Get-Item -LiteralPath $From
    if (-not $Local.PSIsContainer -or $Local.PSProvider.Name -ne 'FileSystem') {
        throw '-From must name a local folder of release assets'
    }
    $From = $Local.FullName
}

# Windows PowerShell 5.1 has no Ed25519 verifier. This small RFC 8032 verifier uses
# the inbox BigInteger and SHA512; it processes only the public key and signed manifest.
# It is never used for secrets. The installed Rust binary independently verifies again.
function Test-ManifestSignature([byte[]] $Manifest, [string] $Signature) {
    if ($Signature -cnotmatch '\A[0-9a-fA-F]{128}\z') { return $false }
    if (-not ('CatalyReleaseEd25519' -as [type])) {
        # Core resolves its own framework references by default. Windows PowerShell's compiler
        # needs the .NET Framework System.Numerics assembly explicitly.
        $Reference = @{}
        if ($PSVersionTable.PSEdition -ne 'Core') {
            $Reference.ReferencedAssemblies = 'System.Numerics.dll'
        }
        Add-Type @Reference -TypeDefinition @'
using System;
using System.Numerics;
using System.Diagnostics;
using System.IO;
using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;
using System.Security.Cryptography;

// A descendant may retain a copy of stderr after the signed CLI exits. Never wait for
// EOF, queue an uncancellable reader, or let a full pipe stop the CLI from exiting.
public static class CatalySetupOutput {
    [DllImport("kernel32.dll", SetLastError = true)]
    static extern bool PeekNamedPipe(SafeFileHandle pipe, IntPtr buffer, uint size,
        IntPtr read, out uint available, IntPtr left);
    [DllImport("kernel32.dll", SetLastError = true)]
    static extern bool ReadFile(SafeFileHandle file, byte[] buffer, uint size,
        out uint read, IntPtr overlapped);

    public static byte[] Wait(Process process, Stopwatch clock, int limit) {
        // Read the raw handle; FileStream's own buffer could hide bytes from PeekNamedPipe.
        var pipe = ((FileStream)process.StandardError.BaseStream).SafeFileHandle;
        var buffer = new byte[8192];
        using (var detail = new MemoryStream()) {
            while (clock.ElapsedMilliseconds < limit) {
                bool exited = process.HasExited;
                uint available;
                if (!PeekNamedPipe(pipe, IntPtr.Zero, 0, IntPtr.Zero, out available, IntPtr.Zero)) {
                    int error = Marshal.GetLastWin32Error();
                    if (error != 109) throw new IOException("Cannot read installer stderr: " + error);
                    available = 0; // ERROR_BROKEN_PIPE
                }
                if (available == 0) {
                    if (exited) return detail.ToArray();
                    process.WaitForExit(50);
                    continue;
                }
                uint n;
                if (!ReadFile(pipe, buffer, Math.Min(available, (uint)buffer.Length), out n, IntPtr.Zero)) {
                    throw new IOException("Cannot read installer stderr: " + Marshal.GetLastWin32Error());
                }
                detail.Write(buffer, 0, Math.Min((int)n, 65536 - (int)detail.Length));
            }
            return null;
        }
    }
}

public static class CatalyReleaseEd25519 {
    static readonly BigInteger P = (BigInteger.One << 255) - 19;
    static readonly BigInteger L = (BigInteger.One << 252) + BigInteger.Parse("27742317777372353535851937790883648493");
    static readonly BigInteger D = Mod(-121665 * Inverse(121666));
    static readonly BigInteger I = BigInteger.ModPow(2, (P - 1) / 4, P);

    static BigInteger Mod(BigInteger n) {
        n %= P;
        return n.Sign < 0 ? n + P : n;
    }
    static BigInteger Inverse(BigInteger n) { return BigInteger.ModPow(Mod(n), P - 2, P); }
    static byte[] Hex(string h) {
        var bytes = new byte[h.Length / 2];
        for (int i = 0; i < bytes.Length; i++) bytes[i] = Convert.ToByte(h.Substring(i * 2, 2), 16);
        return bytes;
    }
    static BigInteger UInt(byte[] b, int offset, int count) {
        var bytes = new byte[count + 1];
        Buffer.BlockCopy(b, offset, bytes, 0, count);
        return new BigInteger(bytes);
    }
    // Extended Edwards coordinates. Addition is complete for a=-1 and nonsquare d.
    sealed class Point {
        public readonly BigInteger X, Y, Z, T;
        public Point(BigInteger x, BigInteger y, BigInteger z, BigInteger t) {
            X = Mod(x); Y = Mod(y); Z = Mod(z); T = Mod(t);
        }
    }
    static Point Decode(BigInteger n) {
        bool odd = (n >> 255) == BigInteger.One;
        BigInteger y = n & ((BigInteger.One << 255) - 1);
        if (y >= P) return null;
        BigInteger y2 = Mod(y * y);
        BigInteger x2 = Mod((y2 - 1) * Inverse(D * y2 + 1));
        BigInteger x = BigInteger.ModPow(x2, (P + 3) / 8, P);
        if (Mod(x * x) != x2) x = Mod(x * I);
        if (Mod(x * x) != x2 || (x.IsZero && odd)) return null;
        if (x.IsEven == odd) x = P - x;
        return new Point(x, y, 1, x * y);
    }
    static Point Add(Point a, Point b) {
        BigInteger m = Mod((a.Y - a.X) * (b.Y - b.X));
        BigInteger n = Mod((a.Y + a.X) * (b.Y + b.X));
        BigInteger c = Mod(2 * D * a.T * b.T), d = Mod(2 * a.Z * b.Z);
        BigInteger e = n - m, f = d - c, g = d + c, h = n + m;
        return new Point(e * f, g * h, f * g, e * h);
    }
    static Point Mul(Point a, BigInteger n) {
        var r = new Point(0, 1, 1, 0);
        while (n > 0) {
            if (!n.IsEven) r = Add(r, a);
            a = Add(a, a);
            n >>= 1;
        }
        return r;
    }
    static bool Equal(Point a, Point b) {
        return Mod(a.X * b.Z - b.X * a.Z).IsZero && Mod(a.Y * b.Z - b.Y * a.Z).IsZero;
    }
    public static bool Verify(byte[] msg, string sigHex, string keyHex) {
        byte[] sig = Hex(sigHex), key = Hex(keyHex);
        Point a = Decode(UInt(key, 0, 32)), r = Decode(UInt(sig, 0, 32));
        BigInteger s = UInt(sig, 32, 32);
        if (a == null || r == null || s >= L) return false;
        Point b = Decode(Mod(4 * Inverse(5)));
        var input = new byte[64 + msg.Length];
        Buffer.BlockCopy(sig, 0, input, 0, 32);
        Buffer.BlockCopy(key, 0, input, 32, 32);
        Buffer.BlockCopy(msg, 0, input, 64, msg.Length);
        using (var sha = SHA512.Create()) {
            BigInteger h = UInt(sha.ComputeHash(input), 0, 64) % L;
            return Equal(Mul(b, s), Add(r, Mul(a, h)));
        }
    }
}
'@
    }
    return [CatalyReleaseEd25519]::Verify($Manifest, $Signature, $ReleaseKey)
}

function Copy-Bounded([string] $File, [string] $Destination, [long] $Cap) {
    $Source = [IO.File]::OpenRead($File)
    try {
        $Out = [IO.File]::Open($Destination, [IO.FileMode]::CreateNew, [IO.FileAccess]::Write)
        try {
            $Buffer = New-Object byte[] 65536
            $Total = 0L
            while (($Read = $Source.Read($Buffer, 0, $Buffer.Length)) -ne 0) {
                [void](Get-RemainingMs)
                $Total += $Read
                if ($Total -gt $Cap) { throw "$File exceeds $Cap bytes" }
                $Out.Write($Buffer, 0, $Read)
            }
        } finally { $Out.Dispose() }
    } finally { $Source.Dispose() }
}

function Get-ReleaseFile([string] $Url, [string] $Destination, [long] $Cap, [int] $Seconds) {
    # Use the inbox executable, not a PATH shim or PowerShell's curl alias.
    $Curl = Join-Path ([Environment]::SystemDirectory) 'curl.exe'
    $Seconds = [Math]::Min($Seconds, [int][Math]::Ceiling((Get-RemainingMs) / 1000))
    & $Curl --disable --proto '=https' --proto-redir '=https' --fail --silent --show-error `
        --location --connect-timeout 10 --max-time $Seconds --max-filesize $Cap `
        --user-agent 'Cataly Windows installer' --output $Destination -- $Url
    [void](Get-RemainingMs)
    if ($LASTEXITCODE -ne 0 -or (Get-Item -LiteralPath $Destination).Length -gt $Cap) {
        throw "Download failed for $Url (maximum $Cap bytes)"
    }
}

function Read-Asset([string] $Name, [long] $Cap) {
    $Destination = Join-Path $Tmp $Name
    if ($From) {
        try {
            Copy-Bounded (Join-Path $From $Name) $Destination $Cap
        } catch [IO.FileNotFoundException] {
            throw "Missing $Name in $From. Run cataly-windows-x64-setup.exe from GitHub Releases, or point -From at a complete signed release folder: SHA256SUMS, SHA256SUMS.sig, cataly-<version>-windows-x64 and cataly-<version>.ts from the same release."
        }
    } else {
        Get-ReleaseFile "https://github.com/$Repo/releases/download/$Tag/$Name" $Destination $Cap 120
    }
}

# Bypass the PowerShell pipeline and its output encoding, including on Windows PowerShell 5.1.
if ($SetupProgress) { $ProgressStream = [Console]::OpenStandardOutput() }
function Write-SetupProgress([string] $Phase) {
    if (-not $SetupProgress) { return }
    $Frame = [Text.Encoding]::ASCII.GetBytes("$([char]0x1e)G $Phase`n")
    $ProgressStream.Write($Frame, 0, $Frame.Length)
    $ProgressStream.Flush()
}

function Invoke-StagedCataly([Diagnostics.ProcessStartInfo] $Start, [string] $Operation) {
    # Inherit stdout for progress. Never interrupt activation or tear down its assets.
    [void](Get-RemainingMs)
    $Installer = [Diagnostics.Process]::Start($Start)
    $StageState.Active = $true
    try {
        $Bytes = [CatalySetupOutput]::Wait($Installer, $InstallClock, $InstallLimitMs)
        [void](Get-RemainingMs)
        $StageState.Active = $false
        $Detail = [Text.Encoding]::UTF8.GetString($Bytes)
        if ($Installer.ExitCode -ne 0) {
            $Failure = "$Operation failed with status $($Installer.ExitCode)"
            if ($Detail.Trim()) { $Failure += ": $($Detail.Trim())" }
            throw $Failure
        }
        if ($Detail) { [Console]::Error.Write($Detail) }
    } finally { $Installer.Dispose() }
}

$Tmp = Join-Path ([IO.Path]::GetTempPath()) ('cataly-install-' + [guid]::NewGuid().ToString('N'))
$Sid = [Security.Principal.WindowsIdentity]::GetCurrent().User
$Acl = New-Object Security.AccessControl.DirectorySecurity
$Acl.SetOwner($Sid)
$Acl.SetAccessRuleProtection($true, $false)
$Rule = New-Object Security.AccessControl.FileSystemAccessRule(
    $Sid, 'FullControl', 'ContainerInherit,ObjectInherit', 'None', 'Allow'
)
$Acl.AddAccessRule($Rule)
if ($PSVersionTable.PSEdition -eq 'Core') {
    [void][IO.FileSystemAclExtensions]::CreateDirectory($Acl, $Tmp)
} else {
    [void][IO.Directory]::CreateDirectory($Tmp, $Acl)
}
try {
    Write-SetupProgress 'manifest'
    if (-not $From -and -not $Tag) {
        $ListFile = Join-Path $Tmp 'releases.json'
        Get-ReleaseFile "https://api.github.com/repos/$Repo/releases?per_page=30" $ListFile 1048576 15
        $Releases = Get-Content -Raw -LiteralPath $ListFile | ConvertFrom-Json
        $Release = $Releases | Where-Object {
            -not $_.draft -and -not $_.prerelease -and $_.tag_name -cmatch "^v$CoreVersion$" `
                -and 'SHA256SUMS' -cin $_.assets.name `
                -and ('cataly-' + $_.tag_name.Substring(1) + '-windows-x64') -cin $_.assets.name `
                -and ('cataly-' + $_.tag_name.Substring(1) + '.ts') -cin $_.assets.name
        } | Sort-Object { [version] $_.tag_name.Substring(1) } -Descending | Select-Object -First 1
        if (-not $Release) { throw 'No stable Cataly release was found; pass an exact -Tag' }
        $Tag = $Release.tag_name
    }
    Read-Asset 'SHA256SUMS' 65536
    Write-SetupProgress 'signature'
    Read-Asset 'SHA256SUMS.sig' 1024
    $Sums = [IO.File]::ReadAllBytes((Join-Path $Tmp 'SHA256SUMS'))
    $Signature = [IO.File]::ReadAllText((Join-Path $Tmp 'SHA256SUMS.sig')).Trim()
    if (-not (Test-ManifestSignature $Sums $Signature)) {
        throw 'SHA256SUMS.sig does not match SHA256SUMS and the pinned Cataly release key'
    }
    $Entries = [System.Collections.Generic.Dictionary[string,string]]::new([StringComparer]::Ordinal)
    $Utf8 = New-Object Text.UTF8Encoding($false, $true)
    foreach ($Line in ($Utf8.GetString($Sums) -split '\r?\n')) {
        if ($Line -ceq '') { continue }
        if ($Line -cnotmatch '\A([0-9a-fA-F]{64})(?:  | \*)(.+)\z') {
            throw 'Invalid SHA256SUMS entry'
        }
        if ($Entries.ContainsKey($Matches[2])) { throw "Duplicate SHA256SUMS entry for $($Matches[2])" }
        $Entries.Add($Matches[2], $Matches[1])
    }
    $Binaries = @($Entries.Keys | Where-Object { $_ -cmatch "^cataly-$VersionPattern-windows-x64$" })
    if ($Binaries.Count -ne 1) { throw 'The signed release needs exactly one Windows x64 binary' }
    $Binary = $Binaries[0]
    $Version = $Binary.Substring(7, $Binary.Length - 19)
    if ($Tag -and $Tag.Substring(1) -cne $Version) { throw "The signed manifest is for $Version, not $Tag" }
    $Extension = "cataly-$Version.ts"
    foreach ($Name in @($Binary, $Extension)) {
        if (-not $Entries.ContainsKey($Name)) { throw "The signed manifest lacks $Name" }
        if ($Name -ceq $Binary) {
            Write-SetupProgress 'binary'
            $Cap = 134217728
        } else {
            Write-SetupProgress 'bridge'
            $Cap = 1048576
        }
        Read-Asset $Name $Cap
        if ((Get-FileHash -LiteralPath (Join-Path $Tmp $Name) -Algorithm SHA256).Hash -ine $Entries[$Name]) {
            throw "$Name does not match its signed SHA-256; nothing was installed"
        }
    }

    # The signed asset slug is extensionless on GitHub. Windows executes an explicit .exe
    # copy, while the installer re-opens and checks the original four asset files.
    $Executable = Join-Path $Tmp 'cataly.exe'
    [IO.File]::Copy((Join-Path $Tmp $Binary), $Executable)
    # Every Windows release checks the existing store floor before activating. Do not execute
    # an arbitrary file that happens to occupy the intended installation path.
    $InstallArgs = if ($Update) { @('update', '--from', $Tmp) } else { @('install', '--from', $Tmp) }
    if ($Prefix) { $InstallArgs += @('--prefix', $Prefix) }
    if ($NoPath -and -not $Update) { $InstallArgs += '--no-path' }
    Write-Host "Cataly $Version for windows-x64; release key $ReleaseKey"
    $Start = [Diagnostics.ProcessStartInfo]::new($Executable)
    $Start.UseShellExecute = $false
    $Start.CreateNoWindow = $true
    $Start.WorkingDirectory = $PWD.ProviderPath
    $Start.RedirectStandardError = $true
    $Start.StandardErrorEncoding = [Text.Encoding]::UTF8
    # Framework has no ArgumentList. Paths cannot contain quotes; double trailing
    # backslashes so a folder ending in '\' cannot escape its closing quote.
    function Join-Arguments([string[]] $Values) {
        return ($Values | ForEach-Object {
            if ($_.Contains('"')) { throw 'An installation path cannot contain a double quote.' }
            '"' + ($_ -replace '(\\+)$', '$1$1') + '"'
        }) -join ' '
    }
    $InstallCommand = Join-Arguments $InstallArgs
    if ($PrepareOmp) {
        $PrepareArgs = @('--internal-windows-onboarding', '--prepare-omp')
        if ($Prefix) { $PrepareArgs += @('--prefix', $Prefix) }
        $Start.Arguments = Join-Arguments $PrepareArgs
        if ($SetupProgress) {
            $Start.EnvironmentVariables['CATALY_SETUP_PROGRESS'] = '1'
        } else {
            $Start.EnvironmentVariables.Remove('CATALY_SETUP_PROGRESS')
        }
        Invoke-StagedCataly $Start 'OMP preparation'
    }
    # Do not propagate the private progress mode to a hub restarted by update.
    if ($SetupProgress) { $Start.EnvironmentVariables.Remove('CATALY_SETUP_PROGRESS') }
    $Start.Arguments = $InstallCommand
    Write-SetupProgress 'activate'
    Invoke-StagedCataly $Start 'Cataly installer'
    Write-SetupProgress 'finishing'
    if (-not $NoPath -and -not $Update) {
        $Program = if ($Prefix) { $Prefix } else { Join-Path $env:LOCALAPPDATA 'Cataly' }
        $Bin = (Resolve-Path -LiteralPath (Join-Path $Program 'bin')).ProviderPath
        $Command = Join-Path $Bin 'cataly.exe'
        $Discoverable = Get-Command -Name 'cataly.exe' -All -CommandType Application -ErrorAction SilentlyContinue |
            Where-Object { [StringComparer]::OrdinalIgnoreCase.Equals($_.Path, $Command) }
        if (-not $Discoverable) {
            $NextPath = if ($env:Path) { "$env:Path;$Bin" } else { $Bin }
            # Do not truncate the process PATH or append inside an unterminated quoted entry.
            if ($NextPath.Length -lt 32767 -and ([regex]::Matches($NextPath, '"').Count % 2) -eq 0) {
                $env:Path = $NextPath
            } else {
                Write-Warning 'The current PowerShell PATH could not be updated.'
            }
        }
        Write-Host "Cataly command: $Command. Other windows may need a new Windows sign-in to pick up the user PATH."
    }
} finally {
    if (-not $StageState.Active) { Remove-Item -LiteralPath $Tmp -Recurse -Force }
}
