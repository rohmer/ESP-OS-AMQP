param(
    [string]$BuildDirectory = '',
    [string]$VcVersion = '',
    [ValidateRange(1, 64)][int]$Jobs = 4,
    [ValidateRange(1, 1000)][int]$Repeat = 1,
    [string]$Python = 'python',
    [string]$CMake = 'cmake',
    [string]$CTest = 'ctest',
    [switch]$NativeTls,
    [string]$PikaPath = ''
)
$ErrorActionPreference = 'Stop'

# Run this script from an x64 Visual Studio development terminal, or import
# that compiler environment into this process. No global environment changes.
if (-not (Get-Command cl.exe -ErrorAction SilentlyContinue) -or $env:VSCMD_ARG_TGT_ARCH -ne 'x64') {
    $vswhere = Join-Path ${env:ProgramFiles(x86)} 'Microsoft Visual Studio/Installer/vswhere.exe'
    if (-not (Test-Path -LiteralPath $vswhere)) {
        throw 'Install Visual Studio C++ desktop tools or use an x64 developer terminal.'
    }
    $installation = & $vswhere -latest -products '*' -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64 -property installationPath
    if (-not $installation) { throw 'Visual Studio C++ desktop tools were not found.' }
    $devCommand = Join-Path $installation 'Common7/Tools/VsDevCmd.bat'
    $versionArgument = if ($VcVersion) { " -vcvars_ver=$VcVersion" } else { '' }
    $setupCommand = 'call "{0}" -arch=x64 -host_arch=x64{1} >nul && set' -f $devCommand, $versionArgument
    $environmentLines = & $env:ComSpec /d /c $setupCommand
    if ($LASTEXITCODE -ne 0) { throw 'Could not initialize the Visual Studio compiler environment.' }
    foreach ($line in $environmentLines) {
        if ($line -match '^([^=]+)=(.*)$') { [Environment]::SetEnvironmentVariable($matches[1], $matches[2], 'Process') }
    }
}
$arguments = @((Join-Path $PSScriptRoot 'run_native.py'), '--jobs', "$Jobs", '--repeat', "$Repeat", '--cmake', $CMake, '--ctest', $CTest)
if ($BuildDirectory) { $arguments += @('--build-dir', $BuildDirectory) }
if ($NativeTls) { $arguments += '--tls' }
if ($PikaPath) { $arguments += @('--pika-path', $PikaPath) }
& $Python @arguments
if ($LASTEXITCODE -ne 0) { throw "AMQP tests failed with exit code $LASTEXITCODE." }
