param(
    [Parameter(Mandatory = $true)]
    [string]$PythonPath,
    [string]$BookDevRoot
)

$ErrorActionPreference = 'Stop'
$Root = [IO.Path]::GetFullPath([IO.Path]::Combine($PSScriptRoot, '..\..\..'))
$Runner = Join-Path $PSScriptRoot 'run_scheduled_acquisition.py'

if (-not (Test-Path -LiteralPath $PythonPath -PathType Leaf)) {
    throw "Python executable is unavailable: $PythonPath"
}
if (-not (Test-Path -LiteralPath $Runner -PathType Leaf)) {
    throw "Scheduled acquisition runner is unavailable: $Runner"
}

if ($BookDevRoot) {
    $env:SOLO_BOOK_DEV_ROOT = $BookDevRoot
}

$process = Start-Process `
    -FilePath $PythonPath `
    -ArgumentList "-X utf8 `"$Runner`"" `
    -WorkingDirectory $Root `
    -WindowStyle Hidden `
    -PassThru `
    -Wait
exit $process.ExitCode
