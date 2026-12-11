param(
    [ValidateSet('plan', 'preflight', 'install', 'status', 'remove')]
    [string]$Action = 'plan',
    [string]$PythonPath,
    [string]$BookDevRoot = $env:SOLO_BOOK_DEV_ROOT
)

$ErrorActionPreference = 'Stop'
$TaskName = 'SoloEmpire-Opportunity-Discovery'
$Root = [IO.Path]::GetFullPath([IO.Path]::Combine($PSScriptRoot, '..\..\..'))
$Runner = Join-Path $PSScriptRoot 'run_scheduled_acquisition.py'
$WindowsRunner = Join-Path $PSScriptRoot 'run_windows_acquisition.ps1'
$Portfolio = Join-Path $PSScriptRoot 'portfolio.py'
$PowerShell = (Get-Command 'powershell.exe' -ErrorAction Stop).Source
$LogFile = Join-Path $Root 'data\logs\discovery-portfolio-scheduled.log'
$StatusFile = Join-Path $Root 'data\control\discovery-portfolio-scheduled.json'

function Get-DiscoveryPython {
    $python = $PythonPath
    if (-not $python) {
        $python = Join-Path $Root '.venv\Scripts\python.exe'
        if (-not (Test-Path -LiteralPath $python -PathType Leaf)) {
            $python = (Get-Command 'python.exe' -CommandType Application -ErrorAction SilentlyContinue |
                Select-Object -First 1).Source
        }
    }
    if (-not $python -or -not (Test-Path -LiteralPath $python -PathType Leaf)) {
        throw 'Python executable is missing. Create the repository .venv or specify -PythonPath.'
    }
    $python = (Resolve-Path -LiteralPath $python).ProviderPath
    if ($python -like '*\WindowsApps\*' -or [IO.Path]::GetExtension($python) -ne '.exe') {
        throw 'Select a real Python executable with -PythonPath. Microsoft Store aliases are not supported.'
    }
    & $python -B -X utf8 -c "import sys, jsonschema, pyarrow; raise SystemExit(0 if sys.version_info >= (3, 12) else 1)" *> $null
    if ($LASTEXITCODE -ne 0) {
        throw 'The selected Python runtime must be Python 3.12+ and include PyArrow and jsonschema. Install the repository dependencies with uv sync --all-extras.'
    }
    return $python
}

function Get-DiscoveryConfiguration {
    $python = Get-DiscoveryPython
    if (-not $BookDevRoot -or -not (Test-Path -LiteralPath $BookDevRoot -PathType Container)) {
        throw 'Set -BookDevRoot or SOLO_BOOK_DEV_ROOT to the checkout folder that contains github\.'
    }
    return @{
        PythonPath = $python
        BookDevRoot = [IO.Path]::GetFullPath((Resolve-Path -LiteralPath $BookDevRoot).ProviderPath)
    }
}

function Invoke-DiscoveryPreflight($Configuration) {
    foreach ($script in @($Runner, $WindowsRunner, $Portfolio)) {
        if (-not (Test-Path -LiteralPath $script -PathType Leaf)) {
            throw 'A scheduled acquisition runner file is missing.'
        }
    }
    $originalRoot = $env:SOLO_BOOK_DEV_ROOT
    try {
        $env:SOLO_BOOK_DEV_ROOT = $Configuration.BookDevRoot
        & $Configuration.PythonPath -B -X utf8 $Portfolio preflight
        if ($LASTEXITCODE -ne 0) {
            throw 'Discovery checkout preflight failed. The report identifies the unready routes.'
        }
    }
    finally {
        $env:SOLO_BOOK_DEV_ROOT = $originalRoot
    }
}

function Show-Plan {
    Write-Output 'Discovery Windows task plan (not installed)'
    Write-Output "Task: $TaskName"
    Write-Output 'Schedule: every 6 hours; first run is 6 hours after installation'
    Write-Output 'Run context: current signed-in user, limited privileges'
    Write-Output 'Overlap policy: ignore a new run while a prior run is active'
    Write-Output 'Window policy: hidden background process'
    Write-Output "Local summary log: $LogFile (rotates at 2 MB; retains 3 backups)"
    Write-Output "Latest run status: $StatusFile"
    Write-Output "Preflight: powershell.exe -NoProfile -File `"$PSCommandPath`" preflight -BookDevRoot <checkout-folder>"
    Write-Output "Install: powershell.exe -NoProfile -File `"$PSCommandPath`" install"
    Write-Output "Remove: powershell.exe -NoProfile -File `"$PSCommandPath`" remove"
}

function Show-Status {
    $task = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    if (-not $task) {
        Write-Output "Status: NOT INSTALLED ($TaskName)"
        return
    }

    $info = Get-ScheduledTaskInfo -TaskName $TaskName
    Write-Output "Status: $($task.State)"
    Write-Output "Task: $TaskName"
    Write-Output "Run as: $($task.Principal.UserId) ($($task.Principal.LogonType))"
    Write-Output "Next run: $($info.NextRunTime)"
    if ($info.LastTaskResult -eq 267011) {
        Write-Output 'Last run: not yet run'
    }
    else {
        Write-Output "Last run: $($info.LastRunTime)"
    }
    Write-Output "Last result: $($info.LastTaskResult)"
    Write-Output "Log: $LogFile"
    Write-Output "Latest run status: $StatusFile"
}

function Install-Task {
    if (Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue) {
        throw "Task already exists. Run '$PSCommandPath status' or '$PSCommandPath remove' first."
    }

    $configuration = Get-DiscoveryConfiguration
    Invoke-DiscoveryPreflight $configuration
    $python = $configuration.PythonPath
    $workspace = $configuration.BookDevRoot
    if ($workspace.EndsWith('\')) {
        $workspace += '.'
    }
    $identity = [System.Security.Principal.WindowsIdentity]::GetCurrent()
    $taskAction = New-ScheduledTaskAction `
        -Execute $PowerShell `
        -Argument "-NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy Bypass -File `"$WindowsRunner`" -PythonPath `"$python`" -BookDevRoot `"$workspace`"" `
        -WorkingDirectory $Root
    $trigger = New-ScheduledTaskTrigger `
        -Once `
        -At (Get-Date).AddHours(6) `
        -RepetitionInterval (New-TimeSpan -Hours 6)
    $settings = New-ScheduledTaskSettingsSet `
        -MultipleInstances IgnoreNew `
        -StartWhenAvailable `
        -AllowStartIfOnBatteries `
        -DontStopIfGoingOnBatteries `
        -ExecutionTimeLimit (New-TimeSpan -Hours 3)
    $principal = New-ScheduledTaskPrincipal `
        -UserId $identity.Name `
        -LogonType Interactive `
        -RunLevel Limited

    Register-ScheduledTask `
        -TaskName $TaskName `
        -Description 'Refreshes the local Opportunity Discovery pilots every six hours.' `
        -Action $taskAction `
        -Trigger $trigger `
        -Settings $settings `
        -Principal $principal | Out-Null

    Write-Output "Installed user-level task: $TaskName"
    Write-Output 'The first run is scheduled six hours from now.'
    Show-Status
}

function Remove-Task {
    $task = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    if (-not $task) {
        Write-Output "Status: NOT INSTALLED ($TaskName)"
        return
    }

    Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false
    Write-Output "Removed task: $TaskName"
}

switch ($Action) {
    'plan' { Show-Plan }
    'preflight' { Invoke-DiscoveryPreflight (Get-DiscoveryConfiguration) }
    'install' { Install-Task }
    'status' { Show-Status }
    'remove' { Remove-Task }
}
