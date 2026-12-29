#requires -Version 7.0
[CmdletBinding()]
param(
    [switch]$Quick,
    [ValidateRange(1, 10000)][int]$Cycles = 10,
    [ValidateRange(1, 100)][int]$Repetitions = 3,
    [string]$OutputDirectory = (Join-Path $PSScriptRoot "artifacts/$(Get-Date -Format yyyyMMdd-HHmmss)"),
    [switch]$ReportOnly,

    # Runs the clients in a Linux container next to the broker, without the port relay of Docker Desktop.
    [switch]$InContainer,
    [string]$SdkImage = 'mcr.microsoft.com/dotnet/sdk:11.0'
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$output = [System.IO.Path]::GetFullPath($OutputDirectory, $PWD.Path)
$failed = $false
$container = $null

# The container gets a copy of the sources, so its build output does not mix with that of the host. It starts the brokers
# through the Docker socket.
function Start-ClientContainer {
    $solution = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
    $project = '/work/test/performance/AdaskoTheBeAsT.Hare.PerformanceTests'
    $id = docker run --detach --rm --volume '/var/run/docker.sock:/var/run/docker.sock' `
        --volume "${solution}:/source:ro" --volume "${output}:/output" --workdir $project `
        --env HARE_RABBITMQ_DIRECT=true --env HARE_RABBITMQ_IMAGE --env TESTCONTAINERS_HOST_OVERRIDE=host.docker.internal `
        --env DOTNET_NOLOGO=true $SdkImage sleep infinity
    if ($LASTEXITCODE) { throw 'The client container did not start.' }
    docker exec $id sh -c 'tar -C /source --exclude=bin --exclude=obj --exclude=artifacts --exclude=TestResults -cf - . | tar -C /work -xf -'
    if ($LASTEXITCODE) {
        docker rm --force $id | Out-Null
        throw 'Copying the sources failed.'
    }
    return $id
}

function Invoke-Dotnet([string[]]$Arguments) {
    if ($container) { docker exec $container dotnet @Arguments } else { dotnet @Arguments }
}

# Two clients and two sizes for four operations of three protocols and two more operations of streams.
$expectedCases = 2 * 2 * (4 * 3 + 2)
$faultChecks = 'Recovery', 'BrokerRestart', 'KillsUnderLoad'

function Export-MeasurementCsv($Rows, [string]$Name) {
    $culture = [cultureinfo]::CurrentCulture
    try {
        [cultureinfo]::CurrentCulture = [cultureinfo]::InvariantCulture
        $Rows | Export-Csv -LiteralPath "$output/$Name.csv"
    }
    finally {
        [cultureinfo]::CurrentCulture = $culture
    }
}

# Reads the cases of a log. The last attempt of a repeated case counts. Use total nanoseconds and bytes from the pinned
# BenchmarkDotNet runner. Its Markdown rounds sub-byte values to zero.
function Read-Cases([string]$Suite) {
    $rows = @{}
    foreach ($line in Get-Content -LiteralPath "$output/$Suite.log") {
        if ($line -match '^// Benchmark: (Amqp091|Amqp|Stream)(Consume|PublishOneByOne|Publish|SendLoop|EntryLoop)Benchmarks\.(Official|Hare)(Batches)?Async: .*IterationCount=(\d+),.*\[BodySize=(\d+)\]') {
            $operation = if ($Matches[4]) { 'Batch' } else { $Matches[2] }
            $key = "$($Matches[1])/$operation/$($Matches[6])/$($Matches[3])"
            $rows[$key] = [ordered]@{
                Protocol = $Matches[1]
                Operation = $operation
                Size = [int]$Matches[6]
                Client = $Matches[3]
                Iterations = [int]$Matches[5]
                Samples = @()
                CpuUs = $null
                Bytes = $null
                GcOperations = 0
                FailedAttempts = if ($rows.ContainsKey($key)) { $rows[$key].FailedAttempts + 1 } else { 0 }
                Success = $false
            }
            $case = $rows[$key]
        }
        elseif ($line -match '^WorkloadResult\s+\d+:\s+(\d+) op,\s+([\d.]+) ns,') {
            $case.Samples += [double]$Matches[2] / [int]$Matches[1]
        }
        elseif ($line -match '^// CPU .*: ([\d.]+) us per message') {
            $case.CpuUs = [double]$Matches[1]
        }
        elseif ($line -match '^// GC:\s+\d+\s+\d+\s+\d+\s+(\d+)\s+(\d+)') {
            $case.Bytes = [long]$Matches[1]
            $case.GcOperations = [int]$Matches[2]
        }
        elseif ($line -match '^// Benchmark Process \d+ has exited with code 0\.') {
            $case.Success = $true
        }
    }
    return $rows
}

function Get-IncompleteKeys($Rows) {
    @($Rows.Keys | Where-Object { -not $Rows[$_].Success -or $Rows[$_].Samples.Count -ne $Rows[$_].Iterations } | Sort-Object)
}

function Read-BrokerMeasurements([string]$Suite) {
    $rows = Read-Cases $Suite
    if ($rows.Count -ne $expectedCases) { throw "$Suite has $($rows.Count) cases. Expected $expectedCases." }
    $incomplete = @(Get-IncompleteKeys $rows)
    if ($incomplete) { throw "Incomplete $Suite cases: $($incomplete -join ', ')" }
    return $rows
}

# The name of a case for the filter of BenchmarkDotNet.
function Get-CaseFilter($Case) {
    $isBatch = $Case.Operation -eq 'Batch'
    $class = "$($Case.Protocol)$($isBatch ? 'Publish' : $Case.Operation)Benchmarks"
    return "*.$class.$($Case.Client)$($isBatch ? 'Batches' : '')Async(BodySize: $($Case.Size))"
}

if (-not $ReportOnly) {
    New-Item -ItemType Directory -Path $output | Out-Null
    $target = if ($InContainer) { '/output' } else { $output }
    Push-Location (Join-Path $PSScriptRoot 'AdaskoTheBeAsT.Hare.PerformanceTests')
    try {
        if ($InContainer) { $container = Start-ClientContainer }
        Invoke-Dotnet @('build', '-c', 'Release')
        if ($LASTEXITCODE) { throw 'Release build failed.' }

        # MemoryDiagnoser runs an extra invocation after the timed samples.
        $suites = if ($Quick) { 'allocations' } else { 'timing', 'allocations' }
        foreach ($suite in $suites) {
            $command = @('run', '--no-build', '-c', 'Release', '--')
            if ($Quick) { $command += '--quick' }
            if ($suite -eq 'allocations') { $command += '--allocations' }
            Invoke-Dotnet ($command + '--filter', '*', '--artifacts', "$target/$suite") | Tee-Object -FilePath "$output/$suite.log"
            $exitCode = $LASTEXITCODE
            $rows = Read-Cases $suite
            if ($exitCode -and -not (Get-IncompleteKeys $rows)) { throw "$suite failed. See $output/$suite.log" }

            # One client that fails must not cost the results of the others. The report counts the failed attempts.
            for ($attempt = 1; $attempt -le 2; $attempt++) {
                foreach ($key in Get-IncompleteKeys $rows) {
                    Write-Warning "$key failed in $suite. Repeating it."
                    $artifacts = "$target/$suite/repeat-$attempt-$($key -replace '/', '-')"
                    Invoke-Dotnet ($command + '--filter', (Get-CaseFilter $rows[$key]), '--artifacts', $artifacts) |
                        Tee-Object -FilePath "$output/$suite.log" -Append
                }
                $rows = Read-Cases $suite
            }
        }

        for ($run = 1; $run -le $Repetitions; $run++) {
            Invoke-Dotnet @('run', '--no-build', '-c', 'Release', '--', '--stability', "$Cycles") | Tee-Object -FilePath "$output/stability-$run.log"
            if ($LASTEXITCODE) {
                Write-Warning "Stability run $run failed. See $output/stability-$run.log"
                $failed = $true
            }
        }
    }
    finally {
        if ($container) { docker rm --force $container | Out-Null }
        Pop-Location
    }
}

$allocations = Read-BrokerMeasurements allocations
$timings = if ($Quick) { $allocations } else { Read-BrokerMeasurements timing }
$measurements = foreach ($key in $timings.Keys | Sort-Object) {
    $case = $timings[$key]
    $gc = $allocations[$key]
    if ($null -eq $gc.Bytes -or $gc.GcOperations -lt 1) { throw "Missing allocation data for $key" }
    $stats = $case.Samples | Measure-Object -Average -StandardDeviation
    $baseline = $timings[$key -replace '/Hare$', '/Official'].Samples | Measure-Object -Average
    [pscustomobject]@{
        Protocol = $case.Protocol
        Operation = $case.Operation
        BodyBytes = $case.Size
        Client = $case.Client
        MessagesPerSecond = [math]::Round(1e9 / $stats.Average)
        ThroughputVsOfficial = [math]::Round($baseline.Average / $stats.Average, 4)
        MeanUs = [math]::Round($stats.Average / 1000, 4)
        StdDevUs = [math]::Round($stats.StandardDeviation / 1000, 4)
        ClientCpuUs = $case.CpuUs
        AllocatedBytesPerMessage = [math]::Round($gc.Bytes / $gc.GcOperations, 4)
        AllocatedBytes = $gc.Bytes
        AllocationOperations = $gc.GcOperations
        FailedAttempts = $case.FailedAttempts + $(if ($Quick) { 0 } else { $gc.FailedAttempts })
        SamplesNsPerMessage = $case.Samples.ForEach({ $_.ToString([cultureinfo]::InvariantCulture) }) -join ' '
    }
}
Export-MeasurementCsv $measurements measurements

$stability = foreach ($run in 1..$Repetitions) {
    $checks = @(Get-Content -LiteralPath "$output/stability-$run.log" | Where-Object { $_ -like '{"Client":*' } | ConvertFrom-Json)
    $groups = @($checks | Group-Object Client)
    if ($groups.Count -ne 6) { $failed = $true }
    foreach ($group in $groups) {
        $lifecycle = @($group.Group | Where-Object Check -EQ Lifecycle)
        $faults = @($group.Group | Where-Object Check -In $faultChecks)
        if ($lifecycle.Count -ne $Cycles -or $faults.Count -ne $faultChecks.Count -or $group.Group.Passed -contains $false) {
            Write-Warning "Failed or incomplete stability run $run for $($group.Name)"
            $failed = $true
        }
    }
    $checks | Select-Object @{ Name='Run'; Expression={ $run } }, *
}
Export-MeasurementCsv $stability stability
$measurements | Format-Table Protocol, Operation, BodyBytes, Client, MessagesPerSecond, ThroughputVsOfficial, MeanUs, ClientCpuUs, AllocatedBytesPerMessage
Write-Host "Wrote measurements.csv and stability.csv to $output"
if ($failed) { throw 'Some stability checks failed or are missing. See the stability logs.' }
