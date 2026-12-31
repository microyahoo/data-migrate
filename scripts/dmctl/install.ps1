[CmdletBinding()]
param([uri]$Base = 'https://downloads.example.com/dmctl/prod', [string]$Version, [string]$Destination, [switch]$Uninstall)
$ErrorActionPreference = 'Stop'
$script:DmctlPackageVersion = ""

function Update-DmctlProfile {
    param([string]$Path, [string]$Block)
    if (-not $Path) { return }
    $encoding = [Text.UTF8Encoding]::new($false)
    $content = ''
    if (Test-Path -LiteralPath $Path) {
        $reader = [IO.StreamReader]::new($Path, $encoding, $true)
        try {
            $content = $reader.ReadToEnd()
            $encoding = $reader.CurrentEncoding
        } finally { $reader.Dispose() }
    } elseif (-not $Block) { return }
    $start = '(?m)^# >>> dmctl installer >>>\r?$'
    $end = '(?m)^# <<< dmctl installer <<<\r?$'
    $pattern = '(?ms)^# >>> dmctl installer >>>\r?\n.*?^# <<< dmctl installer <<<(\r?\n|$)'
    $starts = [regex]::Matches($content, $start).Count
    if ($starts -ne [regex]::Matches($content, $end).Count -or $starts -ne [regex]::Matches($content, $pattern).Count) {
        throw "Unrecognized dmctl configuration block in $Path; original file preserved"
    }
    if ($starts -eq 0 -and -not $Block) { return }
    $content = [regex]::Replace($content, $pattern, '')
    if ($Block) {
        if ($content.Length -gt 0 -and -not $content.EndsWith("`n")) { $content += "`n" }
        $content += $Block
    }
    [IO.File]::WriteAllText($Path, $content, $encoding)
}

function Install-Dmctl {
    [CmdletBinding()]
    param([uri]$Base = 'https://downloads.example.com/dmctl/prod', [string]$Version, [string]$Destination, [switch]$Uninstall)
    $stateDirectory = Join-Path $env:LOCALAPPDATA 'dmctl'
    $stateFile = Join-Path $stateDirectory 'install.json'
    $state = $null
    if (Test-Path -LiteralPath $stateFile -PathType Leaf) {
        try { $state = Get-Content -LiteralPath $stateFile -Raw | ConvertFrom-Json }
        catch { Write-Warning 'Cannot read the installation record; user PATH will not be changed based on it' }
    }
    if ($Uninstall) {
        if (-not $Destination -and $state) { $Destination = $state.destination }
        if (-not $Destination) {
            foreach ($directory in @((Join-Path $stateDirectory 'bin'), (Join-Path $HOME '.local/bin'), (Join-Path $HOME 'go/bin'))) {
                if (Test-Path -LiteralPath (Join-Path $directory 'dmctl.exe') -PathType Leaf) { $Destination = $directory; break }
            }
        }
        if (-not $Destination) {
            $found = Get-Command dmctl -CommandType Application -ErrorAction SilentlyContinue
            if ($found) { $Destination = Split-Path $found.Source }
        }
        if ($Destination) {
            $Destination = [IO.Path]::GetFullPath($Destination)
            $target = Join-Path $Destination 'dmctl.exe'
            if (Test-Path -LiteralPath $target -PathType Container) { throw "Uninstall target is a directory; refusing to remove it: $target" }
            if (Test-Path -LiteralPath $target) { Remove-Item -LiteralPath $target -Force }
        }
        foreach ($profilePath in @($PROFILE.CurrentUserAllHosts, $PROFILE.CurrentUserCurrentHost, $PROFILE) | Select-Object -Unique) {
            Update-DmctlProfile -Path $profilePath
        }
        if ($state -and $state.addedToPath -and $Destination -eq $state.destination) {
            $userPath = [Environment]::GetEnvironmentVariable('Path', 'User')
            $entries = $userPath -split ';' | Where-Object { $_.TrimEnd('\') -ne $Destination.TrimEnd('\') }
            [Environment]::SetEnvironmentVariable('Path', ($entries -join ';'), 'User')
            $env:Path = ($env:Path -split ';' | Where-Object { $_.TrimEnd('\') -ne $Destination.TrimEnd('\') }) -join ';'
        }
        $config = Join-Path $HOME '.dmctl'
        if (Test-Path -LiteralPath $config) { Remove-Item -LiteralPath $config -Recurse -Force }
        $completion = Join-Path $stateDirectory 'completion.ps1'
        if (Test-Path -LiteralPath $completion) { Remove-Item -LiteralPath $completion -Force }
        if (Test-Path -LiteralPath $stateFile) { Remove-Item -LiteralPath $stateFile -Force }
        $defaultDirectory = Join-Path $stateDirectory 'bin'
        if ((Test-Path -LiteralPath $defaultDirectory) -and -not (Get-ChildItem -LiteralPath $defaultDirectory -Force)) {
            Remove-Item -LiteralPath $defaultDirectory
        }
        if ((Test-Path -LiteralPath $stateDirectory) -and -not (Get-ChildItem -LiteralPath $stateDirectory -Force)) {
            Remove-Item -LiteralPath $stateDirectory
        }
        Write-Host '[dmctl-install] dmctl uninstalled; configuration, credentials and installer-managed completion/PATH settings removed'
        return
    }
    if ($Base.AbsoluteUri -cnotmatch '^https://[^/?#@\s]+/[^?#\s]*/prod/?$' -or [Runtime.InteropServices.RuntimeInformation]::OSArchitecture -ne 'X64') {
        throw 'The release URL must use HTTPS and end in /prod; only x64 Windows is supported'
    }
    if (-not $Destination) { $Destination = Join-Path $stateDirectory 'bin' }
    $Destination = [IO.Path]::GetFullPath($Destination)
    $target = Join-Path $Destination 'dmctl.exe'
    if (Test-Path -LiteralPath $target -PathType Container) { throw 'Installation target is a directory' }
    New-Item -ItemType Directory -Path $Destination -Force | Out-Null
    $temporary = Join-Path $Destination ([guid]::NewGuid().ToString())
    try {
        if (-not $Version) { $Version = $script:DmctlPackageVersion }
        if (-not $Version) {
            $response = Invoke-WebRequest -UseBasicParsing "$($Base.AbsoluteUri.TrimEnd('/'))/latest/version" -MaximumRedirection 0 -TimeoutSec 60
            $content = $response.Content
            if ($content -is [byte[]]) { $content = [Text.Encoding]::UTF8.GetString($content) }
            if ($content.Length -gt 65) { throw 'Latest version response is too long' }
            $Version = $content.Trim()
        }
        if ($Version -cnotmatch '^[A-Za-z0-9][A-Za-z0-9._+-]{0,63}$' -or $Version -ceq 'local') { throw 'Invalid version name' }
        $url = "$($Base.AbsoluteUri.TrimEnd('/'))/$Version/dmctl-windows-amd64.exe"
        Invoke-WebRequest -UseBasicParsing $url -OutFile $temporary -MaximumRedirection 0 -TimeoutSec 120
        $sum = (Invoke-WebRequest -UseBasicParsing "$url.sha256" -MaximumRedirection 0 -TimeoutSec 120).Content
        if ($sum -is [byte[]]) { $sum = [Text.Encoding]::UTF8.GetString($sum) }
        if ($sum.Trim() -notmatch '^([0-9a-f]{64})\s+dmctl-windows-amd64\.exe$' -or (Get-FileHash -Algorithm SHA256 $temporary).Hash -ne $Matches[1]) { throw 'SHA-256 verification failed; existing installation unchanged' }
        Move-Item -Force -LiteralPath $temporary -Destination $target
    } finally { if (Test-Path -LiteralPath $temporary) { Remove-Item -LiteralPath $temporary } }
    $userPath = [Environment]::GetEnvironmentVariable('Path', 'User')
    $addedToPath = $state -and $state.addedToPath -and $state.destination -eq $Destination
    if (-not ($userPath -split ';' | Where-Object { $_.TrimEnd('\') -eq $Destination.TrimEnd('\') })) {
        $entries = @($userPath -split ';' | Where-Object { $_ }) + $Destination
        [Environment]::SetEnvironmentVariable('Path', ($entries -join ';'), 'User')
        $addedToPath = $true
    }
    if (-not ($env:Path -split ';' | Where-Object { $_.TrimEnd('\') -eq $Destination.TrimEnd('\') })) { $env:Path += ";$Destination" }
    New-Item -ItemType Directory -Path $stateDirectory -Force | Out-Null
    @{ destination = $Destination; addedToPath = [bool]$addedToPath } | ConvertTo-Json | Set-Content -LiteralPath $stateFile -Encoding UTF8
    $completion = Join-Path $stateDirectory 'completion.ps1'
    try {
        $generated = & $target completion powershell
        if ($LASTEXITCODE -ne 0) { throw 'Completion generation failed' }
        [IO.File]::WriteAllLines($completion, [string[]]$generated, [Text.UTF8Encoding]::new($false))
        if ($PROFILE) {
            $profileDirectory = Split-Path $PROFILE
            New-Item -ItemType Directory -Path $profileDirectory -Force | Out-Null
            $escaped = $completion.Replace("'", "''")
            $block = "# >>> dmctl installer >>>`nif (Test-Path -LiteralPath '$escaped') { . '$escaped' }`n# <<< dmctl installer <<<`n"
            Update-DmctlProfile -Path $PROFILE -Block $block
        }
    } catch { Write-Warning "Could not configure completion: $($_.Exception.Message)" }
    Write-Host "[dmctl-install] dmctl $Version installed. Run dmctl login to get started"
}

Install-Dmctl -Base $Base -Version $Version -Destination $Destination -Uninstall:$Uninstall
if (-not $Uninstall) {
    $dmctlCompletion = Join-Path $env:LOCALAPPDATA 'dmctl/completion.ps1'
    if (Test-Path -LiteralPath $dmctlCompletion) {
        try { . $dmctlCompletion }
        catch { Write-Warning "Could not activate completion: $($_.Exception.Message)" }
    }
}
