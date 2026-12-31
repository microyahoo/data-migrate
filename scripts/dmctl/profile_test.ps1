[CmdletBinding()]
param([string]$Installer, [string]$Workspace, [string]$CompletionBinary)
$ErrorActionPreference = 'Stop'

$tokens = $null
$parseErrors = $null
$syntax = [Management.Automation.Language.Parser]::ParseFile($Installer, [ref]$tokens, [ref]$parseErrors)
if ($parseErrors) { throw "Installer syntax errors: $parseErrors" }
$writer = $syntax.Find({ param($node) $node -is [Management.Automation.Language.FunctionDefinitionAst] -and $node.Name -eq 'Update-DmctlProfile' }, $true)
if (-not $writer) { throw 'Missing profile writer' }
Invoke-Expression $writer.Extent.Text

function Assert-ProfileBytes {
    param([string]$Path, [string]$Content, [Text.Encoding]$Encoding)
    [byte[]]$expected = $Encoding.GetPreamble() + $Encoding.GetBytes($Content)
    $actual = [IO.File]::ReadAllBytes($Path)
    if ([Convert]::ToBase64String($actual) -cne [Convert]::ToBase64String($expected)) {
        throw "Profile content or encoding changed: $Path"
    }
}

$original = "# 用户原有配置`r`n`$global:DmctlExistingSetting = 'preserved'`r`n"
$block = "# >>> dmctl installer >>>`n`$global:DmctlCompletionLoaded = 'loaded'`n# <<< dmctl installer <<<`n"
$scenarios = @(
    @{ Name = 'utf8'; Encoding = [Text.UTF8Encoding]::new($false); Content = $original },
    @{ Name = 'utf8-bom'; Encoding = [Text.UTF8Encoding]::new($true); Content = $original },
    @{ Name = 'utf16-le'; Encoding = [Text.UnicodeEncoding]::new($false, $true); Content = $original },
    @{ Name = 'utf16-be'; Encoding = [Text.UnicodeEncoding]::new($true, $true); Content = $original },
    @{ Name = 'utf16-empty'; Encoding = [Text.UnicodeEncoding]::new($false, $true); Content = '' }
)
foreach ($scenario in $scenarios) {
    $path = Join-Path $Workspace "$($scenario.Name).ps1"
    [IO.File]::WriteAllText($path, $scenario.Content, $scenario.Encoding)
    for ($iteration = 0; $iteration -lt 2; $iteration++) {
        Update-DmctlProfile -Path $path -Block $block
        Assert-ProfileBytes -Path $path -Content ($scenario.Content + $block) -Encoding $scenario.Encoding
        $global:DmctlCompletionLoaded = $null
        . $path
        if ($global:DmctlCompletionLoaded -ne 'loaded') { throw "Profile did not load: $path" }
        if ($scenario.Content -and $global:DmctlExistingSetting -ne 'preserved') { throw "Original settings did not load: $path" }
    }
    for ($iteration = 0; $iteration -lt 2; $iteration++) {
        Update-DmctlProfile -Path $path
        Assert-ProfileBytes -Path $path -Content $scenario.Content -Encoding $scenario.Encoding
    }
    [IO.File]::WriteAllText($path, ($scenario.Content + '# <<< dmctl installer <<<' + "`n"), $scenario.Encoding)
    $rejected = $false
    try { Update-DmctlProfile -Path $path -Block $block } catch { $rejected = $true }
    if (-not $rejected) { throw "Malformed profile accepted: $path" }
    Assert-ProfileBytes -Path $path -Content ($scenario.Content + '# <<< dmctl installer <<<' + "`n") -Encoding $scenario.Encoding
    Write-Output "$($scenario.Name): install, reinstall, load, uninstall and encoding preservation passed"
}

$newProfile = Join-Path $Workspace 'new-profile.ps1'
Update-DmctlProfile -Path $newProfile
if (Test-Path -LiteralPath $newProfile) { throw 'Uninstall created a missing profile' }
Update-DmctlProfile -Path $newProfile -Block $block
Assert-ProfileBytes -Path $newProfile -Content $block -Encoding ([Text.UTF8Encoding]::new($false))
Write-Output 'New profile uses UTF-8 without BOM'

$activation = $syntax.EndBlock.Statements | Where-Object { $_ -is [Management.Automation.Language.IfStatementAst] -and $_.Extent.Text.StartsWith('if (-not $Uninstall)') }
if (-not $activation) { throw 'Missing current-session completion activation' }
$env:LOCALAPPDATA = $Workspace
$stateDirectory = Join-Path $Workspace 'dmctl'
New-Item -ItemType Directory -Path $stateDirectory -Force | Out-Null
$completion = Join-Path $stateDirectory 'completion.ps1'
[IO.File]::WriteAllText($completion, '$global:DmctlImmediateCompletion = "loaded"')
$Uninstall = $false
$global:DmctlImmediateCompletion = $null
Invoke-Expression $activation.Extent.Text
if ($global:DmctlImmediateCompletion -ne 'loaded') { throw 'Installation did not activate completion in the current session' }
Write-Output 'PowerShell completion activates immediately after installation'
if ($CompletionBinary) {
    $generated = & $CompletionBinary completion powershell
    if ($LASTEXITCODE -ne 0) { throw 'Completion generation failed' }
    [IO.File]::WriteAllLines($completion, [string[]]$generated, [Text.UTF8Encoding]::new($false))
    $env:PATH = (Split-Path $CompletionBinary) + [IO.Path]::PathSeparator + $env:PATH
    Invoke-Expression $activation.Extent.Text
    $line = 'dmctl task l'
    $matches = [Management.Automation.CommandCompletion]::CompleteInput($line, $line.Length, $null).CompletionMatches
    if (-not ($matches | Where-Object { $_.CompletionText.Trim() -eq 'list' })) { throw 'Current-session completion did not return list' }
    Write-Output 'PowerShell current-session completion returns list'
}
