# Use the current Windows account to encrypt a short-lived Groq key for the loopback API.
[CmdletBinding()]
param([switch]$Disable)
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$path = Join-Path $root 'reports\integration\llm\groq.dpapi'
if ($Disable) {
    if (Test-Path -LiteralPath $path) { Remove-Item -LiteralPath $path }
    Write-Output 'Groq disabled for new demo requests.'
    return
}
Add-Type -AssemblyName System.Security
$key = $env:FINOBS_LLM_API_KEY
if (-not $key) {
    $secret = Read-Host 'New Groq key (hidden)' -AsSecureString
    $key = [Net.NetworkCredential]::new('', $secret).Password.Trim()
}
if ($key -notmatch '^gsk_[A-Za-z0-9_-]{30,200}$') { throw 'Invalid Groq key format' }
$expiry = [DateTimeOffset]::UtcNow.AddHours(3).ToUnixTimeSeconds()
$bytes = [Text.Encoding]::UTF8.GetBytes("$expiry|$key")
try {
    $encrypted = [Security.Cryptography.ProtectedData]::Protect(
        $bytes, $null, [Security.Cryptography.DataProtectionScope]::CurrentUser)
    [void][IO.Directory]::CreateDirectory([IO.Path]::GetDirectoryName($path))
    [IO.File]::WriteAllBytes($path, $encrypted)
} finally {
    [Array]::Clear($bytes,0,$bytes.Length)
    $key = $null
}
Write-Output 'Groq enabled for 3 hours under this Windows account. Use -Disable to remove the encrypted file.'
