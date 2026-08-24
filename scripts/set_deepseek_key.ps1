$ErrorActionPreference = "Stop"

$projectRoot = Split-Path -Parent $PSScriptRoot
$envPath = Join-Path $projectRoot ".env"
$secureKey = Read-Host "Enter the rotated DEEPSEEK_API_KEY" -AsSecureString
$pointer = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($secureKey)
try {
    $plainKey = [Runtime.InteropServices.Marshal]::PtrToStringBSTR($pointer)
    if ([string]::IsNullOrWhiteSpace($plainKey)) {
        throw "The API key cannot be empty."
    }
    [IO.File]::WriteAllText($envPath, "DEEPSEEK_API_KEY=$plainKey`n", [Text.UTF8Encoding]::new($false))
}
finally {
    if ($pointer -ne [IntPtr]::Zero) {
        [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($pointer)
    }
    $plainKey = $null
}

$identity = [Security.Principal.WindowsIdentity]::GetCurrent().Name
$account = [Security.Principal.NTAccount]::new($identity)
$acl = [Security.AccessControl.FileSecurity]::new()
$acl.SetOwner($account)
$acl.SetAccessRuleProtection($true, $false)
$rule = [Security.AccessControl.FileSystemAccessRule]::new(
    $account,
    [Security.AccessControl.FileSystemRights]::FullControl,
    [Security.AccessControl.AccessControlType]::Allow
)
$acl.AddAccessRule($rule)
Set-Acl -LiteralPath $envPath -AclObject $acl
Write-Host "Saved .env with access restricted to the current Windows user."
