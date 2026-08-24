$ErrorActionPreference = 'Stop'

$WorkspaceRoot = Split-Path -Parent $PSScriptRoot
$DataRoot = Join-Path $WorkspaceRoot 'data'
$Manifest = [System.Collections.Generic.List[object]]::new()

function Get-WorkspaceRelativePath {
    param([Parameter(Mandatory = $true)][string]$Path)

    $absolute = [System.IO.Path]::GetFullPath($Path)
    if (-not $absolute.StartsWith($WorkspaceRoot + [System.IO.Path]::DirectorySeparatorChar, [System.StringComparison]::OrdinalIgnoreCase)) {
        throw "Path is outside the workspace: $absolute"
    }
    return $absolute.Substring($WorkspaceRoot.Length + 1)
}

function Remove-SafeTree {
    param([Parameter(Mandatory = $true)][string]$Path)

    if (-not (Test-Path -LiteralPath $Path -PathType Container)) {
        return
    }

    $resolved = (Resolve-Path -LiteralPath $Path).Path
    if ($resolved -eq $DataRoot -or -not $resolved.StartsWith($DataRoot + [System.IO.Path]::DirectorySeparatorChar, [System.StringComparison]::OrdinalIgnoreCase)) {
        throw "Refusing to recursively remove unsafe path: $resolved"
    }

    Remove-Item -LiteralPath $resolved -Recurse -Force
}

function Convert-Qualifier {
    param([string]$Value)

    if ([string]::IsNullOrWhiteSpace($Value)) {
        return $null
    }

    $tokens = $Value.Trim('_').Split('_', [System.StringSplitOptions]::RemoveEmptyEntries)
    $normalized = foreach ($token in $tokens) {
        if ($token -match '^\d$') {
            '0' + $token
        }
        else {
            $token
        }
    }
    return ($normalized -join '_')
}

function Convert-StandardFileName {
    param([Parameter(Mandatory = $true)][System.IO.FileInfo]$File)

    $base = [System.IO.Path]::GetFileNameWithoutExtension($File.Name)
    $extension = $File.Extension.ToLowerInvariant()

    if ($extension -eq '.lnk' -and $base -match '2025年') {
        return 'year_2025_shortcut.lnk'
    }

    $caseId = $null
    if ($base -match '^\s*([A-Za-z0-9]+)') {
        $caseId = $Matches[1].ToLowerInvariant()
    }

    $translated = $base
    $replacements = [ordered]@{
        '术中记录右' = '_intraoperative_record_right_'
        '术中记录左' = '_intraoperative_record_left_'
        '术中用药'   = '_intraoperative_medication_'
        '术中用呀'   = '_intraoperative_medication_'
        '术中事件'   = '_intraoperative_event_'
        '术中时间'   = '_intraoperative_time_'
        '术前用药'   = '_preoperative_medication_'
        '用药记录'   = '_medication_record_'
        '用药数据'   = '_medication_data_'
        '用啊哟数据' = '_medication_data_'
        '事件'       = '_event_'
        '快捷方式'   = '_shortcut_'
        '左'         = '_left_'
        '右'         = '_right_'
        '月'         = 'm'
        '年'         = '_year_'
    }
    foreach ($entry in $replacements.GetEnumerator()) {
        $translated = $translated.Replace($entry.Key, $entry.Value)
    }

    $translated = $translated.ToLowerInvariant()
    $translated = $translated -replace '[^a-z0-9]+', '_'
    $translated = $translated.Trim('_')

    $rest = $translated
    if ($caseId -and $rest.StartsWith($caseId, [System.StringComparison]::OrdinalIgnoreCase)) {
        $rest = $rest.Substring($caseId.Length).Trim('_')
    }

    $role = $null
    $semanticRoles = @(
        'intraoperative_record_right',
        'intraoperative_record_left',
        'intraoperative_medication',
        'preoperative_medication',
        'intraoperative_event',
        'intraoperative_time',
        'medication_record',
        'medication_data',
        'event',
        'shortcut'
    )
    foreach ($candidate in $semanticRoles) {
        if ($rest -match ('(^|_)' + [regex]::Escape($candidate) + '(_|$)')) {
            $role = $candidate
            $rest = ($rest -replace ('(^|_)' + [regex]::Escape($candidate) + '(_|$)'), '_').Trim('_')
            break
        }
    }

    if (-not $role) {
        $role = switch ($extension) {
            { $_ -in '.jpg', '.jpeg', '.png', '.tif', '.tiff', '.bmp' } { 'image'; break }
            '.pdf'  { 'report'; break }
            { $_ -in '.xls', '.xlsx', '.csv', '.tsv' } { 'data'; break }
            '.tmp'  { 'temporary'; break }
            '.lnk'  { 'shortcut'; break }
            default { 'file'; break }
        }
    }

    $qualifier = Convert-Qualifier -Value $rest
    $parts = [System.Collections.Generic.List[string]]::new()
    if ($caseId) {
        $parts.Add('case')
        $parts.Add($caseId)
    }
    $parts.Add($role)
    if ($qualifier) {
        $parts.Add($qualifier)
    }

    return (($parts -join '_') + $extension)
}

function Get-UniqueDestination {
    param(
        [Parameter(Mandatory = $true)][string]$Directory,
        [Parameter(Mandatory = $true)][string]$FileName
    )

    $candidate = Join-Path $Directory $FileName
    if (-not (Test-Path -LiteralPath $candidate)) {
        return $candidate
    }

    $stem = [System.IO.Path]::GetFileNameWithoutExtension($FileName)
    $extension = [System.IO.Path]::GetExtension($FileName)
    $index = 2
    do {
        $candidate = Join-Path $Directory ('{0}_duplicate_{1:d2}{2}' -f $stem, $index, $extension)
        $index++
    } while (Test-Path -LiteralPath $candidate)

    return $candidate
}

function Move-BatchFiles {
    param(
        [Parameter(Mandatory = $true)][string]$SourceRelative,
        [Parameter(Mandatory = $true)][string]$TargetRelative
    )

    $source = Join-Path $DataRoot $SourceRelative
    $target = Join-Path $DataRoot $TargetRelative
    if (-not (Test-Path -LiteralPath $source -PathType Container)) {
        throw "Missing source folder: $source"
    }

    New-Item -ItemType Directory -Force -Path $target | Out-Null
    $files = @(Get-ChildItem -LiteralPath $source -Recurse -File | Sort-Object FullName)
    foreach ($file in $files) {
        $oldPath = Get-WorkspaceRelativePath -Path $file.FullName
        $newName = Convert-StandardFileName -File $file
        $destination = Get-UniqueDestination -Directory $target -FileName $newName
        Move-Item -LiteralPath $file.FullName -Destination $destination
        $Manifest.Add([pscustomobject]@{
            category = 'dataset_file'
            old_path = $oldPath
            new_path = Get-WorkspaceRelativePath -Path $destination
        })
    }

    Remove-SafeTree -Path $source
}

$groups = @(
    [pscustomobject]@{ Source = 'year_2023\4.18胸外数据(1)';             Target = 'year_2023\batch_2023-04-18' },
    [pscustomobject]@{ Source = 'year_2023\4.20胸外数据';                Target = 'year_2023\batch_2023-04-20' },
    [pscustomobject]@{ Source = 'year_2023\4.27胸科数据';                Target = 'year_2023\batch_2023-04-27' },
    [pscustomobject]@{ Source = 'year_2023\5.4胸科数据';                 Target = 'year_2023\batch_2023-05-04' },
    [pscustomobject]@{ Source = 'year_2023\5.12胸科数据';                Target = 'year_2023\batch_2023-05-12' },
    [pscustomobject]@{ Source = 'year_2023\5.16胸科数据';                Target = 'year_2023\batch_2023-05-16' },
    [pscustomobject]@{ Source = 'year_2023\6.6胸科数据';                 Target = 'year_2023\batch_2023-06-06_part_01' },
    [pscustomobject]@{ Source = 'year_2023\6.6胸科数据2';                Target = 'year_2023\batch_2023-06-06_part_02' },
    [pscustomobject]@{ Source = 'year_2023\6.8胸科数据';                 Target = 'year_2023\batch_2023-06-08' },

    [pscustomobject]@{ Source = 'year_2024\_staging\source_09';         Target = 'year_2024\batch_2024-03-06' },
    [pscustomobject]@{ Source = 'year_2024\_staging\source_10';         Target = 'year_2024\batch_2024-03-07' },
    [pscustomobject]@{ Source = 'year_2024\_staging\source_11';         Target = 'year_2024\batch_2024-03-15' },
    [pscustomobject]@{ Source = 'year_2024\_staging\source_01';         Target = 'year_2024\batch_2024-03-24' },
    [pscustomobject]@{ Source = 'year_2024\_staging\source_02';         Target = 'year_2024\batch_2024-03-28_part_01' },
    [pscustomobject]@{ Source = 'year_2024\_staging\source_03';         Target = 'year_2024\batch_2024-03-28_part_02' },
    [pscustomobject]@{ Source = 'year_2024\_staging\source_04';         Target = 'year_2024\batch_2024-03-30' },
    [pscustomobject]@{ Source = 'year_2024\_staging\source_05';         Target = 'year_2024\batch_2024-03-31' },
    [pscustomobject]@{ Source = 'year_2024\_staging\source_12\4.2胸外数据2'; Target = 'year_2024\batch_2024-04-02' },
    [pscustomobject]@{ Source = 'year_2024\_staging\source_12\4.6胸外数据';  Target = 'year_2024\batch_2024-04-06' },
    [pscustomobject]@{ Source = 'year_2024\_staging\source_07';         Target = 'year_2024\batch_2024-04-12_part_01' },
    [pscustomobject]@{ Source = 'year_2024\_staging\source_06';         Target = 'year_2024\batch_2024-04-12_part_02' },
    [pscustomobject]@{ Source = 'year_2024\_staging\source_08';         Target = 'year_2024\batch_2024-04-14' },

    [pscustomobject]@{ Source = 'year_2025\6.15胸科数据(1)';             Target = 'year_2025\batch_2025-06-15' },
    [pscustomobject]@{ Source = 'year_2025\6.16胸外数据(1)';             Target = 'year_2025\batch_2025-06-16' },
    [pscustomobject]@{ Source = 'year_2025\6.18胸科数据';                Target = 'year_2025\batch_2025-06-18' },
    [pscustomobject]@{ Source = 'year_2025\6.24胸科数据';                Target = 'year_2025\batch_2025-06-24' },
    [pscustomobject]@{ Source = 'year_2025\6.25胸科数据';                Target = 'year_2025\batch_2025-06-25' },
    [pscustomobject]@{ Source = 'year_2025\6.27胸外数据';                Target = 'year_2025\batch_2025-06-27' },
    [pscustomobject]@{ Source = 'year_2025\6.29胸外数据';                Target = 'year_2025\batch_2025-06-29' },
    [pscustomobject]@{ Source = 'year_2025\7.1胸科数据';                 Target = 'year_2025\batch_2025-07-01' }
)

foreach ($group in $groups) {
    Write-Host ("Normalizing {0} -> {1}" -f $group.Source, $group.Target)
    Move-BatchFiles -SourceRelative $group.Source -TargetRelative $group.Target
}

$stagingRoot = Join-Path $DataRoot 'year_2024\_staging'
Remove-SafeTree -Path $stagingRoot

# These are redundant copies extracted from breast_data_2024.rar. The source archive
# in the workspace root remains intact, so removing these copies does not lose source data.
Get-ChildItem -LiteralPath (Join-Path $DataRoot 'year_2024') -File |
    Where-Object { $_.Extension.ToLowerInvariant() -in '.rar', '.zip' } |
    Remove-Item -Force

$archiveMappings = @(
    [pscustomobject]@{ Old = '23年合集.rar';   New = 'breast_data_2023.rar' },
    [pscustomobject]@{ Old = '24总.rar';       New = 'breast_data_2024.rar' },
    [pscustomobject]@{ Old = '25年总数据.rar'; New = 'breast_data_2025.rar' }
)
foreach ($mapping in $archiveMappings) {
    $source = Join-Path $WorkspaceRoot $mapping.Old
    $destination = Join-Path $WorkspaceRoot $mapping.New
    if (Test-Path -LiteralPath $destination) {
        throw "Archive destination already exists: $destination"
    }
    Move-Item -LiteralPath $source -Destination $destination
    $Manifest.Add([pscustomobject]@{
        category = 'source_archive'
        old_path = $mapping.Old
        new_path = $mapping.New
    })
}

$folderManifest = foreach ($group in $groups) {
    [pscustomobject]@{
        old_folder = 'data\' + $group.Source
        new_folder = 'data\' + $group.Target
    }
}
$folderManifest | Export-Csv -LiteralPath (Join-Path $DataRoot 'folder_rename_manifest.csv') -NoTypeInformation -Encoding UTF8
$Manifest | Export-Csv -LiteralPath (Join-Path $DataRoot 'file_rename_manifest.csv') -NoTypeInformation -Encoding UTF8

Write-Host ("Normalized {0} files across {1} batch folders." -f ($Manifest | Where-Object category -eq 'dataset_file').Count, $groups.Count)
