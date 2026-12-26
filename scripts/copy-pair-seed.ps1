# Offline SCADA fixture only. Keep the original node stopped throughout this copy.
param([switch]$ActiveActive)
$ErrorActionPreference = 'Stop'
$source = 'D:\MonsterDB\single\data'
$lab = if ($ActiveActive) { 'D:\MonsterDB\active-active' } else { 'D:\MonsterDB\redu' }
$seed = if ($ActiveActive) { 'seed' } else { 'source' }
$copy = Join-Path $lab "$seed\data"
function Assert-PlainPath([string]$Path) {
    $item = Get-Item -Force -LiteralPath $Path
    if ($item.Attributes -band [IO.FileAttributes]::ReparsePoint) { throw "Refusing link at $Path" }
}
foreach ($path in @('D:\MonsterDB', 'D:\MonsterDB\single', $source, "$source\node.lock")) {
    Assert-PlainPath $path
}
if (Test-Path -LiteralPath $lab) { throw "Use a fresh lab. Already exists at $lab" }
# Disk::open needs read/write access to this same file. Refuse an open node and
# keep the handle until copying finishes so the source cannot be restarted mid-copy.
$lock = [IO.File]::Open("$source\node.lock", 'Open', 'Read', 'None')
try {
    $queue = [Collections.Generic.Queue[string]]::new()
    $queue.Enqueue($source)
    $files = [Collections.Generic.List[IO.FileInfo]]::new()
    [long]$bytes = 0
    while ($queue.Count) {
        foreach ($entry in Get-ChildItem -LiteralPath $queue.Dequeue() -Force) {
            if ($entry.Attributes -band [IO.FileAttributes]::ReparsePoint) { throw "Refusing link $entry" }
            if ($entry.PSIsContainer) { $queue.Enqueue($entry.FullName); continue }
            if ($entry.FullName -eq "$source\node.lock") { continue }
            $files.Add($entry)
            $bytes += $entry.Length
        }
    }
    # Source clone, archive, both replicas and one transient snapshot, plus reserve.
    if ((Get-PSDrive D).Free -lt (5 * $bytes + 10GB)) { throw 'Insufficient space on D:' }
    New-Item -ItemType Directory -Path $lab | Out-Null
    foreach ($name in @($seed,'node1','node2')) {
        New-Item -ItemType Directory -Path (Join-Path $lab $name) | Out-Null
    }
    foreach ($file in $files) {
        $dst = Join-Path $copy $file.FullName.Substring($source.Length + 1)
        [IO.Directory]::CreateDirectory([IO.Path]::GetDirectoryName($dst)) | Out-Null
        [IO.File]::Copy($file.FullName, $dst, $false)
        if ([IO.FileInfo]::new($dst).Length -ne $file.Length) { throw "Short copy at $dst" }
    }
    [IO.File]::WriteAllText("$lab\$seed\copy.json", (@{ files=$files.Count; bytes=$bytes } | ConvertTo-Json))
    Write-Output "Copied $($files.Count) files ($bytes bytes) to $copy"
} finally {
    $lock.Dispose()
}
