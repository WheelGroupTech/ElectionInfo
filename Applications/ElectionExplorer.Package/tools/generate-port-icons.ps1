# Regenerates the macOS and Linux icons (ElectionExplorer/res/icons/*.png) from the logo
# source PNG, the same art and crop as the Windows icon (generate-icon.ps1): transparent
# margins trimmed, the content center-cropped to a square, then inset about 9% so the art does
# not touch the edge (232 of 256 there, 928 of 1024 here).
#
# Writes icon-<n>.png for n = 16, 32, 48, 64, 128, 256, 512, 1024. CMake makes the Mac's
# AppIcon.icns from them (iconutil) and installs them as the Linux hicolor icons.
#
# Requires ImageMagick 7+ ("magick" on PATH). Run from anywhere:
#   pwsh -File tools\generate-port-icons.ps1

param(
    [string]$SourcePng = "$PSScriptRoot\logo-source.png",
    [string]$OutDir    = "$PSScriptRoot\..\..\ElectionExplorer\res\icons"
)

$ErrorActionPreference = "Stop"

if (-not (Get-Command magick -ErrorAction SilentlyContinue)) {
    throw "ImageMagick ('magick') not found on PATH. Install ImageMagick 7+."
}
if (-not (Test-Path $SourcePng)) {
    throw "Source image not found: $SourcePng"
}
New-Item -ItemType Directory -Force -Path $OutDir | Out-Null

$tmp = Join-Path ([System.IO.Path]::GetTempPath()) ("port_icons_" + [guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Force -Path $tmp | Out-Null
$trim   = Join-Path $tmp "trim.png"
$square = Join-Path $tmp "square.png"
$master = Join-Path $tmp "master1024.png"

try {
    # 1. Trim fully-transparent margins down to the logo content.
    & magick $SourcePng -trim +repage $trim
    $dims = (& magick identify -format "%w %h" $trim) -split ' '
    $side = [Math]::Min([int]$dims[0], [int]$dims[1])

    # 2. Center-crop the (portrait) content to a square.
    & magick $trim -background none -gravity center -extent "${side}x${side}" +repage $square

    # 3. Inset as the Windows icon is (232/256), on a 1024x1024 canvas.
    & magick $square -resize 928x928 -background none -gravity center -extent 1024x1024 $master

    # 4. Each size from the master; no metadata, so the files only change when the art does.
    foreach ($n in 16, 32, 48, 64, 128, 256, 512, 1024) {
        $out = Join-Path $OutDir "icon-$n.png"
        & magick $master -filter Lanczos -resize "${n}x${n}" -strip -define png:exclude-chunks=date,time $out
        Write-Host "Wrote $out"
    }
}
finally {
    Remove-Item -Recurse -Force $tmp -ErrorAction SilentlyContinue
}
