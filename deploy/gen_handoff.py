"""Generate handoff/install.ps1 — a self-contained deploy script for the dev box."""
import base64
import pathlib

src = pathlib.Path(__file__).parent
out_dir = src / "handoff"
out_dir.mkdir(exist_ok=True)

DOCKERFILE = r"""FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONIOENCODING=utf-8 \
    PORT=8080 \
    RNAHARNESS_ENTITY_DB=/app/data/entities.sqlite \
    RNAHARNESS_EVIDENCE_DB=/app/data/evidence.sqlite

RUN groupadd -g 1000 appuser \
 && useradd -u 1000 -g 1000 -m -s /bin/bash appuser

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt \
    -i https://pypi.tuna.tsinghua.edu.cn/simple

COPY rnaharness ./rnaharness
COPY server.py ./
COPY data ./data

RUN chown -R appuser:appuser /app && chmod -R a+rX /app

EXPOSE 8080
USER appuser

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/ping', timeout=4).status==200 else 1)"

CMD ["python", "server.py"]
"""

BLOBS = {
    "server.py": (src / "server.py").read_bytes(),
    "requirements.txt": (src / "requirements.txt").read_bytes(),
    ".agentarts_config.yaml": (src / ".agentarts_config.yaml").read_bytes(),
    # Read from disk — a stale hardcoded copy here silently kept the old base
    # image in the embedded payload while the file on disk looked correct.
    "Dockerfile": (src / "Dockerfile").read_bytes(),
}

HEAD = r"""<#
.SYNOPSIS
    RNAHarness -> 华为云 AgentArts 一键部署（在开发机上运行）。

.DESCRIPTION
    自包含脚本：内嵌全部源文件（base64）。开发机上已有 rnaharness/ 和
    data/*.sqlite，所以不需要跨网络传输 104 MB 实体库。

    流程：写文件 -> 暂存源码和数据 -> 建 venv 装 agentarts-sdk -> agentarts deploy

.PARAMETER CredFile
    credentials.csv 路径（华为云下载的那个，列名 User Name,Access Key Id,Secret Access Key）。
    不给就读环境变量，再没有就交互输入。AK/SK 只进当前进程环境，不落盘。

.PARAMETER Tag
    镜像 tag，默认 latest。

.EXAMPLE
    powershell -NoProfile -ExecutionPolicy Bypass -File .\install.ps1 -CredFile D:\credentials.csv
#>

param(
    [string]$CredFile = "",
    [string]$Tag = "latest"
)

$ErrorActionPreference = "Continue"
$Root   = "C:\RNAHarness"
$Work   = Join-Path $Root "_agentarts_deploy"
$Venv   = Join-Path $Root "_agentarts_venv"
$LogPath = Join-Path $Root "_agentarts_deploy.log"

function Step($m) { Write-Host ""; Write-Host ">>> $m" -ForegroundColor Cyan }
function Fail($m) { Write-Host "!! $m" -ForegroundColor Red; exit 1 }

Step "前置检查"
if (-not (Test-Path (Join-Path $Root "rnaharness"))) { Fail "找不到 $Root\rnaharness" }
foreach ($f in @("entities.sqlite", "evidence.sqlite")) {
    if (-not (Test-Path (Join-Path $Root "data\$f"))) { Fail "找不到 $Root\data\$f" }
}
$dv = docker version --format "{{.Server.Version}}" 2>$null
if (-not $dv) { Fail "Docker 守护进程没起来，先启动 Docker Desktop 并等它变绿" }
Write-Host "  docker server $dv"

$pyLauncher = $null
foreach ($c in @("py", "python")) {
    $cmd = Get-Command $c -ErrorAction SilentlyContinue
    if ($cmd) { $pyLauncher = $cmd.Source; break }
}
if (-not $pyLauncher) { Fail "找不到 python 或 py 启动器" }
Write-Host "  python launcher: $pyLauncher"

Step "写入部署文件到 $Work"
New-Item -ItemType Directory -Force -Path $Work | Out-Null
New-Item -ItemType Directory -Force -Path (Join-Path $Work "data") | Out-Null
"""

TAIL = r"""
Step "复制 rnaharness/ 和 sqlite"
$dstPkg = Join-Path $Work "rnaharness"
if (Test-Path $dstPkg) { Remove-Item -Recurse -Force $dstPkg }
Copy-Item -Recurse -Force (Join-Path $Root "rnaharness") $dstPkg
foreach ($f in @("entities.sqlite", "evidence.sqlite")) {
    Copy-Item -Force (Join-Path $Root "data\$f") (Join-Path $Work "data\$f")
    $sz = [math]::Round((Get-Item (Join-Path $Work "data\$f")).Length / 1MB, 1)
    Write-Host "  $f  $sz MB" -ForegroundColor Green
}

Step "准备 Python 环境"
if (-not (Test-Path (Join-Path $Venv "Scripts\python.exe"))) {
    & $pyLauncher -3 -m venv $Venv
    if (-not (Test-Path (Join-Path $Venv "Scripts\python.exe"))) {
        & $pyLauncher -m venv $Venv
    }
}
$py = Join-Path $Venv "Scripts\python.exe"
if (-not (Test-Path $py)) { Fail "venv 创建失败: $Venv" }
& $py -m pip install --upgrade pip -q -i https://pypi.tuna.tsinghua.edu.cn/simple
Write-Host "  安装 agentarts-sdk ..."
& $py -m pip install agentarts-sdk -i https://pypi.org/simple
if ($LASTEXITCODE -ne 0) { Fail "agentarts-sdk 安装失败" }

Step "配置 AK/SK"
$ak = $null
$sk = $null
if ($CredFile -and (Test-Path $CredFile)) {
    $row = Import-Csv -Path $CredFile | Select-Object -First 1
    $ak = ($row.'Access Key Id').Trim()
    $sk = ($row.'Secret Access Key').Trim()
    Write-Host "  从 $CredFile 读取"
}
else {
    $ak = [Environment]::GetEnvironmentVariable("HUAWEICLOUD_SDK_AK", "User")
    $sk = [Environment]::GetEnvironmentVariable("HUAWEICLOUD_SDK_SK", "User")
    if (-not $ak -or -not $sk) {
        Write-Host "  没找到现成凭证，手动输入（只进当前进程，不落盘）"
        $ak = Read-Host "  Access Key Id"
        $sk = Read-Host "  Secret Access Key"
    }
}
if (-not $ak -or -not $sk) { Fail "AK/SK 为空" }
$env:HUAWEICLOUD_SDK_AK = $ak
$env:HUAWEICLOUD_SDK_SK = $sk
Write-Host ("  AK len=" + $ak.Length + "  SK len=" + $sk.Length + "  prefix=" + $ak.Substring(0, 4)) -ForegroundColor Green

Step "agentarts deploy"
Write-Host "  这步会在华为云账号里真实创建资源（SWR 组织/仓库、镜像、runtime）" -ForegroundColor Yellow
Write-Host "  日志同时写 $LogPath" -ForegroundColor Yellow
Set-Location $Work
$agentarts = Join-Path $Venv "Scripts\agentarts.exe"
if (Test-Path 'C:\RNAHarness\_lab_key.txt') {
    $labKey = (Get-Content 'C:\RNAHarness\_lab_key.txt' -Raw).Trim()
    & $agentarts config set-env ROMANCOHORT_API_KEY $labKey 2>&1 | Out-Null
    Write-Host ('  ROMANCOHORT_API_KEY injected (len=' + $labKey.Length + ')') -ForegroundColor Green
}
& $agentarts deploy --tag $Tag 2>&1 | Tee-Object -FilePath $LogPath
$rc = $LASTEXITCODE
Write-Host ""
if ($rc -eq 0) {
    Write-Host "部署命令返回 0" -ForegroundColor Green
    Write-Host '自测：' -ForegroundColor Cyan
    Write-Host '  agentarts invoke ''{"tool":"gene_resolve","params":{"symbol":"TP53"}}''' -ForegroundColor Gray
    Write-Host '  agentarts invoke ''{}''' -ForegroundColor Gray
}
else {
    Write-Host "部署失败，退出码 $rc，完整日志: $LogPath" -ForegroundColor Red
}
"""

lines = [HEAD]
for name, data in BLOBS.items():
    b64 = base64.b64encode(data).decode()
    lines.append("")
    lines.append(f"# ---- {name} ({len(data)} bytes) ----")
    lines.append("$b = [Convert]::FromBase64String(@\"")
    for i in range(0, len(b64), 96):
        lines.append(b64[i:i + 96])
    lines.append("\"@)")
    lines.append(f'[IO.File]::WriteAllBytes((Join-Path $Work "{name}"), $b)')
    lines.append(f'Write-Host "  {name}  $($b.Length) bytes" -ForegroundColor Green')

lines.append(TAIL)

ps1 = "\r\n".join(lines) + "\r\n"
target = out_dir / "install.ps1"
target.write_text(ps1, encoding="utf-8-sig")
print("written:", target, target.stat().st_size, "bytes")
