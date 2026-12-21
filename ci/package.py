"""Build an inspectable, deterministic source bundle. No runtime directories."""

import hashlib
import re
import subprocess
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "var/ci/AeroFlow.zip"
DIRECTORIES = {
    "src": {".scala", ".properties", ".xml", ".conf"},
    "docs": {".md", ".tsv"},
    "ci": {".py", ".sh", ".txt"},
    "orchestration": {".py"},
    "dashboard": {".py", ".cjs", ".txt", ".woff2", ".svg", ".json", ".html", ".js", ".css"},
    "data-generator": {".py", ".md"},
    "scripts": {".py"},
    "screenshots": {".png"},
    ".github/workflows": {".yml"},
}
EXACT = {
    ".gitignore",
    "LICENSE",
    "CONTRIBUTING.md",
    "README.md",
    "Makefile",
    "build.sbt",
    "docker-compose.yml",
    "project/build.properties",
    "project/repositories",
    "infrastructure/minio/Dockerfile",
    "infrastructure/spark/Dockerfile",
    "scripts/airflow",
    "scripts/cluster",
    "scripts/cluster-benchmark",
    "scripts/jdk17",
    "scripts/sbt",
    "scripts/store",
    "ruff.toml",
    "src/main/resources/META-INF/services/org.glassfish.jersey.internal.spi.AutoDiscoverable",
}
SECRET = re.compile(
    rb"-----BEGIN [A-Z ]*PRIVATE KEY-----|github_pat_[A-Za-z0-9_]{30,}|"
    rb"(?:AKIA|ASIA)[A-Z0-9]{16}|(?:glpat-|ghs_)[a-zA-Z0-9_-]{20,}|"
    rb"(?:^|[\s=])(?:/Users|/home)/[^/\s]+/|[a-zA-Z]:\\Users\\|"
    rb"gh[pousr]_[A-Za-z0-9]{36}|MINIO_ROOT_PASSWORD=[a-f0-9]{48}"
)


def paths():
    # An extracted source archive has no repository metadata.
    if not (ROOT / ".git").exists():
        candidates = {Path(name) for name in EXACT if (ROOT / name).is_file()}
        for folder in DIRECTORIES:
            for file in (ROOT / folder).rglob("*"):
                if file.is_file() and "__pycache__" not in file.parts:
                    candidates.add(file.relative_to(ROOT))
        return sorted(candidates)
    result = subprocess.check_output(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"], cwd=ROOT
    )
    return sorted({Path(name.decode()) for name in result.split(b"\0") if name})


def read(path):
    file = ROOT / path
    if (
        path.is_absolute()
        or ".." in path.parts
        or file.resolve() != file
        or not file.is_file()
        or file.stat().st_size > 2_000_000
    ):
        raise ValueError(f"Unsafe or oversized file: {path}")
    if str(path) not in EXACT and not any(
        path.is_relative_to(folder) and path.suffix in extensions
        for folder, extensions in DIRECTORIES.items()
    ):
        raise ValueError(f"Unexpected source path: {path}")
    content = file.read_bytes()
    if SECRET.search(content):
        raise ValueError(f"Potential credential or home path: {path}")
    return content


def build(destination):
    files = {str(Path("AeroFlow") / path): read(path) for path in paths()}
    if not {"AeroFlow/Makefile", "AeroFlow/.github/workflows/validate.yml"} <= files.keys():
        raise ValueError("Missing build or workflow")
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_suffix(".tmp")
    with ZipFile(temporary, "w") as archive:
        for name, content in files.items():
            info = ZipInfo(name)
            info.external_attr = 0o100644 << 16
            archive.writestr(info, content, compress_type=ZIP_DEFLATED)
    with ZipFile(temporary) as archive:
        if archive.namelist() != list(files) or any(
            archive.read(name) != content for name, content in files.items()
        ):
            raise ValueError("Archive round trip failed")
    temporary.replace(destination)
    digest = hashlib.sha256(destination.read_bytes()).hexdigest()
    destination.with_suffix(".zip.sha256").write_text(f"{digest}  {destination.name}\n")
    print(f"Verified {len(files)} files in {destination.name}, SHA-256 {digest}")


if __name__ == "__main__":
    build(OUT)
