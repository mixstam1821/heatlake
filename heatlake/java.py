"""Find a Java that Spark 3.5 can run on. It does not start on Java 24 or newer."""

import os
import re
from pathlib import Path

WORKING = (17, 21)  # in order of preference
FOLDERS = ("/usr/lib/jvm/*", "/opt/java", "/Library/Java/JavaVirtualMachines/*/Contents/Home")


def version(home: Path) -> int | None:
    """Major version, read from the `release` file that every Java installation has."""
    try:
        text = (home / "release").read_text()
    except OSError:
        return None
    match = re.search(r'JAVA_VERSION="(\d+)', text)
    return int(match.group(1)) if match and (home / "bin/java").exists() else None


def find_java(folders: tuple[str, ...] = FOLDERS) -> str:
    """JAVA_HOME if it is usable, otherwise the best installed Java."""
    current = os.environ.get("JAVA_HOME")
    if current and version(Path(current)) in WORKING:
        return current
    installed = {
        version(home): str(home)
        for pattern in folders
        for home in sorted(Path("/").glob(pattern.lstrip("/")))
    }
    for wanted in WORKING:
        if wanted in installed:
            return installed[wanted]
    found = sorted(v for v in installed if v) or "none"
    raise SystemExit(
        f"heatlake needs Java 17 or 21. Installed: {found}.\n"
        "On Ubuntu:  sudo apt install openjdk-17-jre-headless"
    )
