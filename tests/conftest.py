"""Pytest configuration: pin JAVA_HOME to Java 17 for PySpark when available."""

import os
from pathlib import Path

_JAVA17_CANDIDATES = [
    Path("/usr/lib/jvm/java-17-openjdk-amd64"),
    Path("/usr/lib/jvm/java-17-openjdk"),
    Path("/usr/lib/jvm/temurin-17-jdk-amd64"),
]


def _pin_java17() -> None:
    current = os.environ.get("JAVA_HOME", "")
    if "17" in current:
        return
    for candidate in _JAVA17_CANDIDATES:
        if candidate.exists():
            os.environ["JAVA_HOME"] = str(candidate)
            return


_pin_java17()
