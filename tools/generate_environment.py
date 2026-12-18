"""Generate the runtime and documentation environments from requirements.txt."""
import re
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
PYPI_ONLY = {"aredis", "asgi-ratelimit", "crc"}


def generate(directory, environment):
    conda, pip = [], []
    for line in (directory / "requirements.txt").read_text().splitlines():
        requirement = line.partition("#")[0].strip()
        if not requirement:
            continue
        # Only translate plain requirements with bounds shared by pip and Conda.
        spec = requirement.lower().replace("uvicorn[standard]", "uvicorn-standard")
        match = re.fullmatch(r"([\w.-]+)(?:[<>=!][<>=!\w.,]*)?", spec)
        if not match:
            raise ValueError(f"Check the Conda equivalent of {requirement!r}")
        if match[1] in PYPI_ONLY:
            pip.append(requirement)
        else:
            conda.append(spec)

    lines = [
        "# Generated from requirements.txt by python tools/generate_environment.py",
        f"name: {environment}",
        "channels:",
        "  - conda-forge",
        "  - nodefaults",
        "dependencies:",
        "  - python=3.12",
    ]
    if pip or directory == ROOT:
        lines.append("  - pip")
    lines.extend(f"  - {spec}" for spec in conda)
    if pip:
        lines.append("  - pip:")
        lines.extend(f"      - {spec}" for spec in pip)
    (directory / "environment.yml").write_text("\n".join(lines) + "\n")


if __name__ == "__main__":
    generate(ROOT, "forge-dev")
    generate(ROOT / "docs", "forge-docs")
