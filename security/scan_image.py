"""Scan a local Docker image without granting the scanner access to the Docker socket."""

import argparse
import gzip
import json
import subprocess
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory

TRIVY = "aquasec/trivy@sha256:05d0126976bdedcd0782a0336f77832dbea1c81b9cc5e4b3a5ea5d2ec863aca7"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("image")
    parser.add_argument("report", type=Path, help="Path to compressed JSON report")
    parser.add_argument("--fail-on-fixable", action="store_true")
    args = parser.parse_args()
    with TemporaryDirectory(prefix="iip-scan-") as directory:
        root = Path(directory)
        subprocess.run(
            ["docker", "image", "save", "-o", str(root / "image.tar"), args.image],
            check=True,
        )
        subprocess.run(
            [
                "docker",
                "run",
                "--rm",
                "-v",
                f"{root}:/scan",
                "-v",
                "iip-next-trivy-cache:/root/.cache/",
                TRIVY,
                "image",
                "--input",
                "/scan/image.tar",
                "--db-repository",
                "public.ecr.aws/aquasecurity/trivy-db:2",
                "--skip-java-db-update",
                "--skip-version-check",
                "--timeout",
                "20m",
                "--offline-scan",
                "--scanners",
                "vuln",
                "--severity",
                "HIGH,CRITICAL",
                "--format",
                "json",
                "--output",
                "/scan/report.json",
                "--no-progress",
            ],
            check=True,
        )
        payload = (root / "report.json").read_bytes()
        report = json.loads(payload)
        findings = [
            v
            for result in report.get("Results", [])
            for v in result.get("Vulnerabilities") or []
        ]
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_bytes(gzip.compress(payload))
        print(
            json.dumps(
                {
                    "image": args.image,
                    "findings": dict(Counter(v["Severity"] for v in findings)),
                    "fixable": sum(bool(v.get("FixedVersion")) for v in findings),
                }
            )
        )
        if args.fail_on_fixable and any(v.get("FixedVersion") for v in findings):
            return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
