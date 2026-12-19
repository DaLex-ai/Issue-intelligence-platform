"""Apply precise verification fixes to current project; abort on mismatched code.

Run from repository root: uv run python _verification_repair/apply.py
"""

from __future__ import annotations

import re
import shutil
import sys
import tempfile
from pathlib import Path

ROOT = Path.cwd()
PACKAGE = Path(__file__).resolve().parent


def substitute_one(source: str, old: str, new: str, name: str) -> str:
    if source.count(old) != 1:
        raise ValueError(
            f"{name}: expected exactly one old block, found {source.count(old)}"
        )
    return source.replace(old, new, 1)


def apply() -> None:
    paths = [
        "scripts/verify_runtime.py",
        "tests/test_rabbit_integration.py",
        ".github/workflows/ci.yml",
        "README.md",
    ]
    for rel in paths:
        if not (ROOT / rel).is_file():
            raise RuntimeError(
                f"Missing {rel}. Run from project root of current version."
            )
    updates: dict[str, str] = {}

    # Broker-related metrics can lag immediately after DB reports SUCCEEDED;
    # wait for the last consumer ACK rather than deleting or purging work.
    rel = "scripts/verify_runtime.py"
    source = (ROOT / rel).read_text(encoding="utf-8")
    if "def clean_queue(timeout=90):" not in source:
        pattern = re.compile(r"(?ms)^def clean_queue\(\):\n.*?(?=^def task_post\()")
        old = pattern.search(source)
        if not old or source.count("def clean_queue(") != 1:
            raise ValueError(f"{rel}: unsupported version of clean_queue")
        replacement = '''def clean_queue(timeout=90):
    """Wait for broker ACKs before a disruptive operation; never purge work."""
    deadline = time.monotonic() + timeout
    empty_observations = 0
    while True:
        q = queue_info()
        ready = int(q.get("messages_ready") or 0)
        unacked = int(q.get("messages_unacknowledged") or 0)
        consumers = int(q.get("consumers") or 0)
        if consumers < 1:
            raise RuntimeError(
                "No RabbitMQ consumer available; start worker before testing"
            )
        if ready == 0 and unacked == 0:
            empty_observations += 1
            if empty_observations >= 2:
                return q
        else:
            empty_observations = 0
        if time.monotonic() >= deadline:
            raise RuntimeError(
                "Queue did not drain in time; refusing to disrupt tasks: "
                f"ready={ready}, unacked={unacked}, consumers={consumers}. "
                "Inspect docker compose logs worker and RabbitMQ Management UI."
            )
        time.sleep(0.5)


'''
        source = source[: old.start()] + replacement + source[old.end() :]
    if "    clean_queue(timeout=max(60, queue_limit * 5))" not in source:
        source = substitute_one(
            source,
            "    wait_tasks(accepted, timeout=max(120, queue_limit * 5))\n    return {",
            "    wait_tasks(accepted, timeout=max(120, queue_limit * 5))\n"
            "    clean_queue(timeout=max(60, queue_limit * 5))\n    return {",
            rel,
        )
    # Older installs have no actionable startup diagnostics; retain the behavior
    # from the previously supplied pre-push patch without requiring it to run.
    if "import sys\n" not in source:
        source = substitute_one(source, "import os\n", "import os\nimport sys\n", rel)
    if 'raise RuntimeError("Docker CLI unavailable;' not in source:
        old_docker = """def docker(*args, env=None, timeout=200):
    return subprocess.run(
        ["docker", "compose", *args],
        cwd=ROOT,
        env=env,
        text=True,
        capture_output=True,
        check=True,
        timeout=timeout,
    )
"""
        new_docker = """def docker(*args, env=None, timeout=200):
    try:
        return subprocess.run(
            ["docker", "compose", *args],
            cwd=ROOT,
            env=env,
            text=True,
            capture_output=True,
            check=True,
            timeout=timeout,
        )
    except FileNotFoundError as exc:
        raise RuntimeError("Docker CLI unavailable; start Docker Desktop") from exc
    except subprocess.CalledProcessError as exc:
        details = (exc.stderr or exc.stdout or "no command output").strip()[-1200:]
        raise RuntimeError(
            f"docker compose {' '.join(args)} failed (exit {exc.returncode}): {details}"
        ) from exc
"""
        source = substitute_one(source, old_docker, new_docker, rel)
    if "Cannot connect to {url}" not in source:
        last_line = "        return exc.code, dict(exc.headers), body\n"
        addition = """    except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as exc:
        raise RuntimeError(
            f"Cannot connect to {url}: {exc}. "
            "Check docker compose ps; start services using "
            "docker compose up -d --wait app worker"
        ) from exc
"""
        source = substitute_one(source, last_line, last_line + addition, rel)
    if "worker_count()  # Fail clearly" not in source:
        source = substitute_one(
            source,
            'def safe():\n    status, _, api = request(f"{API}/healthz")',
            "def safe():\n    worker_count()  # Fail clearly if no worker is running.\n"
            '    status, _, api = request(f"{API}/healthz")',
            rel,
        )
    if "RUNTIME VERIFICATION FAILED:" not in source:
        source = substitute_one(
            source,
            'if __name__ == "__main__":\n    main()\n',
            'if __name__ == "__main__":\n'
            "    try:\n        main()\n"
            "    except (RuntimeError, AssertionError, TimeoutError) as exc:\n"
            '        print(f"RUNTIME VERIFICATION FAILED: {exc}", file=sys.stderr)\n'
            "        sys.exit(1)\n",
            rel,
        )
    # Existing package accidentally contains the identical URLError clause twice.
    pattern = re.compile(
        r"(?ms)(    except \(urllib\.error\.URLError, TimeoutError, ConnectionError, OSError\) as exc:\n"
        r"        raise RuntimeError\(\n"
        r'            f"Cannot connect to \{url\}: \{exc\}\. "\n'
        r'            "Check docker compose ps; start services using "\n'
        r'            "docker compose up -d --wait app worker"\n'
        r"        \) from exc\n)\1"
    )
    source = pattern.sub(r"\1", source)
    compile(source, rel, "exec")
    updates[rel] = source

    # Real RabbitMQ tests run by default; direct DockerContainer avoids the
    # deprecated RabbitMqContainer wait decorator used by the third-party package.
    rel = "tests/test_rabbit_integration.py"
    source = (ROOT / rel).read_text(encoding="utf-8")
    if "from testcontainers.core.container import DockerContainer" not in source:
        if "RabbitMqContainer" not in source or "RUN_RABBIT_INTEGRATION" not in source:
            raise ValueError(f"{rel}: unsupported test source")
        source = substitute_one(
            source,
            '"""Opt-in real RabbitMQ tests: RUN_RABBIT_INTEGRATION=1 uv run pytest ..."""',
            '"""Real RabbitMQ/Testcontainers integration tests (Docker required)."""',
            rel,
        )
        source = substitute_one(source, "import os\n", "import asyncio\n", rel)
        source = substitute_one(
            source,
            "from testcontainers.community.rabbitmq import RabbitMqContainer",
            "from testcontainers.core.container import DockerContainer",
            rel,
        )
        source = substitute_one(
            source,
            "pytestmark = pytest.mark.skipif(\n"
            '    os.environ.get("RUN_RABBIT_INTEGRATION") != "1",\n'
            '    reason="Requires Docker: RUN_RABBIT_INTEGRATION=1",\n'
            ")\n",
            "",
            rel,
        )
        if (
            source.count(
                'with RabbitMqContainer("rabbitmq:4.1-management-alpine") as rabbit:'
            )
            != 2
        ):
            raise ValueError("Expected two testcontainers with blocks")
        source = source.replace(
            'with RabbitMqContainer("rabbitmq:4.1-management-alpine") as rabbit:',
            'with DockerContainer("rabbitmq:4.1-management-alpine").with_exposed_ports(5672) as rabbit:',
        )
        if (
            source.count(
                'monkeypatch.setattr(settings, "rabbit_url", rabbit_url(rabbit))'
            )
            != 2
        ):
            raise ValueError("Expected two rabbit url setup statements")
        source = source.replace(
            'monkeypatch.setattr(settings, "rabbit_url", rabbit_url(rabbit))',
            "endpoint = rabbit_url(rabbit)\n"
            "        await wait_for_broker(endpoint)\n"
            '        monkeypatch.setattr(settings, "rabbit_url", endpoint)',
        )
        source = substitute_one(
            source,
            "def rabbit_url(rabbit: RabbitMqContainer) -> str:\n"
            "    params = rabbit.get_connection_params()\n"
            '    return f"amqp://guest:guest@{params.host}:{params.port}/"\n',
            '''def rabbit_url(rabbit: DockerContainer) -> str:
    host = rabbit.get_container_host_ip()
    port = rabbit.get_exposed_port(5672)
    return f"amqp://guest:guest@{host}:{port}/"


async def wait_for_broker(url: str, timeout: float = 90.0) -> None:
    """Wait for an AMQP handshake, not just an open host TCP socket."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    last_error: Exception | None = None
    while loop.time() < deadline:
        try:
            connection = await aio_pika.connect(url, timeout=3)
        except Exception as exc:
            last_error = exc
            await asyncio.sleep(0.5)
        else:
            await connection.close()
            return
    raise TimeoutError("RabbitMQ Testcontainer did not become AMQP-ready") from last_error
''',
            rel,
        )
    compile(source, rel, "exec")
    updates[rel] = source

    # CI excludes docker-dependent tests from the fast matrix by marker, not skip.
    # The dedicated RabbitMQ job runs the same tests, with no manual env flag.
    rel = ".github/workflows/ci.yml"
    source = (ROOT / rel).read_text(encoding="utf-8")
    source = source.replace(
        '        env:\n          RUN_RABBIT_INTEGRATION: "0"\n'
        "        run: uv run pytest --cov=issue_intelligence_platform --cov-report=term-missing",
        '        run: uv run pytest -m "not integration" '
        "--cov=issue_intelligence_platform --cov-report=term-missing",
    )
    source = source.replace(
        '        env:\n          RUN_RABBIT_INTEGRATION: "1"\n'
        "        run: uv run pytest -v tests/test_rabbit_integration.py",
        "        run: uv run pytest -v -m integration",
    )
    if "RUN_RABBIT_INTEGRATION" in source:
        raise ValueError(f"{rel}: unexpected integration flag remains")
    if "rabbit-integration:" not in source:
        source = (
            source.rstrip("\n")
            + """

  rabbit-integration:
    runs-on: ubuntu-latest
    timeout-minutes: 20

    steps:
      - name: Checkout repository
        uses: actions/checkout@v7

      - name: Set up Python
        uses: actions/setup-python@v7
        with:
          python-version-file: ".python-version"

      - name: Set up uv
        uses: astral-sh/setup-uv@v10.1.0
        with:
          version: "0.12.15"
          enable-cache: true

      - name: Install dependencies
        run: uv sync

      - name: Real RabbitMQ integration tests
        run: uv run pytest -v -m integration
"""
        )
    updates[rel] = source

    rel = "README.md"
    source = (ROOT / rel).read_text(encoding="utf-8")
    # Do not remove product information or scientific results.
    source = source.replace(
        "RUN_RABBIT_INTEGRATION=1 uv run pytest -v tests/test_rabbit_integration.py",
        "uv run pytest -v tests/test_rabbit_integration.py",
    )
    source = source.replace(
        '$env:RUN_RABBIT_INTEGRATION = "1"\nuv run pytest -v tests/test_rabbit_integration.py',
        "uv run pytest -v tests/test_rabbit_integration.py",
    )
    source = source.replace(
        '$env:RUN_RABBIT_INTEGRATION = "1"\n'
        "try { uv run pytest -q } finally { Remove-Item Env:\\RUN_RABBIT_INTEGRATION -ErrorAction SilentlyContinue }",
        "uv run pytest -q",
    )
    if "RUN_RABBIT_INTEGRATION" in source:
        raise ValueError("README.md: unknown integration-flag occurrence remains")
    if "Все тесты запускаются одной командой" not in source:
        source = source.replace(
            "Для Testcontainers необходим работающий Docker Engine.",
            "Все тесты запускаются одной командой `uv run pytest -q`, включая интеграционные "
            "с реальным RabbitMQ (нужен работающий Docker Engine). Для быстрых проверок "
            'без Docker: `uv run pytest -q -m "not integration"`. '
            "Для Testcontainers необходим работающий Docker Engine.",
        )
    updates[rel] = source

    # Correct location of hygiene script and regression tests in previous zip.
    prepush = ROOT / "scripts" / "prepush_check.py"
    if not prepush.is_file():
        source_file = ROOT / "prepush_check.py"
        if not source_file.is_file():
            source_file = PACKAGE / "prepush_check.py"
        updates["scripts/prepush_check.py"] = source_file.read_text(encoding="utf-8")
    diag = ROOT / "tests" / "test_runtime_diagnostics.py"
    if not diag.is_file():
        source_file = ROOT / "test_runtime_diagnostics.py"
        if not source_file.is_file():
            source_file = PACKAGE / "test_runtime_diagnostics.py"
        updates["tests/test_runtime_diagnostics.py"] = source_file.read_text(
            encoding="utf-8"
        )

    updates["tests/test_runtime_queue.py"] = (
        PACKAGE / "test_runtime_queue.py"
    ).read_text(encoding="utf-8")

    ignore = ROOT / ".gitignore"
    if ignore.is_file():
        source = ignore.read_text(encoding="utf-8")
        additions = [
            ".vscode/",
            "_pipeline_update/",
            "_final_update/",
            "_verification_repair/",
            "apply_update.py",
            "apply_final.py",
            "prepush_check.py",
            "test_runtime_diagnostics.py",
            "data/perf_*.jsonl",
            "data/issues.jsonl",
            "results/performance/runtime_validation.json",
        ]
        for line in additions:
            if f"\n{line}\n" not in f"\n{source}":
                source += f"\n{line}\n"
        updates[".gitignore"] = source

    # Check all target code before mutating the working tree.
    for rel, value in updates.items():
        if rel.endswith(".py"):
            compile(value, rel, "exec")
    backup = Path(tempfile.mkdtemp(prefix="issue-validation-repair-"))
    changed: list[str] = []
    for rel, content in updates.items():
        path = ROOT / rel
        if path.is_file() and path.read_text(encoding="utf-8") == content:
            continue
        if path.exists():
            dest = backup / rel
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(path, dest)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8", newline="\n")
        changed.append(rel)
    print("VALIDATION REPAIR APPLIED")
    print("Backup:", backup)
    print("Changed:", ", ".join(changed) if changed else "none")


if __name__ == "__main__":
    try:
        apply()
    except Exception as exc:
        print("VALIDATION REPAIR ABORTED:", exc, file=sys.stderr)
        sys.exit(1)
