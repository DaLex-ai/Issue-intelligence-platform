"""Verify TLS and least-privilege roles against isolated QA containers."""

import asyncio
import json
import ssl
from pathlib import Path

import aio_pika
import asyncpg

ROOT = Path(__file__).with_name("local")


def env():
    return dict(
        line.split("=", 1)
        for line in (ROOT / "secure.env").read_text().splitlines()
        if "=" in line
    )


async def must_fail(awaitable, label):
    try:
        result = await awaitable
    except Exception as exc:
        return {"check": label, "passed": True, "error_type": type(exc).__name__}
    if hasattr(result, "close"):
        await result.close()
    raise AssertionError(f"Unexpected operation success: {label}")


async def main():
    conf = env()
    context = ssl.create_default_context(cafile=str(ROOT / "ca.pem"))
    db = {
        "host": "localhost",
        "port": 15432,
        "database": conf["POSTGRES_DB"],
        "timeout": 4,
    }
    owner = await asyncpg.connect(
        **db,
        user=conf["POSTGRES_USER"],
        password=conf["POSTGRES_PASSWORD"],
        ssl=context,
    )
    rows = []
    try:
        assert await owner.fetchval(
            "SELECT ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid()"
        )
        rows.append({"check": "Postgres verified TLS", "passed": True})
        rows.append(
            await must_fail(
                asyncpg.connect(
                    **db,
                    user=conf["POSTGRES_USER"],
                    password=conf["POSTGRES_PASSWORD"],
                    ssl=False,
                ),
                "Postgres refuses plaintext",
            )
        )
        await owner.execute(
            "CREATE TABLE IF NOT EXISTS iip_security_probe (id integer primary key)"
        )
        api = await asyncpg.connect(
            **db, user="iip_api", password=conf["DB_API_PASSWORD"], ssl=context
        )
        worker = await asyncpg.connect(
            **db, user="iip_worker", password=conf["DB_WORKER_PASSWORD"], ssl=context
        )
        try:
            await api.execute(
                "INSERT INTO iip_security_probe VALUES (1) ON CONFLICT DO NOTHING"
            )
            assert await worker.fetchval("SELECT id FROM iip_security_probe") == 1
            rows.append(
                await must_fail(
                    worker.execute("INSERT INTO iip_security_probe VALUES (2)"),
                    "worker cannot insert tasks",
                )
            )
            rows.append(
                await must_fail(
                    api.execute("CREATE TABLE forbidden_probe (id int)"),
                    "API cannot execute DDL",
                )
            )
        finally:
            await api.close()
            await worker.close()
            await owner.execute("DROP TABLE iip_security_probe")
    finally:
        await owner.close()
    kwargs = {
        "host": "localhost",
        "port": 15671,
        "virtualhost": "iip",
        "ssl": True,
        "ssl_context": context,
        "timeout": 5,
    }
    publisher = await aio_pika.connect(
        **kwargs, login="iip_publisher", password=conf["RABBIT_PUBLISHER_PASSWORD"]
    )
    worker = await aio_pika.connect(
        **kwargs, login="iip_worker", password=conf["RABBIT_WORKER_PASSWORD"]
    )
    try:
        pub = await publisher.channel()
        sub = await worker.channel()
        await pub.default_exchange.publish(
            aio_pika.Message(b"security-probe"),
            routing_key="issue.inference.tasks",
            mandatory=True,
        )
        queue = await sub.get_queue("issue.inference.tasks", ensure=False)
        msg = await queue.get(timeout=5)
        assert msg and msg.body == b"security-probe"
        await msg.ack()
        rows.append(
            {"check": "AMQPS publisher/worker roles communicate", "passed": True}
        )
        restricted = await publisher.channel()
        queue = await restricted.get_queue("issue.inference.tasks", ensure=False)
        rows.append(
            await must_fail(queue.get(timeout=3), "publisher cannot consume tasks")
        )
        restricted = await worker.channel()
        rows.append(
            await must_fail(
                restricted.default_exchange.publish(
                    aio_pika.Message(b"forbidden"), routing_key="issue.inference.tasks"
                ),
                "worker cannot publish tasks",
            )
        )
        rows.append(
            await must_fail(
                aio_pika.connect(
                    host="localhost",
                    port=15671,
                    login="iip_publisher",
                    password=conf["RABBIT_PUBLISHER_PASSWORD"],
                    virtualhost="iip",
                    ssl=False,
                    timeout=3,
                ),
                "broker refuses plaintext",
            )
        )
    finally:
        await publisher.close()
        await worker.close()
    print(json.dumps(rows, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
