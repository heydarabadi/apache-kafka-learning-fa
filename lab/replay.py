"""Demonstrate independent replay on one ephemeral Kafka broker. Requires Docker."""
import subprocess
import time
import uuid

IMAGE = "apache/kafka:4.1.1"
CLI = "/opt/kafka/bin/"
BOOTSTRAP = ["--bootstrap-server", "localhost:9092"]
EVENTS = ["order-27:created", "order-27:paid", "order-30:created"]


def docker(*args, input_text=None, timeout=90):
    result = subprocess.run(
        ["docker", *args], input=input_text, capture_output=True,
        text=True, timeout=timeout, encoding="utf-8", errors="replace"
    )
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or result.stdout.strip())
    return result.stdout.strip()


def run():
    name = "kafka-reading-" + uuid.uuid4().hex[:12]
    topic = "order-events"

    def cli(program, *options, input_text=None):
        return docker("exec", "-i", name, CLI + program + ".sh",
                      *BOOTSTRAP, *options, input_text=input_text, timeout=35)

    try:
        docker("image", "inspect", IMAGE)
    except RuntimeError:
        docker("pull", IMAGE, timeout=600)
    docker("run", "-d", "--rm", "--name", name, IMAGE)
    try:
        deadline = time.monotonic() + 120
        while True:
            try:
                cli("kafka-topics", "--list")
                break
            except (RuntimeError, subprocess.TimeoutExpired) as exc:
                if time.monotonic() >= deadline:
                    raise RuntimeError("Broker did not become ready") from exc
                time.sleep(2)

        cli("kafka-topics", "--create", "--topic", topic, "--partitions", "1",
            "--replication-factor", "1")
        cli("kafka-console-producer", "--topic", topic, "--property",
            "parse.key=true", "--property", "key.separator=:",
            input_text="\n".join(EVENTS) + "\n")

        end = cli("kafka-get-offsets", "--topic", topic, "--time", "latest")
        if end != f"{topic}:0:{len(EVENTS)}":
            raise RuntimeError(f"Unexpected end offset: {end}")
        for group in ["billing", "analytics"]:
            lines = cli("kafka-console-consumer", "--topic", topic, "--group", group,
                        "--from-beginning", "--max-messages", str(len(EVENTS)),
                        "--timeout-ms", "12000", "--property", "print.key=true",
                        "--property", "key.separator=:").splitlines()
            if lines != EVENTS:
                raise RuntimeError(f"{group} read {lines!r}")
            print(f"{group}: {', '.join(lines)}")
        print(f"PASS: two independent groups, three records each; end offset {end}")
    finally:
        docker("stop", "--time", "10", name)


if __name__ == "__main__":
    run()
