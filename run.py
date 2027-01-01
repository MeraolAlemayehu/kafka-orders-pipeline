"""Single-command launcher for the Kafka Orders Pipeline and Web Dashboard.

If Kafka is reachable on ``KAFKA_BOOTSTRAP_SERVERS``, this script ensures all
topics exist and launches the pipeline services alongside ``dashboard_server.py``
in one terminal. If Kafka is offline, it launches ``dashboard_server.py`` alone
in Local Simulation Mode so the UI works immediately without Docker.
"""

from pathlib import Path
import signal
import socket
import subprocess
import sys
import time

from config import (
    BOOTSTRAP_SERVERS,
    DASHBOARD_HOST,
    DASHBOARD_PORT,
    configure_logging,
)

ROOT_DIR = Path(__file__).resolve().parent
PIPELINE_SERVICES = (
    "validator.py",
    "payment_service.py",
    "inventory_service.py",
    "risk_service.py",
)


def _is_kafka_reachable(bootstrap_servers: str, timeout: float = 1.5) -> bool:
    first_host = bootstrap_servers.split(",", 1)[0].strip()
    if ":" in first_host:
        host, port_str = first_host.rsplit(":", 1)
        port = int(port_str)
    else:
        host, port = first_host, 9092
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def main() -> None:
    logger = configure_logging("launcher")
    python_exe = sys.executable
    processes: list[subprocess.Popen[bytes]] = []
    stopping = False

    def _shutdown(*_args: object) -> None:
        nonlocal stopping
        if stopping:
            return
        stopping = True
        logger.info("Stopping all services...")
        for proc in processes:
            if proc.poll() is None:
                proc.terminate()
        deadline = time.monotonic() + 5.0
        for proc in processes:
            remaining = max(0.1, deadline - time.monotonic())
            try:
                proc.wait(timeout=remaining)
            except subprocess.TimeoutExpired:
                proc.kill()

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    if _is_kafka_reachable(BOOTSTRAP_SERVERS):
        logger.info("Kafka detected at %s — setting up topics...", BOOTSTRAP_SERVERS)
        subprocess.run([python_exe, str(ROOT_DIR / "setup_topics.py")], check=True)
        for script in PIPELINE_SERVICES:
            logger.info("Starting %s", script)
            processes.append(subprocess.Popen([python_exe, str(ROOT_DIR / script)]))
    else:
        logger.info(
            "Kafka not detected at %s — starting dashboard in Local Simulation Mode",
            BOOTSTRAP_SERVERS,
        )

    logger.info("Starting dashboard at http://%s:%d", DASHBOARD_HOST, DASHBOARD_PORT)
    processes.append(subprocess.Popen([python_exe, str(ROOT_DIR / "dashboard_server.py")]))

    try:
        while not stopping:
            for proc in processes:
                if proc.poll() is not None:
                    logger.warning("A child process exited (code=%s); shutting down.", proc.returncode)
                    _shutdown()
                    return
            time.sleep(0.5)
    finally:
        _shutdown()


if __name__ == "__main__":
    main()
