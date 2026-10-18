"""Zeitserver für die Picos: ``infra/chrony`` (docs/adr/0010-zeitserver.md).

Ohne Internet-Abhängigkeit: Die Tests prüfen den Rückfall auf die eigene Uhr (Stratum
10), mit abgeschalteten und mit nicht erreichbaren Quellen, und die Schalter in
``start.sh``. Den Abgleich mit echten Servern belegen die Messungen in ADR 0010.
"""

from collections.abc import Iterator
from typing import Any

import pytest
from containers import build_chrony_image, start_chrony, wait_for_ntp

pytestmark = pytest.mark.integration

HOST = "127.0.0.1"


@pytest.fixture(scope="module", autouse=True)
def chrony_image() -> None:
    build_chrony_image()


@pytest.fixture
def offline() -> Iterator[tuple[Any, int]]:
    container, port = start_chrony("off")
    with container:
        yield container, port


def exec_in(container: Any, command: str) -> tuple[int, str]:
    result = container.get_wrapped_container().exec_run(["sh", "-c", command])
    return result.exit_code, result.output.decode()


def test_answers_without_internet_as_stratum_10(offline) -> None:
    _, port = offline
    answer = wait_for_ntp(HOST, port)
    assert answer.stratum == 10
    assert answer.leap != 3, "Server meldet sich als nicht synchronisiert"
    # Uhr des Hosts, über die Docker-VM: Abweichung im Bereich von Millisekunden.
    assert abs(answer.offset_s) < 1.0


def test_config_without_sources_when_off(offline) -> None:
    container, port = offline
    wait_for_ntp(HOST, port)
    code, conf = exec_in(container, "cat /tmp/chrony.conf")
    assert code == 0
    assert "pool " not in conf
    assert "local stratum 10" in conf


def test_healthcheck_command_succeeds(offline) -> None:
    container, port = offline
    wait_for_ntp(HOST, port)
    code, output = exec_in(container, "chronyc -n tracking")
    assert code == 0, output
    assert "Stratum         : 10" in output


def test_unreachable_sources_fall_back_to_local_clock() -> None:
    # .invalid löst nie auf (RFC 6761): wie ein Netz ohne Internet, aber mit Quellen.
    container, port = start_chrony("a.invalid b.invalid")
    with container:
        answer = wait_for_ntp(HOST, port)
        assert answer.stratum == 10
        code, conf = exec_in(container, "cat /tmp/chrony.conf")
    assert code == 0
    assert "pool a.invalid iburst" in conf
    assert "pool b.invalid iburst" in conf


@pytest.mark.parametrize("value", ["ptbtime1.ptb.de;reboot", "-x", "server$HOME"])
def test_rejects_invalid_upstream(value: str) -> None:
    container, _ = start_chrony(value)
    with container:
        wrapped = container.get_wrapped_container()
        status = wrapped.wait(timeout=30)
        logs = wrapped.logs().decode()
    assert status["StatusCode"] == 1
    assert "ungültiger Eintrag" in logs
