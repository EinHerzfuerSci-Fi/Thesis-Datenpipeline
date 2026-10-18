import pytest

from pipeline.common.mqtt_auth import MqttUsersError, users_from_env

SERVICES = {
    "MQTT_INGESTOR_PASSWORD": "ingestor-pw",
    "MQTT_LAPTOP_PASSWORD": "laptop-pw",
    "MQTT_CMD_BRIDGE_PASSWORD": "bridge-pw",
    "MQTT_HEALTHCHECK_PASSWORD": "health-pw",
}


def test_dienste_und_picos():
    users = users_from_env(
        SERVICES | {"MQTT_PICO_E6614103E7A1B2C3": "pico-pw", "ANDERES": "x"}
    )
    assert users == {
        "ingestor": "ingestor-pw",
        "laptop": "laptop-pw",
        "cmd-bridge": "bridge-pw",
        "healthcheck": "health-pw",
        "e6614103e7a1b2c3": "pico-pw",
    }


def test_ohne_picos_erlaubt():
    assert set(users_from_env(SERVICES)) == {
        "ingestor",
        "laptop",
        "cmd-bridge",
        "healthcheck",
    }


@pytest.mark.parametrize(
    ("env", "fehler"),
    [
        ({"MQTT_LAPTOP_PASSWORD": "laptop-pw"}, "MQTT_INGESTOR_PASSWORD fehlt"),
        (SERVICES | {"MQTT_PICO_XYZ": "pico-pw"}, "16 Hex-Zeichen"),
        (SERVICES | {"MQTT_PICO_E6614103E7A1B2C3": "kurz"}, "mindestens 6 Zeichen"),
        (SERVICES | {"MQTT_LAPTOP_PASSWORD": "zwei\nzeilen"}, "Zeilenumbrüche"),
    ],
)
def test_fehler_nennen_namen_nicht_werte(env, fehler):
    with pytest.raises(MqttUsersError) as caught:
        users_from_env(env)
    assert fehler in str(caught.value)
    assert "pico-pw" not in str(caught.value)
    assert "laptop-pw" not in str(caught.value)
