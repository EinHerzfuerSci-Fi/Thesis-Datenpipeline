"""Verbindungen zu den Datenbanken: Adresse aus ``network``, Zugangsdaten aus ``db``."""

import logging
from typing import Any

import psycopg
from pydantic import SecretStr

from pipeline.common.config.db import DbSettings, Target
from pipeline.common.config.network import NetworkSettings
from pipeline.common.log import Outage
from pipeline.common.metrics import DB_CONNECTED, DB_OUTAGES


def connect(
    network: NetworkSettings,
    db: DbSettings,
    *,
    user: str | None = None,
    password: SecretStr | None = None,
    **kwargs: Any,
) -> psycopg.Connection:
    """Mit der Rolle aus ``db`` verbinden; ``user``/``password`` ersetzen sie.

    Weitere Argumente gehen an ``psycopg.connect`` (z. B. ``autocommit=True``).
    """
    host, port = network.db_address(db.target)
    return psycopg.connect(
        host=host,
        port=port,
        dbname=db.name,
        user=user if user is not None else db.user,
        password=(password if password is not None else db.password).get_secret_value(),
        **kwargs,
    )


class DbOutage(Outage):
    """``Outage`` für eine Datenbank, setzt zusätzlich ``pipeline_db_connected`` und zählt
    ``pipeline_db_outages_total``.

    ``recovered()`` nach jeder gelungenen Verbindung aufrufen, auch der ersten: Es setzt
    den Gauge auf 1 und loggt nur, wenn vorher ein Ausfall lief.
    """

    def __init__(self, logger: logging.Logger, target: Target, **kwargs: Any) -> None:
        super().__init__(logger, f"{target.value}_db", **kwargs)
        self._target = target

    def failed(self, exc: BaseException) -> None:
        if not self.active:
            DB_OUTAGES.labels(database=self._target.value).inc()
        DB_CONNECTED.labels(database=self._target.value).set(0)
        super().failed(exc)

    def recovered(self) -> None:
        DB_CONNECTED.labels(database=self._target.value).set(1)
        super().recovered()
