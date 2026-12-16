import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from notebook_loader import load_definitions

nb = load_definitions("01_ingest_air4thai")


def test_validate_returns_station_count():
    payload = json.dumps({"stations": [{"stationID": "02t"}, {"stationID": "03t"}]})
    assert nb["validate"](payload) == 2


@pytest.mark.parametrize("payload", ['{"stations": []}', '{"other": 1}'])
def test_validate_rejects_missing_or_empty_stations(payload):
    with pytest.raises(ValueError):
        nb["validate"](payload)


def test_validate_rejects_broken_json():
    with pytest.raises(ValueError):  # json.JSONDecodeError is a ValueError
        nb["validate"]("<html>maintenance</html>")


def test_save_raw_writes_partitioned_file_in_thai_time(tmp_path):
    ns = load_definitions("01_ingest_air4thai", LANDING_DIR=str(tmp_path))
    now = datetime(2026, 11, 23, 14, 15, 0, tzinfo=timezone(timedelta(hours=7)))
    path = Path(ns["save_raw"]('{"stations": [1]}', now))
    assert path.parent.name == "ingest_date=2026-11-23"
    assert path.name == "air4thai_20261123_141500.json"
    assert path.read_text(encoding="utf-8") == '{"stations": [1]}'


def test_intermediate_fingerprints_are_sha256():
    for url, fp in nb["INTERMEDIATES"].items():
        assert url.startswith("http://") and url.endswith(".lencr.org/")
        assert len(fp) == 64 and all(c in "0123456789abcdef" for c in fp)


def test_paths_follow_the_catalog_job_parameter():
    # The loader's fake dbutils returns "air_quality_test" for the catalog widget.
    assert nb["CATALOG"] == "air_quality_test"
    assert nb["LANDING_DIR"] == "/Volumes/air_quality_test/raw/landing/air4thai"


def test_all_lets_encrypt_rsa_intermediates_are_trusted():
    # Let's Encrypt picks YR1, YR2 or YR3 at random on each renewal, so any of them
    # can sign the next Air4Thai certificate. Missing one = ingest fails until fixed.
    hosts = {url.split("//")[1].split(".")[0] for url in nb["INTERMEDIATES"]}
    assert {"yr1", "yr2", "yr3", "yr"} <= hosts


def test_setup_and_ingest_pin_the_same_intermediates():
    setup = load_definitions("00_setup")
    assert setup["INTERMEDIATES"] == nb["INTERMEDIATES"]


class _Resp:
    def __init__(self, content=b"", exc=None):
        self.content, self._exc = content, exc

    def raise_for_status(self):
        if self._exc:
            raise self._exc


def _ns_with_fake_get(responses):
    import hashlib
    import requests

    ns = load_definitions("01_ingest_air4thai")
    calls = iter(responses)

    def fake_get(url, timeout):
        r = next(calls)
        if isinstance(r, Exception):
            raise r
        return r

    ns["requests"] = type("R", (), {"get": staticmethod(fake_get),
                                    "RequestException": requests.RequestException})
    ns["time"] = type("T", (), {"sleep": staticmethod(lambda s: None)})
    return ns, hashlib


def test_download_cert_retries_transient_network_errors():
    import requests

    der = b"\x30\x03\x02\x01\x01"
    ns, hashlib = _ns_with_fake_get([requests.ConnectionError("dns"), _Resp(der)])
    pem = ns["download_cert"]("http://yr2.i.lencr.org/", hashlib.sha256(der).hexdigest())
    assert pem.startswith("-----BEGIN CERTIFICATE-----")


def test_download_cert_rejects_wrong_fingerprint():
    ns, _ = _ns_with_fake_get([_Resp(b"tampered")])
    with pytest.raises(ValueError):
        ns["download_cert"]("http://yr2.i.lencr.org/", "0" * 64)
