"""Language partitioning and the Vary transition scenario."""
from __future__ import annotations

import time

import httpx
import pytest

from .conftest import configure_origin, origin_hits, proxy_url

pytestmark = pytest.mark.usefixtures("proxy")


def test_languages_are_separate_cache_partitions(origin, proxy) -> None:
    en = b"hello in english" * 500
    fr = b"bonjour en francais" * 500
    configure_origin(origin, "/greet", etag='"en"', body=en, lang="en")
    configure_origin(origin, "/greet", etag='"fr"', body=fr, lang="fr")
    url = proxy_url(proxy, "/greet")

    r_en = httpx.get(url, headers={"Accept-Language": "en-US,en;q=0.9"},
                     timeout=15)
    r_fr = httpx.get(url, headers={"Accept-Language": "fr-FR,fr;q=0.9"},
                     timeout=15)
    assert r_en.content == en
    assert r_fr.content == fr

    # Repeated hits must stay inside their own partition.
    r_en2 = httpx.get(url, headers={"Accept-Language": "en-GB"}, timeout=15)
    r_fr2 = httpx.get(url, headers={"Accept-Language": "fr"}, timeout=15)
    assert r_en2.content == en
    assert r_en2.headers["X-Cache"] == "HIT"
    assert r_fr2.content == fr
    assert r_fr2.headers["X-Cache"] == "HIT"

    # One origin request per language only.
    assert origin_hits(origin, "/greet") == 2


def test_in_flight_language_responses_never_merge_on_vary_switch(
    origin, proxy
) -> None:
    """While per-language downloads are streaming, the origin switches the
    resource to a language-independent representation. The in-flight bodies
    must remain separate objects and never become one mixed response."""
    en_body = b"EN" * 100_000
    fr_body = b"FR" * 100_000
    configure_origin(
        origin,
        "/switch",
        etag='"en"',
        body=en_body,
        lang="en",
        chunk_pause=0.05,
    )
    configure_origin(
        origin,
        "/switch",
        etag='"fr"',
        body=fr_body,
        lang="fr",
        chunk_pause=0.05,
    )
    url = proxy_url(proxy, "/switch")

    import threading

    out: dict[str, httpx.Response | Exception] = {}

    def get(lang: str) -> None:
        try:
            out[lang] = httpx.get(
                url,
                headers={"Accept-Language": lang},
                timeout=30,
            )
        except Exception as exc:  # noqa: BLE001
            out[lang] = exc

    t_en = threading.Thread(target=get, args=("en",))
    t_fr = threading.Thread(target=get, args=("fr",))
    t_en.start()
    time.sleep(0.2)
    t_fr.start()

    # While both downloads are in flight, the origin flips the resource to
    # a single global representation without the language Vary.
    time.sleep(0.3)
    global_body = b"GLOBAL" * 50_000
    configure_origin(
        origin,
        "/switch",
        etag='"global"',
        body=global_body,
        lang="*",
        vary_on_language=False,
    )

    t_en.join(timeout=35)
    t_fr.join(timeout=35)

    en_resp = out["en"]
    fr_resp = out["fr"]
    assert isinstance(en_resp, httpx.Response)
    assert isinstance(fr_resp, httpx.Response)

    # The two in-flight responses stay pure: no cross-language byte mixing.
    assert en_resp.content == en_body
    assert b"FR" not in en_resp.content
    assert fr_resp.content == fr_body
    assert b"EN" not in fr_resp.content

    # Subsequent requests use the global, language-independent object.
    r = httpx.get(
        url, headers={"Accept-Language": "de"}, timeout=15
    )
    assert r.status_code == 200
    assert r.content == global_body
    assert "Vary" not in r.headers or r.headers.get("Vary") != "Accept-Language"


def test_accept_language_normalization(origin, proxy) -> None:
    body = b"partition-check"
    configure_origin(origin, "/norm", etag='"n1"', body=body, lang="en")
    url = proxy_url(proxy, "/norm")
    r1 = httpx.get(url, headers={"Accept-Language": "en-US;q=0.8,en;q=0.5"},
                   timeout=10)
    r2 = httpx.get(url, headers={"Accept-Language": "en-GB"}, timeout=10)
    assert r1.content == body and r2.content == body
    assert r2.headers["X-Cache"] == "HIT"
    assert origin_hits(origin, "/norm") == 1
