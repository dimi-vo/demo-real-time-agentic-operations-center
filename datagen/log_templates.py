"""web-gateway's log lines (D-102): what its `web_gateway_logs` records say.

A line reads like a raw log line, its level in the text:

    INFO GET /search 200 41ms
    ERROR GET /cart 500 NullPointerException: Cannot invoke "Cart.items()" because "cart" is null at CartHandler.java:88

An INFO line is a request served, always 2xx or 3xx, with its route and latency. An ERROR line is
a request that failed with an exception in the gateway's own code (Java, like the class names),
one of a handful of templates that vary the route, the exception, the class and the line. None
of them hints at the network: a network fault loses its requests before they reach the gateway,
so it writes no ERROR line at all (`datagen/simulation.py` decides which kind each line is).

Every draw comes from the rng passed in, the logs' own (D-102), in a fixed order per line.
"""

from __future__ import annotations

import random
from dataclasses import dataclass

from datagen.distributions import latency_ms
from datagen.engine import DEPLOY_CLOCK_SERVICE
from datagen.services import METRIC_SERVICES_BY_NAME


@dataclass(frozen=True)
class Route:
    """A request web-gateway serves: an INFO line."""

    method: str
    path: str
    status: int  # 2xx or 3xx


@dataclass(frozen=True)
class Crash:
    """A bug in the gateway's code: an ERROR line, always a 500."""

    method: str
    path: str
    exception: str
    message: str
    source: str  # the file and line the exception was thrown at
    line: int


ROUTES: tuple[Route, ...] = (
    Route("GET", "/", 200),
    Route("GET", "/search", 200),
    Route("GET", "/products", 200),
    Route("GET", "/product/details", 200),
    Route("GET", "/cart", 200),
    Route("POST", "/cart/items", 201),
    Route("POST", "/login", 302),
    Route("GET", "/static/app.js", 304),
)

CRASHES: tuple[Crash, ...] = (
    Crash("GET", "/cart", "NullPointerException", 'Cannot invoke "Cart.items()" because "cart" is null',
          "CartHandler.java", 88),
    Crash("POST", "/cart/items", "NumberFormatException", 'For input string: "2.0"', "QuantityParser.java", 31),
    Crash("GET", "/search", "ArrayIndexOutOfBoundsException", "Index 10 out of bounds for length 10",
          "SearchResultPager.java", 57),
    Crash("GET", "/products", "ClassCastException",
          "class java.lang.String cannot be cast to class java.lang.Integer", "ProductListMapper.java", 203),
    Crash("POST", "/checkout", "IllegalStateException", "Session has no basket after login redirect",
          "CheckoutController.java", 142),
    Crash("GET", "/", "IndexOutOfBoundsException", "Index 0 out of bounds for length 0",
          "RecommendationCarousel.java", 76),
    Crash("POST", "/login", "IllegalArgumentException", 'Unknown locale tag "en_GB "', "LocaleResolver.java", 44),
)  # fmt: skip

# INFO latencies are drawn like the metrics' requests (log-normal around the service's median).
MEDIAN_LATENCY_MS = METRIC_SERVICES_BY_NAME[DEPLOY_CLOCK_SERVICE].median_latency_ms


def info_line(rng: random.Random) -> str:
    """A request served: `INFO GET /search 200 41ms`."""
    route = rng.choice(ROUTES)
    return f"INFO {route.method} {route.path} {route.status} {round(latency_ms(MEDIAN_LATENCY_MS, rng))}ms"


def error_line(rng: random.Random) -> str:
    """A request the gateway's code failed: `ERROR GET /cart 500 NullPointerException: ... at
    CartHandler.java:88`."""
    c = rng.choice(CRASHES)
    return f"ERROR {c.method} {c.path} 500 {c.exception}: {c.message} at {c.source}:{c.line}"


def log_line(rng: random.Random, error_share: float) -> str:
    """One line, ERROR with probability `error_share` (0 outside a bad release), else INFO. It
    draws the level even at 0, so every line starts with the same draw."""
    return error_line(rng) if rng.random() < error_share else info_line(rng)
