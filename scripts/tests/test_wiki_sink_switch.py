"""THE WIKI SINK IS A SWITCH (yaadgaar 1546).

`yadgar_dial` logs an ERROR every ~5 s for a host that has never resolved, and an estate
without a `wiki` Service (wiki P8) has none. `sinks.wiki.enabled: false` renders
`SINKS_WIKI_ENABLED=false` and leaves the three dial knobs out, so the binary does not dial.
The default stays `true`, which is today's render.

Run: python3 -m pytest scripts/tests/test_wiki_sink_switch.py -q
"""

from __future__ import annotations

import pytest

from test_numeric_knobs import env, overlay, refused_naming, rendered

DIAL_KNOBS = [
    "SINKS_WIKI_HOST",
    "SINKS_WIKI_PORT",
    "SINKS_WIKI_REQUEST_TIMEOUT_SECONDS",
]


def test_the_default_keeps_the_wiki_sink_on(tmp_path):
    rendered_env = env(rendered({}, tmp_path))
    assert rendered_env["SINKS_WIKI_ENABLED"] == "true"
    for name in DIAL_KNOBS:
        assert name in rendered_env


def test_disabled_renders_the_switch_and_no_dial_knobs(tmp_path):
    rendered_env = env(rendered(overlay("sinks.wiki.enabled", False), tmp_path))
    assert rendered_env["SINKS_WIKI_ENABLED"] == "false"
    for name in DIAL_KNOBS:
        assert name not in rendered_env
    assert rendered_env["SINKS_MEMORY_HOST"]


@pytest.mark.parametrize("value", ["false", "yes", 1])
def test_only_a_boolean_is_accepted(value, tmp_path):
    refused_naming(overlay("sinks.wiki.enabled", value), "sinks.wiki.enabled", tmp_path)
