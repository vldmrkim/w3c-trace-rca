import pytest

from rcaeval_v6_agent_multimodal import map_service

CANDIDATES = ["frontend", "cart", "cartservice", "checkoutservice", "frontend-external"]


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("frontend", "frontend"),
        ("frontendservice", "frontend"),
        ("frontend-external", "frontend-external"),
        ("cartservice-proxy", "cartservice"),
        ("namespace/checkoutservice", "checkoutservice"),
        ("unknown-service", None),
        ("", None),
        (None, None),
    ],
)
def test_map_service(raw, expected):
    assert map_service(raw, CANDIDATES) == expected
