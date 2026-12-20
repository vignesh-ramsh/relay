"""A whitelisted function with an arc.codec.Struct payload parameter gets every incoming value inside that Struct;
only the injected names (identity, request, headers, ...) are passed beside it. Any other parameter could never
receive its value, so registering one is refused instead of silently dropping what the caller sent."""

from types import SimpleNamespace

import arc
import pytest


class Order(arc.codec.Struct):
    order_id: str
    qty: int


def _relay():
    from relay import RelayProvider

    kernel = SimpleNamespace(
        get=lambda name: None, has=lambda name: False, current_plugin=lambda: "t", advise=lambda message: None
    )
    return RelayProvider(kernel)


def test_struct_plus_a_plain_parameter_is_refused():
    relay = _relay()

    async def update_order(payload: Order, note: str = "") -> dict:
        return {}

    with pytest.raises(RuntimeError, match="'note'"):
        relay.whitelist(methods=["POST"])(update_order)


def test_struct_plus_an_untyped_parameter_is_refused():
    relay = _relay()

    async def update_order(payload: Order, extra) -> dict:
        return {}

    with pytest.raises(RuntimeError, match="'extra'"):
        relay.whitelist(methods=["POST"])(update_order)


def test_struct_with_injected_parameters_is_fine():
    relay = _relay()

    async def update_order(payload: Order, identity=None, request_id=None, headers=None) -> dict:
        return {}

    relay.whitelist(methods=["POST"], path="/orders/{order_id}")(update_order)
    assert [w.name for w in relay.whitelisted()] == ["t.update_order"]


def test_plain_parameters_without_a_struct_are_unchanged():
    relay = _relay()

    async def find(order_id: str, qty: int = 1, identity=None) -> dict:
        return {}

    relay.whitelist(methods=["GET"])(find)


def test_two_structs_are_still_refused():
    relay = _relay()

    async def both(a: Order, b: Order) -> dict:
        return {}

    with pytest.raises(RuntimeError, match="more than one"):
        relay.whitelist(methods=["POST"])(both)
