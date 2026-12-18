from ipaddress import ip_address

from starlette.requests import Request

from forge.vis.access import AccessUser
from forge.vis.access.address import AccessController, AccessLayer
from forge.vis.mode.assemble import default_mode


def _request(station, mode):
    rule = AccessController({"ip": "127.0.0.1", "station": station, "mode": mode})
    user = AccessUser([AccessLayer(rule, ip_address("127.0.0.1"))])
    return Request({"type": "http", "user": user})


def test_demo_default():
    request = _request("nil", "example-*")
    assert default_mode(request, "nil").mode_name == "example-basic"


def test_demo_default_respects_mode_permissions():
    request = _request("nil", "example-editing")
    assert default_mode(request, "nil").mode_name == "example-editing"
    assert default_mode(_request("nil", "unavailable"), "nil") is None


def test_regular_modes_take_priority():
    assert default_mode(_request("nil", "*"), "nil").mode_name == "aerosol-raw"
    assert default_mode(_request("bnd", "example-*"), "bnd") is None
