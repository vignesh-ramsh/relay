"""arc.relay.context() and arc.relay.request(): who is asking and through which request, from any code the request
reaches. Web cases send a real request through Gateway into a whitelisted function that reads them in a helper."""

import asyncio
from types import SimpleNamespace

import pytest
from arc.settings import set_process_actor
from gateway import GatewayProvider
from relay import RelayProvider
from relay.shapes import CallContext, RelayError, RequestHeaders

CLI = "cli:vignesh@build-01"
SENT = {
    "referer": "https://app.test/leaves",
    "user-agent": "Firefox",
    "sec-ch-ua": '"Chromium"',
    "sec-ch-ua-platform": '"Linux"',
    "cookie": "arc_session=SECRET",
    "authorization": "Bearer SECRET",
    "arc-api-key": "ak_SECRET",
    "x-source": "mobile",
}


@pytest.fixture(autouse=True)
def _no_process_actor():
    set_process_actor(None)
    yield
    set_process_actor(None)


class _Kernel:
    project_root = None

    def __init__(self, identity=None):
        async def resolve_identity(scope):
            return identity

        self.settings = SimpleNamespace(get=lambda key, *a, **k: None)
        self.capabilities = {}
        self.plugins = {"authn": SimpleNamespace(resolve_identity=resolve_identity), "pgdb": None}

    def has(self, name):
        return self.plugins.get(name) is not None

    def get(self, name):
        return self.plugins[name]

    def current_plugin(self):
        return "t"

    def advise(self, message):
        pass


def _over_http(identity, *, during=None, method="POST"):
    """(status, context, request) as seen by a helper that is passed nothing."""
    kernel = _Kernel(identity)
    kernel.plugins["gateway"] = gateway = GatewayProvider(kernel, rate_limit_enabled=False, access_log="off")
    relay = RelayProvider(kernel)
    seen = {}

    async def helper():
        seen["context"], seen["request"] = relay.context(), relay.request()
        if during is not None:
            await during(relay, seen)

    async def endpoint():
        await helper()
        return {}

    relay.whitelist(methods=["GET", "POST"], roles=["Guest"], path="/x")(endpoint)

    async def run():
        status = []

        body = iter([{"type": "http.request", "body": b"", "more_body": False}])

        async def receive():
            return next(body, None) or await asyncio.Event().wait()  # then the client stays connected, silent

        async def send(message):
            if message["type"] == "http.response.start":
                status.append(message["status"])

        scope = {
            "type": "http", "method": method, "path": "/x", "raw_path": b"/x", "query_string": b"", "scheme": "http",
            "headers": [(k.encode(), v.encode()) for k, v in SENT.items()], "client": ("203.0.113.7", 1),
            "server": ("t", 80), "state": {}, "http_version": "1.1",
        }
        await gateway(scope, receive, send)
        assert relay.request() is None and relay.context().request_id is None  # nothing left behind
        return status[0]

    return asyncio.run(run()), seen.get("context"), seen.get("request")


def _identity(**kw):
    fields = {"user_id": "u1", "email": "ada@x.io", "username": "ada", "full_name": "Ada L", "roles": ["HR Manager"],
              "auth_method": "session"}
    return SimpleNamespace(**{**fields, **kw})


def test_a_signed_in_user():
    status, who, req = _over_http(_identity())
    assert status == 200
    assert (who.user, who.username, who.fullname, who.roles) == ("ada@x.io", "ada", "Ada L", ("HR Manager",))
    assert who.request_id and not who.is_cli
    assert who.has_role("HR Manager") and not who.has_role("Admin") and not who.has_role("Guest")
    assert (req.method, req.client_ip, req.auth_mode) == ("POST", "203.0.113.7", "session")


def test_a_superuser_has_every_role():
    _, who, _ = _over_http(_identity(roles=["Superuser", "*"]))
    assert who.has_role("Anything")


def test_an_api_key_has_only_the_roles_it_resolved_to():
    _, who, req = _over_http(_identity(roles=["R1", "R2", "R3"], auth_method="api_key"))
    assert who.roles == ("R1", "R2", "R3") and not who.has_role("R4")
    assert req.auth_mode == "api_key"


def test_a_guest_is_named_guest_even_when_the_cli_started_the_process():
    set_process_actor(CLI)
    _, who, req = _over_http(None)
    assert (who.user, who.username, who.fullname, who.roles) == ("guest", "guest", "guest", ("Guest",))
    assert who.has_role("Guest") and not who.has_role("Admin") and not who.is_cli
    assert req.auth_mode is None


def test_only_the_listed_headers_can_be_read():
    _, _, req = _over_http(_identity())
    assert req.header.get("Referer") == "https://app.test/leaves"
    assert req.header.get("user-agent") == req.header.get("User-Agent") == "Firefox"
    assert req.header.get("sec-ch-ua") and req.header.get("Sec-CH-UA-Platform") == '"Linux"'
    assert req.header.get("sec-ch-ua-mobile") is None and req.header.get("sec-ch-ua-mobile", "?") == "?"
    for name in ("cookie", "Authorization", "arc-api-key", "x-source", "sec-ch-uax"):
        with pytest.raises(RelayError, match="only Referer, User-Agent"):
            req.header.get(name)
    assert "SECRET" not in repr(req) and "app.test" not in repr(req)
    assert not any("SECRET" in str(v) for v in req.header._values.values())


def test_reading_another_header_is_a_plain_500_to_the_caller():
    async def read_cookie(relay, seen):
        relay.request().header.get("cookie")

    status, _, _ = _over_http(_identity(), during=read_cookie)
    assert status == 500


def test_a_job_keeps_the_caller_but_not_the_request():
    async def queue(relay, seen):
        async def job():
            relay._detach_request_scoped_state()
            seen["job"] = (relay.context().user, relay.request())

        await asyncio.create_task(job())
        labels = relay.context_labels()
        with relay.use_context_labels(labels):  # what a worker does
            seen["worker"] = (relay.context(), relay.request())
        assert relay.request() is not None  # still there for the rest of the request

        assert seen["job"] == ("ada@x.io", None)
        assert seen["worker"] == (seen["context"], None)
        assert not any("SECRET" in v for v in labels.values())

    assert _over_http(_identity(), during=queue)[0] == 200


def test_a_guests_job_stays_a_guest():
    async def queue(relay, seen):
        set_process_actor("cli:worker@host")
        with relay.use_context_labels(relay.context_labels()):
            assert relay.context().roles == ("Guest",) and relay.context().user == relay.actor() == "guest"

    assert _over_http(None, during=queue)[0] == 200


def test_a_terminal_command_has_every_role_and_so_do_its_jobs():
    relay = RelayProvider(_Kernel())
    set_process_actor(CLI)
    who = relay.context()
    assert (who.user, who.username, who.fullname, who.roles, who.is_cli) == (CLI, None, None, ("*",), True)
    assert who.has_role("Anything") and relay.request() is None and relay.actor() == CLI
    sent = relay.context_labels()

    worker = RelayProvider(_Kernel())
    worker.run_as_service()
    set_process_actor("cli:service@host")
    with worker.use_context_labels(sent):
        assert worker.context() == who and worker.actor() == CLI


@pytest.mark.parametrize("labels", [None, {}, {"arc_ctx_actor": "cron:hr.nightly"}, {"arc_ctx_actor": "job:hr.x"}])
def test_work_with_nobody_behind_it_never_gets_the_clis_roles(labels):
    relay = RelayProvider(_Kernel())
    set_process_actor(CLI)  # a worker is itself started by `arc lineup worker`
    with relay.use_context_labels(labels):
        who = relay.context()
        assert who.user is None and who.roles == () and not who.is_cli and not who.has_role("Guest")


def test_a_worker_process_itself_has_no_roles():
    relay = RelayProvider(_Kernel())
    set_process_actor(CLI)
    relay.run_as_service()
    assert relay.context() == CallContext()
    assert relay.actor() == CLI  # what its own writes are recorded as does not change


def test_a_script_or_test_has_no_user_and_no_roles():
    assert RelayProvider(_Kernel()).context() == CallContext()


def test_unreadable_roles_in_a_job_give_no_roles():
    relay = RelayProvider(_Kernel())
    with relay.use_context_labels({"arc_ctx_user": "ada@x.io", "arc_ctx_roles": "not json"}):
        assert relay.context().user == "ada@x.io" and relay.context().roles == ()


def test_a_rerun_after_a_crash_has_the_same_caller(monkeypatch):
    """The reaper binds what the job's row kept; a row without it only has a name to record."""
    relay = RelayProvider(_Kernel())
    who = CallContext(request_id="r1", user="ada@x.io", username="ada", fullname="Ada L", roles=("HR Manager",))
    from relay.ambient import _call_context

    async def saved():
        _call_context.set(who)
        return relay._caller_labels()

    kept = asyncio.run(saved())
    base = {"module": "m", "qualname": "f"}
    rows = [
        {"id": 1, "task_name": "m.f", "status": "Running", "payload": {**base, "context": kept}, "triggered_by": "ada", "request_id": "r1"},
        {"id": 2, "task_name": "m.f", "status": "Running", "payload": base, "triggered_by": CLI, "request_id": None},
    ]
    seen = {}

    async def run_row(row):
        seen[row["id"]] = (relay.context(), relay.actor(), relay.request())

    class _Conn:
        async def fetch(self, *args):
            return rows

    class _Acquire:
        async def __aenter__(self):
            return _Conn()

        async def __aexit__(self, *exc):
            return False

    import arc

    monkeypatch.setattr(arc, "pgdb", SimpleNamespace(acquire=_Acquire), raising=False)
    monkeypatch.setattr(arc, "tz", SimpleNamespace(utcnow=lambda: None, add=lambda **k: None), raising=False)
    monkeypatch.setattr(relay, "_run_claimed_job_log_row", run_row)
    set_process_actor("cli:the-reaper@host")
    asyncio.run(relay._reap_stale_jobs(limit=5))
    assert seen[1] == (who, "ada", None)  # recorded by username
    old_row, recorded_as, _ = seen[2]
    assert recorded_as == CLI and old_row.user is None and old_row.roles == () and not old_row.is_cli


def test_headers_object_without_headers():
    assert RequestHeaders().get("referer") is None
