"""What an HTTP caller is told when something goes wrong: a status, a `code`, a generic sentence and the request id —
and nothing about the inside of the server. Each case sends a real request through Gateway into a whitelisted
function. Rows follow docs/relay-error-catalog.md."""

import asyncio
import json
from types import SimpleNamespace

import arc
import pytest
from gateway import GatewayProvider
from pgdb import validation
from relay import RelayProvider, query
from relay.shapes import RelayError

SECRETS = ("salary_band", "employee_master", "HRManager", "3f2b9c", "import:abc", "Traceback", "asyncpg", "msgspec")


class _Settings:
    def get(self, key, *args, **kwargs):
        return None


class _Authn:
    async def resolve_identity(self, scope):
        roles = dict(scope["headers"]).get(b"x-roles")
        if roles is None:
            return None
        return SimpleNamespace(user_id="u1", username="a", email="a@example.test", roles=roles.decode().split(","))


class _Kernel:
    def __init__(self, *, authn=True):
        self.settings = _Settings()
        self.capabilities = {}
        self.project_root = None
        self.gateway = None
        self._authn = _Authn() if authn else None

    def has(self, name):
        return (name == "gateway" and self.gateway is not None) or (name == "authn" and self._authn is not None)

    def get(self, name):
        if name == "gateway" and self.gateway is not None:
            return self.gateway
        if name == "authn" and self._authn is not None:
            return self._authn
        if name == "pgdb":
            return None
        raise KeyError(name)

    def current_plugin(self):
        return "t"

    def advise(self, message):
        pass


class Order(arc.codec.Struct):
    order_id: str
    qty: int


SCHEMA = SimpleNamespace(table="employee_master", columns_by_name={"department": None, "salary_band": None})


def app(function, *, authn=True, roles=("Guest",)):
    kernel = _Kernel(authn=authn)
    kernel.gateway = GatewayProvider(kernel, rate_limit_enabled=False, access_log="off")
    relay = RelayProvider(kernel)
    relay.whitelist(methods=["GET", "POST"], roles=list(roles), path="/x")(function)
    return kernel.gateway


async def call(gateway, *, method="POST", body=None, raw=None, headers=(), query_string=b""):
    payload = raw if raw is not None else (json.dumps(body).encode() if body is not None else b"")
    sent_headers = [(b"host", b"testserver"), *headers]
    if payload:
        sent_headers.append((b"content-type", b"application/json"))
    scope = {
        "type": "http", "method": method, "path": "/x", "raw_path": b"/x", "query_string": query_string,
        "headers": sent_headers, "client": ("127.0.0.1", 50000), "server": ("127.0.0.1", 80),
        "scheme": "http", "http_version": "1.1", "root_path": "",
    }
    sent, answered, read = [], asyncio.Event(), False

    async def receive():
        nonlocal read
        if not read:
            read = True
            return {"type": "http.request", "body": payload, "more_body": False}
        await answered.wait()
        return {"type": "http.disconnect"}

    async def send(message):
        sent.append(message)
        if message["type"] == "http.response.body" and not message.get("more_body"):
            answered.set()

    async with asyncio.timeout(10):
        await gateway(scope, receive, send)
    start = next(m for m in sent if m["type"] == "http.response.start")
    text = b"".join(m.get("body", b"") for m in sent if m["type"] == "http.response.body").decode()
    response_headers = {k.decode().lower(): v.decode() for k, v in start.get("headers", [])}
    return start["status"], json.loads(text), response_headers, text


async def check(gateway, status, code, message, **request):
    got_status, body, headers, text = await call(gateway, **request)
    assert (got_status, body.get("code"), body.get("error")) == (status, code, message), text
    assert body["request_id"] == headers["x-request-id"]
    for secret in SECRETS:
        assert secret not in text
    return body


async def ok(payload: str = "") -> dict:
    return {}


@pytest.mark.parametrize("authn", [True, False])
async def test_not_signed_in_is_401_and_says_nothing_about_the_setup(authn):
    gateway = app(ok, authn=authn, roles=("HRManager",))
    body = await check(gateway, 401, "unauthorized", "Authentication required.")
    assert set(body) == {"error", "code", "request_id"}


async def test_the_wrong_role_is_403_and_the_roles_are_not_listed():
    gateway = app(ok, roles=("HRManager",))
    body = await check(gateway, 403, "forbidden", "You are not authorised to do this.", headers=[(b"x-roles", b"Staff")])
    assert set(body) == {"error", "code", "request_id"}


async def test_a_body_that_is_not_json():
    await check(app(ok), 400, "invalid_json", "The request body is not valid JSON.", raw=b"{nope")


async def test_a_body_that_is_not_an_object():
    await check(app(ok), 422, "invalid_body", "The request body must be a JSON object.", body=[1])


async def find(employee_id: str, limit: int = 20) -> dict:
    return {}


async def test_argument_errors_name_the_argument_in_our_words():
    gateway = app(find)
    await check(gateway, 400, "invalid_arguments", "Missing required field: 'employee_id'.", body={})
    await check(gateway, 400, "invalid_arguments", "Unknown field: 'foo'.", body={"employee_id": "1", "foo": 2})
    await check(
        gateway, 400, "invalid_arguments", "Invalid value for 'limit': expected a whole number.",
        body={"employee_id": "1", "limit": "many"},
    )


async def order(payload: Order) -> dict:
    return {}


async def test_payload_errors_name_the_field():
    gateway = app(order)
    await check(gateway, 400, "invalid_arguments", "Missing required field: 'qty'.", body={"order_id": "1"})
    await check(
        gateway, 400, "invalid_arguments", "Invalid value for 'qty': expected a whole number.",
        body={"order_id": "1", "qty": "many"},
    )


def raising(error):
    async def fail() -> dict:
        raise error() if callable(error) else error

    return fail


async def test_an_unknown_column_echoes_only_what_the_caller_sent():
    async def search() -> dict:
        query.parse_filters(SCHEMA, {"departmnet": "HR"})
        return {}

    await check(app(search), 400, "invalid_query", "Unknown column 'departmnet'.")


class _UniqueViolation(Exception):
    constraint_name = "employee_master_email_key"
    detail = "Key (email)=(a@example.test) already exists."


class _ForeignKeyViolation(Exception):
    constraint_name = "employee_master_department_fkey"
    detail = 'Key (department)=(3f2b9c) is not present in table "department".'


class _NotNull(Exception):
    column_name = "email"
    detail = "Failing row contains (3f2b9c, null)."


@pytest.mark.parametrize(
    ("error", "status", "code", "message"),
    [
        (
            lambda: validation.friendly_unique_error(_UniqueViolation(), table="employee_master"),
            409, "duplicate", "A record with this 'email' already exists.",
        ),
        (
            lambda: validation.friendly_fk_error(_ForeignKeyViolation(), table="employee_master"),
            422, "invalid_reference", "The selected 'department' does not exist.",
        ),
        (
            lambda: validation.friendly_not_null_error(_NotNull(), table="employee_master"),
            422, "required", "'email' is required.",
        ),
        (
            lambda: validation.friendly_delete_fk_error(_ForeignKeyViolation(), table="employee_master"),
            409, "in_use", "This record can't be deleted because other records depend on it.",
        ),
        (
            lambda: query.QueryError("save(): no row", public="Record not found.", status=404, code="not_found"),
            404, "not_found", "Record not found.",
        ),
        (
            lambda: RelayError(
                "'employee_master' row 3f2b9c is being changed", status=409, code="busy",
                public="This record is being changed by someone else. Try again in a moment.",
            ),
            409, "busy", "This record is being changed by someone else. Try again in a moment.",
        ),
        (
            lambda: RelayError("salary must be positive", code="invalid_salary"),
            400, "invalid_salary", "salary must be positive",
        ),
        (lambda: RelayError("nope"), 400, "bad_request", "nope"),
        (
            lambda: RelayError("recursion in employee_master", status=500, code="write_recursion_limit", internal=True),
            500, "internal_error", "Something went wrong on our side.",
        ),
        (
            lambda: query.QueryError("lock_timeout on employee_master", status=None),
            500, "internal_error", "Something went wrong on our side.",
        ),
        (lambda: KeyError("salary_band"), 500, "internal_error", "Something went wrong on our side."),
    ],
)
async def test_errors_raised_inside_a_function(error, status, code, message):
    await check(app(raising(error)), status, code, message)


async def test_the_developer_message_is_still_on_the_exception():
    error = validation.friendly_unique_error(_UniqueViolation(), table="employee_master")
    assert "employee_master" in str(error) and "a@example.test" in str(error)


@pytest.mark.parametrize(
    "value, message",
    [
        ("x" * 11, "'name' is too long (maximum: 10 characters)."),
        (5, "'name' is not a valid text value."),
    ],
)
async def test_a_value_the_column_cannot_hold_is_422_and_names_only_that_column(value, message):
    async def save() -> dict:
        validation.validate_storage("employee_master", {"name": "VARCHAR(10)", "salary_band": "TEXT"}, {"name": value})
        return {}

    await check(app(save), 422, "invalid_value", message)
