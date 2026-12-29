"""Whitelisting — plugins/<plugin>/api/*.py, same controlled-loading
pattern as register_hooks() (files aren't table-named here — a
whitelisted function isn't tied to one table). Every whitelisted function
is ALWAYS callable directly via arc.relay.call(name, **kw) regardless of
whether Gateway is installed; it's ADDITIONALLY wired into arc.gateway as
a real route when Gateway is present. No implicit REST-per-table routes
anywhere — this is the only way anything in Relay ever becomes
web-reachable.

Split out of relay/__init__.py for maintainability — WhitelistingMixin is
one of several mixins RelayProvider (relay/__init__.py) inherits from;
`self` is the single shared RelayProvider instance everywhere.
"""

from __future__ import annotations

import asyncio
import contextlib
import importlib.util
import inspect
import logging
import sys
import types
import typing
from datetime import date, datetime, time
from pathlib import Path
from typing import Any, Awaitable, Callable
from uuid import UUID

import arc

from .ambient import _active_stream, _call_context, _dry_run
from .shapes import CallContext, RelayError, RelayStream, WhitelistedFunction

_logger = logging.getLogger("relay")

# The concrete verb set a whitelisted function registers when `methods` is
# left unspecified (docs: methods is a RESTRICTION when given, not a
# required allowlist — the function body, plus dry_run below, decides the
# actual behavior, RPC-style). OPTIONS is deliberately excluded — CORS
# preflight is already handled entirely by cors_middleware upstream of
# routing, so a whitelisted route never needs to own that verb itself.
# QUERY (IETF draft, safe + idempotent like GET but WITH a body) is
# included here for the same "RPC-style, verb doesn't restrict" reasoning
# — gateway.router matches methods as plain strings (no fixed enum) and
# Granian passes arbitrary method tokens straight through to ASGI
# (verified directly: `curl -X QUERY` reaches this app's own routing, not
# a transport-level rejection), so there's nothing QUERY-specific either
# of them needs to know about. A client that can't send QUERY (older
# browser fetch()/XHR implementations) always has GET or POST as a
# fallback on any endpoint that hasn't deliberately restricted `methods`.
ALL_METHODS = ("GET", "QUERY", "POST", "PUT", "PATCH", "DELETE")

#: Which verbs conditional-GET/ETag semantics apply to — same set
#: dry_run_signal (below, computed per-request from request.method) uses
#: for the identical "safe and idempotent" reasoning, kept as its own
#: constant here since it's evaluated once per (method, path)
#: REGISTRATION rather than once per request.
_ETAG_ELIGIBLE_METHODS = frozenset({"GET", "QUERY"})


def _resolve_etag(etag: bool | None, method: str) -> bool:
    """whitelist()'s own `etag` kwarg, resolved for one specific method
    registration — see that kwarg's own docstring. Always False outside
    _ETAG_ELIGIBLE_METHODS, regardless of what was asked for: conditional-
    GET semantics don't apply to a mutating verb, so there is no opt-IN
    for one, only the opt-OUT this function already gives GET/QUERY."""
    if method not in _ETAG_ELIGIBLE_METHODS:
        return False
    return True if etag is None else etag

# Injected by _wire_gateway_route itself (identity/client_ip/cookies/
# headers/request/dry_run/request_id) — never sourced from the caller's
# own query/body/path, so these names are never candidates for the
# coercion/payload inspection below, whatever a function happens to
# annotate them as. request_id in particular MUST be here rather than
# left to ordinary kwarg handling: an inbound `?request_id=...` would
# otherwise let a caller forge its own correlation id straight into the
# logs. `headers` belongs here for the identical reason `cookies`/
# `client_ip` already are — it's server-derived (wf.wants_headers,
# shapes.py's own docstring), not a caller-supplied kwarg — and its
# ABSENCE here was a real bug, not just an inconsistency: a
# Struct-payload function that also declares `headers` (wf.wants_headers
# AND wf.payload_type both set) had its injected headers dict swept into
# _build_payload's own payload_source below (validated against the
# Struct as if the caller had sent it, which it never did) AND dropped
# entirely from the final kwargs `_wire_gateway_route` calls `fn` with
# (its own `{wf.payload_param: payload, **{k: v for k, v in kwargs.items()
# if k in _INJECTED_PARAM_NAMES}}` reconstruction only keeps names in
# THIS set) — such a function received no `headers` argument at all,
# despite having explicitly asked for one.
_INJECTED_PARAM_NAMES = frozenset(
    {"identity", "client_ip", "cookies", "headers", "request", "dry_run", "request_id"}
)

# Every scalar type arc.codec (msgspec) can coerce a raw string into —
# exactly what a query-string value always arrives as, since a URL has no
# native number/boolean/date type at all (only text). A parameter typed as
# one of these, or one of these wrapped in `| None`, gets its incoming
# value coerced before `fn` is ever called (§1 P0 / "typed relay APIs") —
# an untyped parameter, or one typed as something else entirely (dict,
# list, Any, an arc.codec.Struct — see payload handling below), is left
# completely untouched, exactly as before.
_COERCIBLE_SCALAR_TYPES = (int, float, bool, str, UUID, date, datetime, time)


def _coercible_type(annotation: Any) -> Any | None:
    """The type to coerce this parameter's incoming value against, or None
    if `annotation` isn't one this mechanism recognizes at all."""
    if annotation is inspect.Parameter.empty:
        return None
    origin = typing.get_origin(annotation)
    if origin is typing.Union or origin is types.UnionType:  # `X | None` / `Optional[X]`
        args = [a for a in typing.get_args(annotation) if a is not type(None)]
        if len(args) == 1 and args[0] in _COERCIBLE_SCALAR_TYPES:
            return annotation  # keep the full `X | None` shape — msgspec handles the union (incl. None) itself
        return None
    if annotation in _COERCIBLE_SCALAR_TYPES:
        return annotation
    return None


def _is_struct_type(annotation: Any) -> bool:
    return isinstance(annotation, type) and issubclass(annotation, arc.codec.Struct)


def _inspect_whitelisted_signature(
    sig: inspect.Signature,
) -> tuple[dict[str, Any], Any, str | None]:
    """Splits a whitelisted function's real (non-injected) parameters into
    either: several coercible scalar params (param_types), OR exactly one
    arc.codec.Struct-typed "payload" param (payload_type/payload_param) —
    never both; see whitelist()'s own docstring for why mixing the two
    styles isn't supported. A parameter that's neither (untyped, or an
    annotation this mechanism doesn't recognize) is simply absent from
    param_types and isn't a payload either — untouched, exactly as before
    this feature existed."""
    param_types: dict[str, Any] = {}
    payload_type: Any = None
    payload_param: str | None = None
    for pname, param in sig.parameters.items():
        if pname in _INJECTED_PARAM_NAMES:
            continue
        if _is_struct_type(param.annotation):
            if payload_type is not None:
                raise RuntimeError(
                    f"whitelisted function has more than one arc.codec.Struct-typed "
                    f"parameter ('{payload_param}' and '{pname}') — only one typed "
                    f"payload parameter is supported per function."
                )
            payload_type = param.annotation
            payload_param = pname
            continue
        coercible = _coercible_type(param.annotation)
        if coercible is not None:
            param_types[pname] = coercible
    if payload_type is not None:
        # With a payload parameter, every incoming value goes into the Struct and only the injected names are
        # passed beside it, so any other parameter would silently never receive its value.
        others = [
            n for n in sig.parameters if n != payload_param and n not in _INJECTED_PARAM_NAMES
        ]
        if others:
            raise RuntimeError(
                f"whitelisted function takes the arc.codec.Struct payload '{payload_param}' and also "
                f"{', '.join(repr(n) for n in others)} — beside a payload parameter only the injected names "
                f"({', '.join(sorted(_INJECTED_PARAM_NAMES))}) can receive a value. Put those fields in the "
                f"Struct instead (a path placeholder such as {{order_id}} fills a Struct field of that name)."
            )
    return param_types, payload_type, payload_param


def _type_label(py_type: Any) -> str:
    """A short, human-readable type name for the /openapi UI's request-
    schema listing — "str", "int | None" stays just "str"/"int" (the
    Optional-unwrap whitelist() itself already does for coercion purposes,
    see _coercible_type), never a raw typing internals repr."""
    origin = typing.get_origin(py_type)
    if origin is typing.Union:
        args = [a for a in typing.get_args(py_type) if a is not type(None)]
        if args:
            return _type_label(args[0])
    return getattr(py_type, "__name__", str(py_type))


def _request_schema_for(wf: "WhitelistedFunction") -> Any:
    """A best-effort, JSON-serializable description of this function's
    request payload, for the /openapi UI's per-method "Request" tab —
    NOT used for validation (param_types/_coerce_kwargs already do that,
    completely unaffected by this). A typed-payload function
    (wf.payload_type) hands back the real arc.codec.Struct type itself —
    gateway.openapi._schema_for() derives its actual field schema the
    same way it already does for any other Struct type. A plain-kwargs
    function has no single type to point at, so this hand-builds an
    object schema from param_types (every parameter whitelist() actually
    recognizes and coerces) instead — an untyped/unrecognized parameter
    (dict/list/Any) is invisible to param_types and so absent here too,
    same as it always was for coercion."""
    if wf.payload_type is not None:
        return wf.payload_type
    if not wf.param_types:
        return None
    properties: dict[str, Any] = {}
    required: list[str] = []
    for name, ptype in wf.param_types.items():
        properties[name] = {"type": _type_label(ptype)}
        param = wf.signature.parameters.get(name) if wf.signature is not None else None
        if param is not None and param.default is inspect.Parameter.empty:
            required.append(name)
    schema: dict[str, Any] = {"type": "object", "properties": properties}
    if required:
        schema["required"] = required
    return schema


def _response_schema_for(wf: "WhitelistedFunction") -> Any:
    """The function's own return-type annotation, if it has one — handed
    to gateway.openapi._schema_for() the same way payload_type is above.
    Harmlessly becomes None there for anything that isn't a real
    arc.codec.Struct (a plain str/dict/list/int return type, or no
    annotation at all) — this never claims more than the function's own
    signature actually states."""
    if wf.signature is None:
        return None
    ret = wf.signature.return_annotation
    if ret is inspect.Signature.empty or ret is None:
        return None
    return ret


def _attach_server_timezone_if_naive(value: Any) -> Any:
    """A `datetime` decoded with no explicit UTC offset in its source text
    (e.g. "2026-10-10T14:30:00", vs. "...+05:30" or "...Z") comes back from
    msgspec as naive — tzinfo=None, not "assume UTC". Left alone, asyncpg's
    own encoder WOULD then assume UTC when writing it to a TIMESTAMPTZ
    column (its default for a naive datetime), which is exactly the silent
    hardcoded-UTC behavior arc.tz's whole point is to avoid. Attaching the
    configured arc_server_timezone here — once, right after coercion — is
    what makes a caller's naive "wall clock" input mean what the deployment
    actually configured it to mean, consistently, everywhere downstream."""
    if isinstance(value, datetime) and value.tzinfo is None:
        return value.replace(tzinfo=arc.tz.server_timezone())
    return value


def _type_name(annotation: Any) -> str | None:
    """The plain name of an annotation, seeing through `X | None`."""
    if typing.get_origin(annotation) in (typing.Union, types.UnionType):
        options = [a for a in typing.get_args(annotation) if a is not type(None)]
        annotation = options[0] if len(options) == 1 else None
    return getattr(typing.get_origin(annotation) or annotation, "__name__", None)


def _describe_bind_failure(signature: inspect.Signature, kwargs: dict[str, Any]) -> str:
    """Which argument a failed bind was about, in our words rather than Python's."""
    from gateway.errors import quoted

    params = signature.parameters
    named = (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
    missing = [n for n, p in params.items() if p.kind in named and p.default is p.empty and n not in kwargs]
    if missing:
        return f"Missing required field: {', '.join(quoted(n) for n in missing)}."
    if not any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()):
        unknown = [k for k in kwargs if k not in params]
        if unknown:
            return f"Unknown field: {', '.join(quoted(k) for k in unknown)}."
    return "Invalid arguments."


def _coerce_kwargs(wf: "WhitelistedFunction", kwargs: dict[str, Any]) -> None:
    """Coerces kwargs in place against wf.param_types — every plain scalar
    parameter whitelist() recognized at decoration time. A key not present
    in kwargs (the caller simply didn't pass it — the function's own
    default applies) is left alone; a key present but not coercible to its
    annotated type raises arc.codec.CodecError naming the parameter, which
    _wire_gateway_route turns into a 400. Fully opt-in and additive: a
    function with no annotated parameters has an empty param_types and
    this is a no-op, byte-for-byte the same request handling as before
    this feature existed."""
    for pname, ptype in wf.param_types.items():
        if pname not in kwargs:
            continue
        try:
            coerced = arc.codec.validate(kwargs[pname], type=ptype, strict=False)
        except arc.codec.CodecError as exc:
            error = arc.codec.CodecError(f"parameter '{pname}': {exc}")
            error.parameter, error.expected = pname, _type_name(ptype)
            raise error from exc
        kwargs[pname] = _attach_server_timezone_if_naive(coerced)


def _build_payload(wf: "WhitelistedFunction", kwargs: dict[str, Any]) -> Any:
    """The opt-in "typed payload" style (§1 P1): a whitelisted function with
    ONE arc.codec.Struct-typed parameter gets the WHOLE request (every
    query/body/path key, minus the injected identity/client_ip/cookies/
    request/dry_run ones — those stay their own separate kwargs, never
    swept into the payload) decoded and validated against that Struct in
    one shot, instead of coercing each field name individually. Raises
    arc.codec.CodecError (caller turns it into a 400) naming exactly which
    field is wrong, the same way msgspec already reports a bad Struct.

    Known, deliberate limitation: only TOP-LEVEL datetime fields on the
    Struct get the same naive-datetime-means-arc_server_timezone treatment
    _coerce_kwargs's scalar path gets (via msgspec.structs.replace below) —
    a naive datetime nested inside a Struct-typed FIELD of this Struct
    would not. No whitelisted function in this codebase nests Structs like
    that yet; revisit if one needs to."""
    payload_source = {k: v for k, v in kwargs.items() if k not in _INJECTED_PARAM_NAMES}
    payload = arc.codec.validate(payload_source, type=wf.payload_type, strict=False)

    import msgspec

    updates = {
        f.name: _attach_server_timezone_if_naive(getattr(payload, f.name))
        for f in msgspec.structs.fields(wf.payload_type)
        if isinstance(getattr(payload, f.name), datetime)
        and getattr(payload, f.name).tzinfo is None
    }
    return msgspec.structs.replace(payload, **updates) if updates else payload


def _typed_kwargs(wf: "WhitelistedFunction", kwargs: dict[str, Any]) -> dict[str, Any]:
    """What arc.relay.call() gives the function: like a request's values, but only text is converted, because a caller
    in Python passes real dates and ids. The payload may be given ready made, or as its fields."""
    if wf.payload_type is None:
        texts = {k: v for k, v in kwargs.items() if isinstance(v, str)}
        _coerce_kwargs(wf, texts)
        return {**kwargs, **texts}
    if isinstance(kwargs.get(wf.payload_param), wf.payload_type):
        return kwargs
    injected = {k: v for k, v in kwargs.items() if k in _INJECTED_PARAM_NAMES}
    return {wf.payload_param: _build_payload(wf, kwargs), **injected}


def _accepts_authorize(add_route: Any) -> bool:
    """Whether the installed gateway's add_route takes an `authorize` hook. One that predates it does not,
    and passing it anyway would stop every route from registering."""
    try:
        return "authorize" in inspect.signature(add_route).parameters
    except (TypeError, ValueError):
        return False


def _gateway_streams(gateway: Any) -> bool:
    """A streaming route on a gateway that cannot stream would be read whole by the gateway and then fail in
    the handler (no `request.stream`): refuse to register it instead, with the reason."""
    if _accepts_stream_body(gateway.add_route):
        return True
    raise RuntimeError(
        "a whitelisted function asked for stream_body=True, but the installed gateway does not support "
        "streamed request bodies: upgrade the gateway plugin."
    )


def _accepts_stream_body(add_route: Any) -> bool:
    """Whether the installed gateway's add_route takes `stream_body`. One that predates it does not."""
    try:
        return "stream_body" in inspect.signature(add_route).parameters
    except (TypeError, ValueError):
        return False


class WhitelistingMixin:
    # Set by RelayProvider.__init__ — see relay/__init__.py for the full
    # reasoning behind each of these.
    _kernel: Any
    _loading_plugin: str | None
    _whitelisted: dict[str, WhitelistedFunction]

    def register_api(self, api_dir: str | Path) -> None:
        api_dir = Path(api_dir)
        if not api_dir.exists():
            return
        plugin = self._kernel.current_plugin() or "<direct>"
        for path in sorted(api_dir.glob("*.py")):
            self._loading_plugin = plugin
            try:
                module_name = f"_arc_relay_api_{plugin}_{path.stem}"
                spec = importlib.util.spec_from_file_location(module_name, path)
                module = importlib.util.module_from_spec(spec)
                sys.modules[module_name] = module
                spec.loader.exec_module(module)
            finally:
                self._loading_plugin = None

    def whitelist(
        self,
        *,
        methods: list[str] | None = None,
        roles: list[str] | None = None,
        path: str | None = None,
        max_body_bytes: int | None = None,
        etag: bool | None = None,
        trace: bool | None = None,
        stream_body: bool = False,
    ) -> Callable[[Callable], Callable]:
        """`methods`/`roles` are RESTRICTIONS, applied only when given —
        never a required allowlist a caller must fill in just to get a
        sane default:

          * `methods=None` -> every verb in ALL_METHODS is registered; the
            function body (and the injected `dry_run` kwarg, honored
            automatically for arc.relay.save/save_many/delete/delete_many
            via a rollback contextvar — see _transaction_or_dry_run) decides
            what actually happens, RPC-style. Pass an explicit `methods=[...]`
            to restrict — e.g. `methods=["POST"]` for something that should
            never be reachable via a safe/idempotent verb at all.
          * `roles=None` -> the "*" sentinel (any resolved identity,
            role-agnostic) — authenticated-by-default, NOT public. Public/
            Guest access always needs an explicit `roles=["Guest"]` — never
            a fallback, whether from an omission or from authn happening to
            be absent.

        `max_body_bytes=None` (default) -> this route shares the gateway-
        wide `gateway_max_body_bytes` ceiling like every other endpoint.
        Pass a value to give just this one route its own outer ASGI-level
        body limit — e.g. filer's file_upload, which needs to accept much
        larger requests than an ordinary JSON API call without raising the
        shared ceiling everything else is bounded by (gateway/router.py's
        own RouteEntry.max_body_bytes docstring has the full reasoning).
        Fixed at decoration time, same as gateway_max_body_bytes itself is
        fixed at boot — not a live-editable setting.

        `etag` (2026-08-27): conditional-GET support (strong ETag, hashed
        via arc.hash() over the exact response body; a matching
        `If-None-Match` gets a bodyless 304 back instead of the full 200)
        for this function's GET/QUERY registration(s) — a pure bandwidth
        optimization, no caching policy of its own (see
        gateway.GatewayProvider.add_route's own docstring for the full
        reasoning). `None` (the default) means True for GET/QUERY, and is
        simply never eligible for any other method — pass `etag=False` to
        opt a specific GET/QUERY-serving function out entirely (e.g. one
        whose response legitimately differs on every call in a way that
        would make every request pay the hashing cost for zero 304s in
        return, however cheap that cost normally is). `etag=True` is a
        no-op for a function with no GET/QUERY in `methods` at all.

        `trace` (2026-09-01): whether this function's route(s) get an
        OpenTelemetry root span at all. `None` (the default) means True —
        traced like everything else. Pass `trace=False` for an endpoint
        whose spans are pure noise in a real trace backend — a health
        check, a metrics scrape, anything hit constantly and uniformly
        uninteresting — without touching the GLOBAL tracing_otlp_endpoint/
        tracing_sample_rate_percent settings (arc.tracing.declare), which
        still decide whether tracing happens at all/at what rate for every
        OTHER whitelisted function regardless of this one's own value.

        `stream_body`: True for a function that takes a big upload (filer's file_upload). The gateway then
        does not read the body into memory before the function runs: the function must declare a `request`
        parameter and reads `request.stream` (a gateway BodyStream) as the pieces arrive. The caller's roles
        are checked before the first byte is read, and `max_body_bytes` is enforced as it streams. Needs a
        gateway that supports it (a route cannot stream without one: registering it raises).
        """
        roles = roles if roles is not None else ["*"]
        methods = methods if methods is not None else list(ALL_METHODS)

        def decorator(fn: Callable[..., Awaitable[Any]]) -> Callable[..., Awaitable[Any]]:
            plugin = self._loading_plugin or self._kernel.current_plugin() or "<direct>"
            if not self._kernel.has("authn") and set(roles) - {"Guest"}:
                # Advisory only, NOT a boot-time error (correction, was a
                # hard RuntimeError): the system boots cleanly regardless of
                # authn's presence. Without authn, identity_middleware
                # always resolves identity=None for every caller, so
                # _wire_gateway_route's own (unchanged) authorization check
                # already correctly 403s everyone for ANY non-Guest
                # requirement — no dummy bypass, no special-casing, the
                # exact same "wrong role" denial path a real caller with
                # insufficient roles would hit. This advisory exists purely
                # so an operator deploying without authn sees, at boot,
                # which endpoints will be permanently unreachable — the
                # same "degrade, don't fail, but say so" posture §3.5/§3.11
                # already use for redix-absent cache/lock.
                self._kernel.advise(
                    f"whitelisted function '{fn.__name__}' (plugin '{plugin}') declares "
                    f"roles={roles}, but no authn plugin is installed — every request to "
                    f"it will be rejected with 403 until authn is installed (or this is "
                    f"changed to roles=['Guest'] for genuinely public access)."
                )
            name = f"{plugin}.{fn.__name__}"
            if stream_body and "request" not in inspect.signature(fn).parameters:
                raise RuntimeError(
                    f"whitelisted function '{name}' is registered with stream_body=True but has no `request` "
                    f"parameter: it could not reach the body it asked to stream."
                )
            derived_path = path or f"/api/v1/{name}"
            # eval_str=True: many plugins write `from __future__ import
            # annotations`, which makes every annotation a plain STRING
            # (e.g. "int", not the type int) unless something evaluates it
            # — needed here (unlike before this feature existed) because
            # param_types/payload_type below actually inspect what the
            # annotation IS, not just whether one exists. A string
            # annotation is evaluated against fn's own MODULE globals
            # (__globals__), never the local scope of whatever function
            # happened to define it — a real trap for a whitelisted
            # function nested inside another function with its own local
            # `from datetime import datetime`-style import (verified
            # directly: raises NameError at boot). Every real business
            # plugin already avoids this naturally — register_api() loads
            # each api/*.py file as its own module, and a normal top-level
            # `import` there already lands in that module's globals.
            sig = inspect.signature(fn, eval_str=True)
            param_types, payload_type, payload_param = _inspect_whitelisted_signature(sig)
            wf = WhitelistedFunction(
                name=name,
                plugin=plugin,
                fn=fn,
                methods=methods,
                roles=roles,
                path=derived_path,
                wants_identity="identity" in sig.parameters,
                wants_client_ip="client_ip" in sig.parameters,
                wants_cookies="cookies" in sig.parameters,
                wants_headers="headers" in sig.parameters,
                wants_request="request" in sig.parameters,
                wants_request_id="request_id" in sig.parameters,
                wants_dry_run="dry_run" in sig.parameters,
                signature=sig,
                max_body_bytes=max_body_bytes,
                stream_body=stream_body,
                etag=etag,
                trace=trace,
                param_types=param_types,
                payload_type=payload_type,
                payload_param=payload_param,
            )
            if wf.name in self._whitelisted:
                raise RuntimeError(f"whitelisted function '{wf.name}' is already registered.")
            self._whitelisted[wf.name] = wf
            if self._kernel.has("gateway"):
                self._wire_gateway_route(wf)
            return fn

        return decorator

    def whitelisted(self) -> list[WhitelistedFunction]:
        return list(self._whitelisted.values())

    async def call(self, name: str, /, **kwargs: Any) -> Any:
        """Direct invocation — no RBAC check here. This is a trusted,
        server-side call (from the CLI, a queued task, another hook), not a
        public HTTP request; the role gate only applies at the Gateway
        boundary a request actually crosses (see _wire_gateway_route).

        Text is converted to what the function's parameter says (a date, a
        number), and a typed payload is built from the values, as for a
        request; whatever is no text already is what the caller means it to
        be. A value that does not fit is a RelayError 400."""
        wf = self._whitelisted.get(name)
        if wf is None:
            raise RelayError(
                f"no whitelisted function named '{name}'", status=404, code="not_found", public="Not found."
            )
        try:
            kwargs = _typed_kwargs(wf, kwargs)
        except arc.codec.CodecError as exc:
            raise RelayError(f"{name}: {exc}", status=400, code="invalid_arguments", public="Invalid arguments.") from exc
        result = await wf.fn(**kwargs)
        if isinstance(result, RelayStream):
            # No open HTTP connection exists here to push chunks down (this
            # is a direct, in-process call) — drain the whole thing and
            # hand back only the last item, so a caller gets the exact
            # same "one normal return value" shape whether or not the
            # function it called happens to use arc.relay.stream()
            # internally. See RelayStream's own docstring for why the last
            # item is the meaningful one (arc.relay.publish()'s progress
            # pings are interim, the final yield/return is the real result).
            last = None
            async for last in result:
                pass
            return last
        return result

    def stream(self, source: Any) -> RelayStream:
        """Wraps `source` so it can be returned from a whitelisted function
        as a live, chunked response instead of one buffered blob — for two
        distinct reasons to reach for this, not one:

          * A large payload (a big export, a big query result, a file) —
            pass an async generator that yields pieces of it. Nothing here
            is redix-backed or cross-process; it's plain chunked transfer
            on the one connection that's already open, purely so the
            server never has to hold the whole thing in memory at once.
          * A long-running action that wants to keep its OWN caller
            informed while it works — pass a plain coroutine (not a
            generator) that calls arc.relay.publish(event, **payload) as it
            goes and returns its real result at the end; stream() drives
            that coroutine itself and turns each publish() call plus the
            final return value into the sequence of chunks sent out.

        What either one writes is one transaction, like an API call's. For a coroutine it is committed before
        the final value is sent, so that value means "saved"; the work goes on, and is saved, if the client
        leaves. For a generator it is committed after the last chunk, and undone if the client leaves first.
        A progress message says nothing about the commit: a loop that reports each row as saved must save it
        with `new_transaction=True`. Over GET nothing is saved at all (§5.4), so such a function needs POST.

        Both cases return the identical RelayStream wrapper — Gateway (and
        arc.relay.call()'s own fallback) don't need to know or care which
        kind of source produced it.
        """
        if inspect.iscoroutine(source):
            return RelayStream(self._drive_coroutine(source), owns_transaction=True)
        return RelayStream(source)

    async def _drive_coroutine(self, coro: Any):
        """Runs `coro` as a background task while concurrently yielding
        whatever arc.relay.publish() sends into its queue, in the order
        it's sent, live — then yields the coroutine's own return value
        last, once it finishes. _active_stream is scoped to this task via
        asyncio.create_task's own context-copying (same task-scoped
        propagation _active_conn/_dry_run already rely on elsewhere), so a
        publish() call made from arbitrarily deep inside coro's own call
        chain (a hook it triggers, a function it calls) finds this queue
        with no extra plumbing."""
        queue: asyncio.Queue = asyncio.Queue()
        token = _active_stream.set(queue)
        try:
            joins = self._transaction_open() or self._joinable_scope() is not None or _dry_run.get()

            async def work() -> Any:
                if joins:  # arc.relay.call() from a job or an API: part of that one's transaction
                    return await coro
                return await self.run_in_transaction(lambda: coro)

            # Tracked: it outlives this generator when the client leaves, and nothing else would refer to it.
            task = self._track_task(asyncio.ensure_future(work()))
            get_next = asyncio.ensure_future(queue.get())
            try:
                while True:
                    done, _pending = await asyncio.wait(
                        {get_next, task}, return_when=asyncio.FIRST_COMPLETED
                    )
                    if get_next in done:
                        yield get_next.result()
                        get_next = asyncio.ensure_future(queue.get())
                    if task in done:
                        get_next.cancel()
                        while not queue.empty():
                            yield queue.get_nowait()
                        yield task.result()
                        return
            finally:
                get_next.cancel()
                if joins and not task.done():  # the transaction it writes to is about to end without it
                    task.cancel()
                    await asyncio.wait({task})
        finally:
            _active_stream.reset(token)

    async def publish(self, event: str, **payload: Any) -> None:
        """Pushes one small update into whichever arc.relay.stream()-driven
        coroutine is currently running in this task, if any — read the
        design note on _active_stream above for exactly what "currently
        running in this task" means. No active stream (this wasn't called
        from inside a stream()-driven coroutine at all, or the function
        was invoked directly rather than through Gateway's live path) is
        NOT an error: it just means nobody is in a position to receive
        this update right now, so it's silently dropped — the same
        "degrade, don't fail" posture already used for cache/lock/enqueue
        when redix/lineup are absent (§3.11), except here there's no
        install-a-plugin fix for it; it's simply a property of how the
        enclosing function was called."""
        queue = _active_stream.get()
        if queue is None:
            return
        await queue.put({"event": event, **payload})

    def _wire_gateway_route(self, wf: WhitelistedFunction) -> None:
        gateway = self._kernel.get("gateway")
        from gateway.request import (
            FileResponse,
            HTTPError,
            Response,
            StreamResponse,
        )  # only imported when gateway is actually present
        from gateway.errors import describe_validation, error_body, invalid_value_message

        def authorize(request: Any) -> None:
            """Raise HTTPError 403 unless this request's caller may call `wf`. Only the identity is read, never the body,
            so the gateway can run it before it reads a large upload into memory (see gateway.add_route's
            `authorize`): a caller who would be refused is refused first. The handler runs it again - this one
            is early, not instead."""
            identity = getattr(request, "identity", None)
            caller_roles = set(getattr(identity, "roles", None) or [])
            if "*" in wf.roles:
                authorized = identity is not None
            elif "*" in caller_roles:
                # The same "*" sentinel, meaning the same thing symmetrically
                # on the CALLER's side instead of the endpoint's: a caller
                # whose own roles include the wildcard satisfies any specific
                # role requirement, not just an endpoint that opted into
                # roles=["*"]. Relay itself has no idea what grants this —
                # it's authn's own convention (a "Superuser" role causing
                # resolve_identity to inject "*") to decide who qualifies;
                # relay only needs to know the one sentinel already has this
                # meaning on the other side of the same check.
                authorized = True
            else:
                authorized = bool((caller_roles | {"Guest"}) & set(wf.roles))
            if not authorized:
                # What the endpoint needs goes to the log only: a caller is told whether to sign in
                # or that they may not, never which role would have worked or what is installed.
                status = 401 if identity is None else 403
                _logger.warning(
                    "%s for whitelisted function %r: requires role(s) %s%s [request %s]",
                    status,
                    wf.name,
                    wf.roles,
                    "" if self._kernel.has("authn") else " (no authn plugin is installed)",
                    getattr(request, "request_id", None),
                )
                raise HTTPError(status, error_body(status))

        async def handler(request: Any) -> Any:
            # request.identity is None whenever authn isn't installed, or a
            # request carries no valid credentials — both collapse to
            # caller_roles = {"Guest"}, identical to this cut's old
            # Guest-only behavior, so roles=["Guest"] endpoints (e.g.
            # example_hr's) are unaffected either way. "*" now means EITHER
            # an explicit roles=["*"] OR the (new) implicit default —
            # authn absent makes identity always None either way, so this
            # branch already resolves to `authorized = False` for both
            # cases with zero special-casing (see whitelist()'s own
            # docstring — this is what makes the boot-time error safe to
            # remove: the request-time 403 below was ALREADY correct).
            identity = getattr(request, "identity", None)
            caller_roles = set(getattr(identity, "roles", None) or [])
            request_id = getattr(request, "request_id", None)
            authorize(request)
            try:
                # wants_request functions get the raw Request instead (see
                # WhitelistedFunction's own docstring) and parse their own
                # body however they need to (e.g. request.form() for
                # multipart) — attempting a JSON decode here first would
                # 422 every such call before it ever reached its handler,
                # since a multipart/form-data body is never valid JSON.
                body = request.json() if request.body and not wf.wants_request else {}
            except HTTPError:
                raise  # e.g. 413 for a body over the JSON ceiling: not a malformed body
            except Exception as exc:
                _logger.warning("400 for %r: body is not JSON: %s [request %s]", wf.name, exc, request_id)
                raise HTTPError(400, error_body(400, "The request body is not valid JSON.", "invalid_json")) from exc
            # A JSON body that decodes to a list/string/number/etc. isn't
            # spreadable as **kwargs at all — reject it as a client mistake
            # (422) here, rather than letting it become a bare TypeError
            # below that would otherwise escape as an unstructured 500.
            if not isinstance(body, dict):
                raise HTTPError(422, error_body(422, "The request body must be a JSON object."))
            # Query-string args first (the natural way to call a GET),
            # then the body on top (only ever present for methods that
            # conventionally carry one) — so a GET with no body works from
            # query params alone, and an existing POST-only caller sees no
            # change at all (it never had query params to begin with).
            # First value per key only (request.query() already does the
            # same). Coercion against each param's own annotation happens
            # below, once every source (query/body/path/injected) has been
            # merged — see wf.param_types / _coerce_kwargs.
            kwargs: dict[str, Any] = {k: v[0] for k, v in request.query_params.items()}
            kwargs.update(body)
            # Path params (a `path="/files/{file_id}"`-style route) win
            # over both — they're the most structural, least-spoofable
            # part of the URL a caller controls, so a query string or body
            # key of the same name must never be able to override what the
            # route itself already matched. Every existing whitelisted
            # function predates this (none used a `{param}` path before
            # filer's file_download/serve_file), so this is purely
            # additive — nothing that only ever used query_params/body
            # sees any change here.
            kwargs.update(request.path_params)
            # GET and QUERY are the two verbs this system treats as
            # safe/idempotent by convention — everything else (POST/PUT/
            # PATCH/DELETE) is a real call, full stop. This signal is what
            # makes an unrestricted-by-default write endpoint safe: it
            # drives BOTH the injected `dry_run` kwarg below AND the
            # _dry_run contextvar every arc.relay.save/save_many/delete/
            # delete_many call already honors, regardless of whether wf.fn
            # itself asked for the kwarg. QUERY exists specifically so a
            # safe read can carry a real body (a GET physically cannot —
            # every browser's fetch()/XHR throws synchronously if you try)
            # without losing this same safety guarantee GET already has.
            dry_run_signal = request.method in ("GET", "QUERY")
            if wf.wants_identity:
                # Always the server-resolved identity, never a client-supplied
                # "identity" key in the body — this overwrites it deliberately.
                kwargs["identity"] = identity
            if wf.wants_client_ip:
                kwargs["client_ip"] = getattr(request, "client_ip", None)
            if wf.wants_cookies:
                kwargs["cookies"] = getattr(request, "cookies", {})
            if wf.wants_headers:
                kwargs["headers"] = getattr(request, "headers", {})
            if wf.wants_request:
                kwargs["request"] = request
            if wf.wants_request_id:
                kwargs["request_id"] = request_id
            if wf.wants_dry_run:
                kwargs["dry_run"] = dry_run_signal
            if wf.payload_type is not None:
                # Opt-in "typed payload" style (§1 P1) — the whole request
                # becomes ONE validated Struct instead of several
                # individually-coerced kwargs; reshape kwargs down to just
                # {payload_param: <Struct>, **whatever injected kwargs this
                # function also asked for} so the bind()/call below see
                # exactly wf.fn's real parameter list either way.
                try:
                    payload = _build_payload(wf, kwargs)
                except arc.codec.CodecError as exc:
                    _logger.warning("400 for %r: %s [request %s]", wf.name, exc, request_id)
                    raise HTTPError(
                        400, error_body(400, describe_validation(str(exc)), "invalid_arguments")
                    ) from exc
                kwargs = {
                    wf.payload_param: payload,
                    **{k: v for k, v in kwargs.items() if k in _INJECTED_PARAM_NAMES},
                }
            else:
                try:
                    # Coerce each param_types entry (§1 P0) BEFORE bind()
                    # below — a bad value is a 400 naming the parameter,
                    # from here, not a TypeError from bind() (wrong
                    # arity/name only, blind to types) or a 500 from deep
                    # inside wf.fn.
                    _coerce_kwargs(wf, kwargs)
                except arc.codec.CodecError as exc:
                    _logger.warning("400 for %r: %s [request %s]", wf.name, exc, request_id)
                    message = invalid_value_message(exc.parameter, exc.expected)
                    raise HTTPError(400, error_body(400, message, "invalid_arguments")) from exc
            try:
                # Bind (never call) against the real signature first — this
                # is where a body with missing/unexpected/mistyped keys
                # surfaces as TypeError, entirely separate from actually
                # invoking wf.fn. Doing it this way means a TypeError raised
                # from INSIDE wf.fn's own body (a genuine bug) is never
                # mistaken for a client mistake here — only this bind() call
                # can produce this specific 400, the real call below cannot.
                wf.signature.bind(**kwargs)
            except TypeError as exc:
                _logger.warning("400 for %r: %s [request %s]", wf.name, exc, request_id)
                message = _describe_bind_failure(wf.signature, kwargs)
                raise HTTPError(400, error_body(400, message, "invalid_arguments")) from exc
            # Ambient "who/which request" for everything downstream of this
            # call — hooks, nested writes, and (deliberately, unlike every
            # other contextvar here) any background job enqueued during it.
            # Built from server-resolved values only, never from kwargs.
            call_ctx = CallContext(
                request_id=request_id,
                # The email only for an account that has no username yet: `user` empty would mean "not signed in".
                user=getattr(identity, "username", None) or getattr(identity, "email", None),
                roles=tuple(sorted(caller_roles)),
            )
            # Span covers exactly this HTTP-triggered invocation of wf.fn —
            # the direct/CLI/queued-task path (call(), below) deliberately
            # does NOT get one this pass, per arc.tracing's own "CLI
            # processes never call start_exporter()" scoping; get_tracer()
            # is None there anyway, so this would no-op regardless.
            #
            # wf.trace=False also gates THIS span, not just gateway's own
            # HTTP root span (_wire_gateway_route's own add_route call,
            # trace=True if wf.trace is None else wf.trace) — verified
            # directly that skipping only the root span was NOT enough:
            # this "arc.relay.call" span starts independently, so a caller
            # inside wf.fn would still see get_current_span().is_recording()
            # True even with the root span correctly suppressed. Both are
            # real, separate instrumentation points (this module's own
            # docstring already lists them as such — "gateway's
            # tracing_middleware, relay's call wrap, pgdb's query hook" —
            # each checks get_tracer() independently); an endpoint that
            # opts out needs neither to fire.
            _wants_trace = True if wf.trace is None else wf.trace
            _tracer = arc.tracing.get_tracer() if _wants_trace else None
            _span_cm = (
                _tracer.start_as_current_span(
                    "arc.relay.call", attributes={"arc.plugin": wf.plugin, "arc.relay.function": wf.name}
                )
                if _tracer is not None
                else contextlib.nullcontext()
            )
            token = _dry_run.set(dry_run_signal)
            ctx_token = _call_context.set(call_ctx)
            try:
                with _span_cm:
                    if dry_run_signal:  # every write rolls itself back; there is nothing to commit
                        result = await wf.fn(**kwargs)
                    else:
                        async with self._request_transaction():
                            result = await wf.fn(**kwargs)
            except RelayError as exc:
                if exc.public_message != exc.message:
                    # an internal fault, or a detail the caller must not see: the gateway answers it
                    # from the exception's own attributes and logs the full message
                    raise
                body = {**(exc.extra or {}), "error": exc.message, "code": exc.code}
                raise HTTPError(exc.status, body) from exc
            finally:
                _dry_run.reset(token)
                _call_context.reset(ctx_token)
            if isinstance(result, RelayStream):
                # A stream is a live read, not a write whose outcome needs
                # hiding behind X-Dry-Run — GET already means "safe" for
                # every OTHER whitelisted function via dry_run, and a
                # stream-returning function is no different; hand it
                # straight to Gateway's chunked-response path instead of
                # going through the dry-run wrapping below, which assumes
                # a single, already-complete value.
                #
                # Real correctness subtlety this handles: wf.fn() above
                # only CONSTRUCTS the RelayStream (an unstarted async
                # generator) — the streamed coroutine, and any
                # arc.relay.save/delete it makes, doesn't actually run
                # until Gateway's send_stream iterates it, which happens
                # AFTER this handler returns, i.e. after the _dry_run.reset()
                # a few lines up already fired. Without re-establishing
                # dry_run around that later iteration, a GET against a
                # stream()-returning write would silently persist for real
                # — re-scoping it here, around the actual iteration, is
                # what keeps the same guarantee dry_run gives every other
                # whitelisted write.
                # The CallContext is re-established here for exactly the
                # same reason dry_run is: the streamed coroutine's real
                # work happens during THIS iteration, long after the
                # handler's own `finally` reset both. Without it, a job
                # enqueued from inside a streamed function would lose the
                # request_id/user that every other path carries.
                async def _dry_run_scoped(stream: RelayStream):
                    inner_token = _dry_run.set(dry_run_signal)
                    inner_ctx_token = _call_context.set(call_ctx)
                    # A generator writes while it is being sent, so its transaction spans the sending.
                    one_transaction = (
                        contextlib.nullcontext()
                        if dry_run_signal or stream.owns_transaction
                        else self._request_transaction()
                    )
                    try:
                        async with one_transaction:
                            try:
                                async for chunk in stream:
                                    yield chunk
                            finally:
                                await stream.aclose()
                    finally:
                        _dry_run.reset(inner_token)
                        _call_context.reset(inner_ctx_token)

                return StreamResponse(source=_dry_run_scoped(result))
            if isinstance(result, FileResponse):
                # A file on disk for the server to send itself (gateway.request.FileResponse): a live read, not a
                # write, and not JSON, so it goes straight to the gateway like a StreamResponse below.
                return result
            if isinstance(result, StreamResponse):
                # A whitelisted function that constructs its OWN
                # gateway.request.StreamResponse directly (not via
                # arc.relay.stream()) — e.g. filer's file_download,
                # streaming bytes it already has an async iterator for,
                # with no arc.relay.save/delete anywhere inside it to
                # guard. Same "this is a live read, not a write" reasoning
                # as the RelayStream branch above: pass it straight to
                # Gateway's chunked-response path, never through the
                # dry-run JSON-wrapping below, which assumes a single,
                # already-complete, JSON-encodable value — wrapping a
                # StreamResponse (an async generator) as `content` there
                # would try to JSON-encode it and fail outright.
                return result
            if dry_run_signal:
                # Never let a dry-run response look indistinguishable from
                # a real write's — a caller must be able to tell nothing
                # actually persisted, without having to already know this
                # endpoint's own semantics.
                if isinstance(result, Response):
                    result.headers = {**result.headers, "X-Dry-Run": "true"}
                    return result
                return Response(content=result, headers={"X-Dry-Run": "true"})
            return result

        for method in wf.methods:
            gateway.add_route(
                method,
                wf.path,
                handler,
                summary=f"whitelisted: {wf.name}",
                max_body_bytes=wf.max_body_bytes,
                **({"stream_body": True} if wf.stream_body and _gateway_streams(gateway) else {}),
                etag=_resolve_etag(wf.etag, method),
                plugin=wf.plugin,
                # Not enforcement — an ordinary HTTP route's real auth check
                # still happens inside `handler` above via caller_roles, same
                # as always. This is documentation-only: RouteEntry.roles
                # was previously WS-only (gateway's WS handshake DOES read
                # it for real enforcement there); nothing in the HTTP
                # dispatch path reads it, so populating it here is safe and
                # is what lets the /openapi UI show "allowed roles" per
                # route without relay needing a second, parallel channel.
                roles=frozenset(wf.roles) if wf.roles else None,
                # The same check, for the gateway to run before it reads a big body (a gateway that
                # predates the hook just does not get it).
                **({"authorize": authorize} if _accepts_authorize(gateway.add_route) else {}),
                request_schema=_request_schema_for(wf),
                # False: `handler` above already does its own, complete
                # validation (_coerce_kwargs/_build_payload — query string +
                # body + path params merged, correct 400 on a bad value,
                # works for a bodyless GET) before wf.fn is ever called.
                # request_schema here exists purely for the /openapi docs
                # page (_request_schema_for's own docstring) — for a plain-
                # kwargs function it's a hand-built object schema, never a
                # real msgspec-decodable type, so leaving gateway's own
                # default (validate_body=True) would have it try to decode
                # the raw body against that schema BEFORE handler even
                # runs, which fails unconditionally (empty body on a GET;
                # not a real type either way) — verified directly this
                # turned every whitelisted function with any declared
                # parameter into a permanent 422 regardless of what the
                # caller sent.
                validate_body=False,
                # wf.trace=None (whitelist()'s own default) -> True: traced
                # like every other route, unchanged from before this
                # existed. An explicit False here is the whole feature —
                # gateway.add_route's own docstring / RouteEntry.trace's
                # own docstring have the mechanism (a second route lookup
                # inside tracing_middleware itself, since it runs before
                # _dispatch's routing).
                trace=True if wf.trace is None else wf.trace,
                response_schema=_response_schema_for(wf),
            )
