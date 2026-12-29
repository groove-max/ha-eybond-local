"""Reusable SmartESS cloud client helpers for integration runtime workflows."""

from __future__ import annotations

from dataclasses import asdict, dataclass
import hashlib
import json
import logging
import re
import time
from typing import Any, Callable, TypeVar
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request

from .cloud_numeric_learning import MAX_LEARNING_CHOICE_VALUES, numeric_choice_learning_candidates, numeric_learning_candidates
from .cloud_http_session import CloudHttpSession, open_cloud_request
from .cloud_signing import password_signature, session_signature
from .metadata.smartess_semantic_catalog_loader import (
    resolve_smartess_cloud_classification,
    resolve_smartess_cloud_entry,
)


DEFAULT_BASE_URL = "https://android.shinemonitor.com/public/"
_MAX_RESPONSE_BYTES = 2 * 1024 * 1024
DEFAULT_LANGUAGE = "en"
DEFAULT_APP_ID = "com.eybond.smartclient.ess"
DEFAULT_APP_VERSION = "3.43.3.0"
DEFAULT_COMPANY_KEY = "bnrl_frRFjEz8Mkn"
DEFAULT_DEVICE_TYPE = 2304
DEFAULT_TIMEOUT = 15.0
DEFAULT_LEARN_NUMERIC_VALUE = "1"
CONTROL_DISCOVERY_READ_ATTEMPTS = 3
CONTROL_DISCOVERY_RETRY_DELAY_SECONDS = 0.5


logger = logging.getLogger(__name__)


_SMARTESS_0925_EXACT = "exact_0925"
_SMARTESS_0925_PROBABLE = "probable_0925"
_SMARTESS_CLOUD_ONLY = "cloud_only"


_SMARTESS_SETTING_AREA_BY_PREFIX = {
    "bse": "output",
    "bat": "battery",
    "sys": "system",
}


class SmartEssCloudError(RuntimeError):
    """Raised when one SmartESS cloud request fails."""


class SmartEssActionRejectedError(SmartEssCloudError):
    """An API error response, not proof that command delivery is terminal."""

    def __init__(self, *, err: int, desc: str) -> None:
        self.err = int(err)
        self.desc = str(desc)
        # Keep the description for protocol checks, not for exception logs.
        super().__init__(f"action_failed:{self.err}")


class SmartEssBundleStageError(SmartEssCloudError):
    """A provider-bundle request failed at one closed, non-secret stage."""

    def __init__(self, *, stage: str, cloud_error_code: str) -> None:
        self.stage = stage
        self.cloud_error_code = cloud_error_code
        super().__init__(f"bundle_stage_failed:{stage}:{cloud_error_code}")


CLOUD_ERROR_AUTH_FAILED = "auth_failed"
CLOUD_ERROR_RATE_LIMITED = "rate_limited"
CLOUD_ERROR_UNAVAILABLE = "unavailable"
CLOUD_ERROR_TIMEOUT = "timeout"
CLOUD_ERROR_NETWORK = "network"
CLOUD_ERROR_UNEXPECTED = "unexpected"


def classify_smartess_cloud_error(exc: BaseException) -> str:
    """Map a cloud failure to a stable code suitable for translation lookup.

    The returned value is one of the ``CLOUD_ERROR_*`` constants. Callers can
    surface a localized message and a field-level error indicator without
    parsing the raw English message string.
    """

    if isinstance(exc, SmartEssBundleStageError):
        return exc.cloud_error_code
    if isinstance(exc, TimeoutError):
        return CLOUD_ERROR_TIMEOUT
    if isinstance(exc, SmartEssActionRejectedError) and exc.err == 0x0002:
        return CLOUD_ERROR_TIMEOUT
    if isinstance(exc, SmartEssCloudError):
        message = str(exc)
        if message.startswith("login_failed"):
            return CLOUD_ERROR_AUTH_FAILED
        if message.startswith("http_error:401") or message.startswith("http_error:403"):
            return CLOUD_ERROR_AUTH_FAILED
        if message.startswith("http_error:429"):
            return CLOUD_ERROR_RATE_LIMITED
        if message.startswith("http_error:5"):
            return CLOUD_ERROR_UNAVAILABLE
        if message.startswith("network_error"):
            lowered = message.lower()
            if "timed out" in lowered or "timeout" in lowered:
                return CLOUD_ERROR_TIMEOUT
            return CLOUD_ERROR_NETWORK
        if message.startswith(("invalid_json", "invalid_envelope", "invalid_response:")):
            return CLOUD_ERROR_UNAVAILABLE
        return CLOUD_ERROR_UNEXPECTED
    return CLOUD_ERROR_UNEXPECTED


_BundleResult = TypeVar("_BundleResult")


def _run_bundle_stage(
    stage: str,
    operation: Callable[[], _BundleResult],
    *,
    transient_attempts: int = 1,
    retry_delay_seconds: float = 0.0,
) -> _BundleResult:
    """Run one read-only bundle stage and preserve its safe provenance."""

    if type(transient_attempts) is not int:
        raise TypeError("bundle_stage_attempts_invalid")
    if transient_attempts < 1:
        raise ValueError("bundle_stage_attempts_invalid")
    if type(retry_delay_seconds) not in {int, float} or isinstance(
        retry_delay_seconds, bool
    ):
        raise TypeError("bundle_stage_retry_delay_invalid")
    if retry_delay_seconds < 0:
        raise ValueError("bundle_stage_retry_delay_invalid")

    for attempt in range(1, transient_attempts + 1):
        try:
            return operation()
        except SmartEssBundleStageError:
            raise
        except Exception as exc:
            cloud_error_code = classify_smartess_cloud_error(exc)
            retryable = cloud_error_code in {
                CLOUD_ERROR_NETWORK,
                CLOUD_ERROR_TIMEOUT,
                CLOUD_ERROR_UNAVAILABLE,
            }
            if retryable and attempt < transient_attempts:
                logger.warning(
                    "Retrying read-only SmartESS cloud stage stage=%s "
                    "attempt=%s/%s error=%s",
                    stage,
                    attempt + 1,
                    transient_attempts,
                    cloud_error_code,
                )
                if retry_delay_seconds:
                    time.sleep(retry_delay_seconds)
                continue
            raise SmartEssBundleStageError(
                stage=stage,
                cloud_error_code=cloud_error_code,
            ) from exc

    raise AssertionError("unreachable")


@dataclass(frozen=True, slots=True)
class ApiEnvelope:
    """One parsed SmartESS cloud response envelope."""

    err: int
    desc: str
    dat: Any
    raw: dict[str, Any]


@dataclass(frozen=True, slots=True)
class SessionCredentials:
    """Session credentials returned by SmartESS cloud authentication."""

    token: str
    secret: str
    uid: str = ""
    usr: str = ""
    role: int | None = None
    expire: int | None = None


def _sha1_lower(value: str | bytes) -> str:
    data = value.encode("utf-8") if isinstance(value, str) else value
    return hashlib.sha1(data).hexdigest()


def _normalize_base_url(base_url: str) -> str:
    normalized = str(base_url or DEFAULT_BASE_URL).strip()
    if not normalized:
        normalized = DEFAULT_BASE_URL
    try:
        CloudHttpSession.validate_base_url(normalized)
    except ValueError:
        raise SmartEssCloudError("smartess_base_url_invalid") from None
    if not normalized.endswith("/"):
        normalized += "/"
    return normalized


def _salt_millis() -> str:
    return str(int(time.time() * 1000))


def _decode_response_body(body: bytes) -> str:
    text = body.decode("utf-8", errors="replace").strip()
    if text.startswith("null(") and text.endswith(")"):
        return text[text.find("(") + 1 : -1]
    return text


def _http_get_json(url: str, *, timeout: float = DEFAULT_TIMEOUT, http_session=None) -> ApiEnvelope:
    request = Request(
        url,
        headers={
            "User-Agent": "okhttp/3.12.1",
            "Accept": "application/json",
        },
        method="GET",
    )
    try:
        if http_session is None:
            with open_cloud_request(request, timeout=timeout) as response:
                body = response.read(_MAX_RESPONSE_BYTES + 1)
                if len(body) > _MAX_RESPONSE_BYTES:
                    raise SmartEssCloudError("invalid_response:too_large")
                payload = _decode_response_body(body)
        else:
            payload = _decode_response_body(http_session.get(url, headers=dict(request.header_items()), timeout=timeout))
    except HTTPError as exc:
        exc.close()
        raise SmartEssCloudError(f"http_error:{exc.code}") from None
    except URLError as exc:
        if isinstance(exc.reason, TimeoutError):
            raise SmartEssCloudError("network_error:timeout") from None
        raise SmartEssCloudError("network_error") from None

    try:
        raw = json.loads(payload)
    except json.JSONDecodeError:
        raise SmartEssCloudError("invalid_json") from None

    if not isinstance(raw, dict):
        raise SmartEssCloudError("invalid_envelope:not_an_object")

    try:
        error_code = int(raw.get("err", -1))
    except (ValueError, TypeError, OverflowError):
        raise SmartEssCloudError("invalid_envelope:error_code") from None
    return ApiEnvelope(
        err=error_code,
        desc=str(raw.get("desc", "")),
        dat=raw.get("dat"),
        raw=raw,
    )


def _maybe_int(value: Any) -> int | None:
    if value in (None, ""):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _build_login_action(
    *,
    username: str,
    company_key: str = DEFAULT_COMPANY_KEY,
    language: str = DEFAULT_LANGUAGE,
) -> str:
    return (
        f"&action=authSource"
        f"&usr={quote(username, safe='')}"
        f"&company-key={quote(company_key, safe='')}"
        f"&source=1"
        f"&lang={quote(language, safe='')}"
    )


def build_login_url(
    *,
    username: str,
    password: str,
    base_url: str = DEFAULT_BASE_URL,
    company_key: str = DEFAULT_COMPANY_KEY,
    language: str = DEFAULT_LANGUAGE,
) -> str:
    action = _build_login_action(
        username=username,
        company_key=company_key,
        language=language,
    )
    salt = _salt_millis()
    sign = password_signature(salt, password, action)
    return f"{_normalize_base_url(base_url)}?sign={sign}&salt={salt}{action}"


def login_with_password(
    *,
    username: str,
    password: str,
    base_url: str = DEFAULT_BASE_URL,
    company_key: str = DEFAULT_COMPANY_KEY,
    language: str = DEFAULT_LANGUAGE,
    timeout: float = DEFAULT_TIMEOUT,
) -> tuple[ApiEnvelope, SessionCredentials]:
    envelope = _http_get_json(
        build_login_url(
            username=username,
            password=password,
            base_url=base_url,
            company_key=company_key,
            language=language,
        ),
        timeout=timeout,
    )
    if envelope.err != 0:
        raise SmartEssCloudError(f"login_failed:{envelope.err}")
    if not isinstance(envelope.dat, dict):
        raise SmartEssCloudError("login_failed:missing_dat")

    session = SessionCredentials(
        token=str(envelope.dat.get("token") or "").strip(),
        secret=str(envelope.dat.get("secret") or "").strip(),
        uid=str(envelope.dat.get("uid") or "").strip(),
        usr=str(envelope.dat.get("usr") or "").strip(),
        role=_maybe_int(envelope.dat.get("role")),
        expire=_maybe_int(envelope.dat.get("expire")),
    )
    if not session.token or not session.secret:
        raise SmartEssCloudError("login_failed:missing_token_or_secret")
    return envelope, session


def _build_base_action(
    action: str,
    *,
    language: str = DEFAULT_LANGUAGE,
    app_id: str = DEFAULT_APP_ID,
    app_version: str = DEFAULT_APP_VERSION,
) -> str:
    if not action.startswith("&"):
        action = f"&{action}"
    return (
        f"{action}"
        f"&i18n={language}"
        f"&lang={language}"
        f"&source=1"
        f"&_app_client_=android"
        f"&_app_id_={app_id}"
        f"&_app_version_={app_version}"
    )


def build_signed_action_url(
    *,
    action: str,
    session: SessionCredentials,
    base_url: str = DEFAULT_BASE_URL,
    language: str = DEFAULT_LANGUAGE,
    app_id: str = DEFAULT_APP_ID,
    app_version: str = DEFAULT_APP_VERSION,
) -> str:
    base_action = _build_base_action(
        action,
        language=language,
        app_id=app_id,
        app_version=app_version,
    )
    salt = _salt_millis()
    sign = session_signature(salt, session.secret, session.token, base_action)
    return (
        f"{_normalize_base_url(base_url)}?sign={sign}"
        f"&salt={salt}"
        f"&token={quote(session.token, safe='')}"
        f"{base_action}"
    )


def fetch_signed_action(
    *,
    action: str,
    session: SessionCredentials,
    base_url: str = DEFAULT_BASE_URL,
    language: str = DEFAULT_LANGUAGE,
    app_id: str = DEFAULT_APP_ID,
    app_version: str = DEFAULT_APP_VERSION,
    timeout: float = DEFAULT_TIMEOUT,
    http_session=None,
) -> ApiEnvelope:
    envelope = _http_get_json(
        build_signed_action_url(
            action=action,
            session=session,
            base_url=base_url,
            language=language,
            app_id=app_id,
            app_version=app_version,
        ),
        timeout=timeout,
        **({"http_session": http_session} if http_session is not None else {}),
    )
    if envelope.err != 0:
        raise SmartEssActionRejectedError(err=envelope.err, desc=envelope.desc)
    return envelope


def _build_action(action_name: str, parameters: list[tuple[str, Any]]) -> str:
    parts = [f"&action={quote(action_name, safe='')}"]
    for key, value in parameters:
        if value in (None, ""):
            continue
        parts.append(f"&{quote(str(key), safe='')}={quote(str(value), safe='')}")
    return "".join(parts)


def build_device_list_action(
    *,
    device_type: int = DEFAULT_DEVICE_TYPE,
    page: int = 0,
    pagesize: int = 10,
    search: str = "",
    pn: str = "",
    status: str = "",
    brand: str = "",
    order_by: str = "",
) -> str:
    parameters: list[tuple[str, Any]] = [("devtype", device_type)]
    if pn:
        parameters.append(("pn", pn))
    parameters.extend(
        [
            ("page", page),
            ("pagesize", pagesize),
            ("search", search),
            ("status", status),
            ("brand", brand),
            ("orderBy", order_by),
        ]
    )
    return _build_action("webQueryDeviceEs", parameters)


def build_device_detail_action(*, pn: str, sn: str, devcode: int, devaddr: int) -> str:
    return _build_action(
        "querySPDeviceLastData",
        [("pn", pn), ("devcode", devcode), ("devaddr", devaddr), ("sn", sn)],
    )


def build_device_settings_action(*, pn: str, sn: str, devcode: int, devaddr: int) -> str:
    return _build_action(
        "webQueryDeviceCtrlField",
        [("pn", pn), ("devcode", devcode), ("devaddr", devaddr), ("sn", sn)],
    )


def build_device_control_action(
    *,
    pn: str,
    sn: str,
    devcode: int,
    devaddr: int,
    field_id: str,
    value: str,
) -> str:
    return _build_action(
        "ctrlDevice",
        [
            ("pn", pn),
            ("sn", sn),
            ("devcode", devcode),
            ("devaddr", devaddr),
            ("id", field_id),
            ("val", value),
        ],
    )


def build_device_energy_flow_action(*, pn: str, sn: str, devcode: int, devaddr: int) -> str:
    return _build_action(
        "webQueryDeviceEnergyFlowEs",
        [("pn", pn), ("sn", sn), ("devaddr", devaddr), ("devcode", devcode)],
    )


def normalize_device_list(dat: Any) -> dict[str, Any] | None:
    if not isinstance(dat, dict):
        return None
    raw_devices = dat.get("device")
    if not isinstance(raw_devices, list):
        raw_devices = []

    devices: list[dict[str, Any]] = []
    for item in raw_devices:
        if not isinstance(item, dict):
            continue
        devices.append(
            {
                "pn": item.get("pn"),
                "sn": item.get("sn"),
                "devcode": item.get("devcode"),
                "devaddr": item.get("devaddr"),
                "devName": item.get("devName"),
                "devalias": item.get("devalias"),
                "status": item.get("status"),
                "brand": item.get("brand"),
                "usr": item.get("usr"),
                "uid": item.get("uid"),
                "pid": item.get("pid"),
                "devicePicture": item.get("devicePicture"),
            }
        )

    return {
        "page": dat.get("page"),
        "pagesize": dat.get("pagesize"),
        "total": dat.get("total"),
        "device_count": len(devices),
        "devices": devices,
    }


def normalize_device_detail(dat: Any) -> dict[str, Any] | None:
    if not isinstance(dat, dict):
        return None
    pars = dat.get("pars")
    if not isinstance(pars, dict):
        return None

    sections: dict[str, list[dict[str, Any]]] = {}
    section_counts: dict[str, int] = {}
    for key, value in pars.items():
        if not isinstance(value, list):
            continue
        items: list[dict[str, Any]] = []
        for item in value:
            if not isinstance(item, dict):
                continue
            items.append(
                {
                    "id": item.get("id"),
                    "par": item.get("par"),
                    "val": item.get("val"),
                    "unit": item.get("unit"),
                }
            )
        if not items:
            continue
        sections[key] = items
        section_counts[key] = len(items)

    return {
        "section_counts": section_counts,
        "sections": sections,
    }


def normalize_device_settings(dat: Any) -> dict[str, Any] | None:
    if not isinstance(dat, dict):
        return None

    raw_fields = dat.get("field")
    if not isinstance(raw_fields, list):
        raw_fields = []

    fields: list[dict[str, Any]] = []
    area_counts: dict[str, int] = {}
    value_kind_counts: dict[str, int] = {}
    bucket_counts: dict[str, int] = {
        _SMARTESS_0925_EXACT: 0,
        _SMARTESS_0925_PROBABLE: 0,
        _SMARTESS_CLOUD_ONLY: 0,
    }
    mapped_field_count = 0
    fields_with_current_value = 0

    for raw_field in raw_fields:
        if not isinstance(raw_field, dict):
            continue
        title = str(
            raw_field.get("name")
            or raw_field.get("field")
            or raw_field.get("title")
            or ""
        ).strip()
        if not title:
            continue

        field_id = str(raw_field.get("id") or "").strip()
        unit = _optional_text(raw_field.get("unit"))
        hint = _optional_text(raw_field.get("hint"))
        current_value, has_current_value = _extract_current_value(raw_field)
        if has_current_value:
            fields_with_current_value += 1

        choices = _normalize_setting_choices(raw_field.get("item"))
        value_kind = _infer_setting_value_kind(
            choices=choices,
            unit=unit,
            has_current_value=has_current_value,
        )
        area = _infer_setting_area(field_id)
        field_id_entry = resolve_smartess_cloud_entry(field_id) if field_id else None
        semantic_entry = field_id_entry or resolve_smartess_cloud_entry(title)
        binding = _resolve_smartess_0925_setting_binding(semantic_entry)
        classification = _resolve_smartess_0925_setting_classification(
            field_id if field_id_entry is not None else title
        )
        if binding is not None:
            mapped_field_count += 1

        field: dict[str, Any] = {
            "cloud_id": field_id,
            "title": title,
            "area": area,
            "value_kind": value_kind,
            "unit": unit,
            "hint": hint,
            "has_current_value": has_current_value,
            "choice_count": len(choices),
            "choices": choices,
            "bucket": classification["bucket"],
            "bucket_source": classification["source"],
            "bucket_reason": classification["reason"],
        }
        if has_current_value:
            field["current_value"] = current_value
        asset_register = classification.get("asset_register")
        if isinstance(asset_register, int):
            field["asset_register"] = asset_register
        if binding is not None:
            field["binding"] = dict(binding)

        fields.append(field)
        area_counts[area] = area_counts.get(area, 0) + 1
        value_kind_counts[value_kind] = value_kind_counts.get(value_kind, 0) + 1
        bucket = str(classification["bucket"])
        bucket_counts[bucket] = bucket_counts.get(bucket, 0) + 1

    two_tier = dat.get("two_tier")
    field_count = len(fields)
    return {
        "field_count": field_count,
        "mapped_field_count": mapped_field_count,
        "unmapped_field_count": field_count - mapped_field_count,
        "fields_with_current_value": fields_with_current_value,
        "fields_without_current_value": field_count - fields_with_current_value,
        "current_values_included": fields_with_current_value > 0,
        "area_counts": area_counts,
        "value_kind_counts": value_kind_counts,
        "bucket_counts": bucket_counts,
        "exact_0925_field_count": bucket_counts[_SMARTESS_0925_EXACT],
        "probable_0925_field_count": bucket_counts[_SMARTESS_0925_PROBABLE],
        "cloud_only_field_count": bucket_counts[_SMARTESS_CLOUD_ONLY],
        "write_action": "ctrlDevice",
        "write_action_known_from_apk_analysis": True,
        "two_tier_present": isinstance(two_tier, dict) and bool(two_tier),
        "fields": fields,
    }


def build_learn_settings_plan(
    dat: Any,
    *,
    field_ids: list[str] | tuple[str, ...],
    include_numeric: bool,
    numeric_value: str = DEFAULT_LEARN_NUMERIC_VALUE,
    all_choice_values: bool = False,
    max_fields: int = 0,
) -> list[dict[str, Any]]:
    """Return deterministic plan items for SmartESS learn-settings orchestration."""

    if not isinstance(dat, dict):
        return []
    requested_ids = {
        str(field_id).strip() for field_id in field_ids if str(field_id).strip()
    }
    fields = dat.get("field")
    if not isinstance(fields, list):
        return []

    plan: list[dict[str, Any]] = []
    visited_fields = 0
    for raw_field in fields:
        if not isinstance(raw_field, dict):
            continue
        field_id = str(raw_field.get("id") or "").strip()
        if not field_id:
            continue
        if requested_ids and field_id not in requested_ids:
            continue
        # Learning ordinary controls must not submit cloud-side history erasure,
        # factory reset or clock actions, even with inverter writes intercepted.
        action_text = (field_id + " " + str(raw_field.get("name") or "")).replace("_", " ")
        if re.search(r"\b(clear|erase|delete|reset|restore|defaults?|factory)\b|\bsystem\s+time\b", action_text, re.I):
            continue
        if max_fields > 0 and visited_fields >= max_fields:
            break

        candidates = _candidate_learn_setting_values(
            raw_field,
            include_numeric=include_numeric,
            numeric_value=numeric_value,
            all_choice_values=all_choice_values,
        )
        if not candidates:
            continue

        visited_fields += 1
        title = str(raw_field.get("name") or "")
        for candidate in candidates:
            plan.append(
                {
                    "field_id": field_id,
                    "title": title,
                    "value": candidate["value"],
                    "value_label": candidate.get("label", ""),
                    "value_source": candidate["source"],
                    **({"numeric_evidence": candidate["numeric_evidence"]}
                       if "numeric_evidence" in candidate else {}),
                }
            )
    return plan


def _candidate_learn_setting_values(
    field: dict[str, Any],
    *,
    include_numeric: bool,
    numeric_value: str,
    all_choice_values: bool,
) -> list[dict[str, Any]]:
    choices = field.get("item")
    if isinstance(choices, list) and choices:
        candidates: list[dict[str, str]] = []
        for raw_choice in choices:
            if not isinstance(raw_choice, dict):
                continue
            raw_value = raw_choice.get("key")
            if raw_value in (None, ""):
                continue
            candidates.append(
                {
                    "value": str(raw_value),
                    "label": str(raw_choice.get("val") or ""),
                    "source": "choice",
                }
            )
        if include_numeric:
            current, _ = _extract_current_value(field)
            probes = numeric_choice_learning_candidates(
                [(item["value"], item["label"]) for item in candidates], current=current,
            )
            if probes:
                return probes
        if all_choice_values:
            return candidates[:MAX_LEARNING_CHOICE_VALUES]
        return candidates[:1]

    if not include_numeric:
        return []
    current, _ = _extract_current_value(field)
    return numeric_learning_candidates(
        hint=field.get("hint", ""), unit=field.get("unit", ""),
        current=current, fallback=numeric_value,
    )


def _resolve_smartess_0925_setting_classification(normalized_title: str) -> dict[str, Any]:
    return resolve_smartess_cloud_classification(normalized_title)


def _normalize_setting_choices(raw_choices: Any) -> list[dict[str, Any]]:
    if not isinstance(raw_choices, list):
        return []

    choices: list[dict[str, Any]] = []
    for index, raw_choice in enumerate(raw_choices):
        if not isinstance(raw_choice, dict):
            continue
        raw_key = raw_choice.get("key")
        label = raw_choice.get("val")
        if raw_key in (None, "") and label in (None, ""):
            continue
        parsed_value = _parse_scalar(raw_key)
        choice: dict[str, Any] = {
            "value": parsed_value,
            "raw_value": "" if raw_key is None else str(raw_key),
            "label": str(label or raw_key or "").strip(),
            "order": index,
        }
        choices.append(choice)
    return choices


def _extract_current_value(raw_field: dict[str, Any]) -> tuple[Any, bool]:
    for key in (
        "current_value",
        "currentValue",
        "selected_value",
        "selectedValue",
        "value",
        "val",
    ):
        if key not in raw_field:
            continue
        value = raw_field.get(key)
        if value in (None, ""):
            continue
        return _parse_scalar(value), True
    return None, False


def _infer_setting_area(field_id: str) -> str:
    prefix = str(field_id or "").split("_", 1)[0].lower()
    return _SMARTESS_SETTING_AREA_BY_PREFIX.get(prefix, "other")


def _infer_setting_value_kind(
    *,
    choices: list[dict[str, Any]],
    unit: str | None,
    has_current_value: bool,
) -> str:
    if choices:
        numeric_choices = {choice.get("value") for choice in choices}
        if numeric_choices == {0, 1}:
            return "bool"
        if len(choices) == 1 and not unit and not has_current_value:
            return "action"
        return "enum"
    if unit:
        return "number"
    if has_current_value:
        return "value"
    return "unknown"


def _optional_text(value: Any) -> str | None:
    if value in (None, ""):
        return None
    return str(value).strip() or None


def _normalize_setting_name(value: str) -> str:
    return " ".join(str(value or "").strip().lower().replace("_", " ").split())


def _resolve_smartess_0925_setting_binding(semantic_entry: Any) -> dict[str, Any] | None:
    if semantic_entry is None:
        return None
    cloud_binding = getattr(semantic_entry, "smartess_cloud", None)
    if cloud_binding is None:
        return None

    profile_key = str(next(iter(getattr(cloud_binding, "profile_keys", ())), "") or "").strip()
    register_key = str(next(iter(getattr(cloud_binding, "register_keys", ())), "") or "").strip()
    register = next(iter(getattr(cloud_binding, "asset_registers", ())), None)
    if not profile_key and not register_key and not isinstance(register, int):
        return None

    binding: dict[str, Any] = {}
    if profile_key:
        binding["profile_key"] = profile_key
    if register_key:
        binding["register_key"] = register_key
    if isinstance(register, int):
        binding["register"] = register
    return binding or None


def _parse_scalar(value: Any) -> Any:
    if isinstance(value, (int, float)):
        return value
    text = str(value or "").strip()
    if not text:
        return ""
    try:
        if any(char in text for char in (".", "e", "E")):
            return float(text)
        return int(text)
    except ValueError:
        return text


def _mask(value: str, *, visible: int = 4) -> str:
    text = str(value or "")
    if not text:
        return ""
    if len(text) <= visible * 2:
        return "*" * len(text)
    return f"{text[:visible]}...{text[-visible:]}"


def session_preview(session: SessionCredentials) -> dict[str, Any]:
    preview = asdict(session)
    preview["token"] = _mask(session.token)
    preview["secret"] = _mask(session.secret)
    return preview


def _build_response_block(
    *,
    action: str,
    envelope: ApiEnvelope,
    normalized: Any = None,
) -> dict[str, Any]:
    response: dict[str, Any] = {
        "action": action,
        "response": {"err": envelope.err, "desc": envelope.desc},
        "dat": envelope.dat,
    }
    if normalized is not None:
        response["normalized"] = normalized
    return response


def fetch_device_bundle_for_identity(
    *,
    session: SessionCredentials,
    session_source: str,
    pn: str,
    sn: str,
    devcode: int,
    devaddr: int,
    base_url: str = DEFAULT_BASE_URL,
    language: str = DEFAULT_LANGUAGE,
    app_id: str = DEFAULT_APP_ID,
    app_version: str = DEFAULT_APP_VERSION,
    timeout: float = DEFAULT_TIMEOUT,
    include_energy_flow: bool = True,
    transient_attempts: int = 1,
    retry_delay_seconds: float = 0.0,
) -> dict[str, Any]:
    if type(include_energy_flow) is not bool:
        raise TypeError("include_energy_flow must be bool")
    list_action = build_device_list_action(pn=pn, pagesize=50)
    detail_action = build_device_detail_action(
        pn=pn,
        sn=sn,
        devcode=devcode,
        devaddr=devaddr,
    )
    settings_action = build_device_settings_action(
        pn=pn,
        sn=sn,
        devcode=devcode,
        devaddr=devaddr,
    )

    list_envelope = _run_bundle_stage(
        "bundle_device_list",
        lambda: fetch_signed_action(
            action=list_action,
            session=session,
            base_url=base_url,
            language=language,
            app_id=app_id,
            app_version=app_version,
            timeout=timeout,
        ),
        transient_attempts=transient_attempts,
        retry_delay_seconds=retry_delay_seconds,
    )
    detail_envelope = _run_bundle_stage(
        "device_detail",
        lambda: fetch_signed_action(
            action=detail_action,
            session=session,
            base_url=base_url,
            language=language,
            app_id=app_id,
            app_version=app_version,
            timeout=timeout,
        ),
        transient_attempts=transient_attempts,
        retry_delay_seconds=retry_delay_seconds,
    )
    settings_envelope = _run_bundle_stage(
        "device_settings",
        lambda: fetch_signed_action(
            action=settings_action,
            session=session,
            base_url=base_url,
            language=language,
            app_id=app_id,
            app_version=app_version,
            timeout=timeout,
        ),
        transient_attempts=transient_attempts,
        retry_delay_seconds=retry_delay_seconds,
    )
    energy_flow_envelope: ApiEnvelope | None = None
    if include_energy_flow:
        energy_flow_action = build_device_energy_flow_action(
            pn=pn,
            sn=sn,
            devcode=devcode,
            devaddr=devaddr,
        )
        energy_flow_envelope = _run_bundle_stage(
            "energy_flow",
            lambda: fetch_signed_action(
                action=energy_flow_action,
                session=session,
                base_url=base_url,
                language=language,
                app_id=app_id,
                app_version=app_version,
                timeout=timeout,
            ),
            transient_attempts=transient_attempts,
            retry_delay_seconds=retry_delay_seconds,
        )

    normalized_list = normalize_device_list(list_envelope.dat)
    normalized_detail = normalize_device_detail(detail_envelope.dat)
    normalized_settings = normalize_device_settings(settings_envelope.dat)
    actions = {
        "device_list": "webQueryDeviceEs",
        "device_detail": "querySPDeviceLastData",
        "device_settings": "webQueryDeviceCtrlField",
    }
    responses = {
        "device_list": _build_response_block(
            action="webQueryDeviceEs",
            envelope=list_envelope,
            normalized=normalized_list,
        ),
        "device_detail": _build_response_block(
            action="querySPDeviceLastData",
            envelope=detail_envelope,
            normalized=normalized_detail,
        ),
        "device_settings": _build_response_block(
            action="webQueryDeviceCtrlField",
            envelope=settings_envelope,
            normalized=normalized_settings,
        ),
    }
    if energy_flow_envelope is not None:
        actions["energy_flow"] = "webQueryDeviceEnergyFlowEs"
        responses["energy_flow"] = _build_response_block(
            action="webQueryDeviceEnergyFlowEs",
            envelope=energy_flow_envelope,
        )

    return {
        "request": {
            "command": "device-bundle",
            "actions": actions,
            "params": {
                "device_type": DEFAULT_DEVICE_TYPE,
                "pn": pn,
                "sn": sn,
                "devcode": devcode,
                "devaddr": devaddr,
                "search": "",
                "status": "",
                "brand": "",
                "order_by": "",
                "page": 0,
                "pagesize": 50,
            },
            "session_source": session_source,
        },
        "session": session_preview(session),
        "responses": responses,
        "normalized": {
            "device_list": normalized_list,
            "device_detail": normalized_detail,
            "device_settings": normalized_settings,
        },
    }


def fetch_device_bundle_for_collector(
    *,
    username: str,
    password: str,
    collector_pn: str,
    base_url: str = DEFAULT_BASE_URL,
    company_key: str = DEFAULT_COMPANY_KEY,
    language: str = DEFAULT_LANGUAGE,
    app_id: str = DEFAULT_APP_ID,
    app_version: str = DEFAULT_APP_VERSION,
    timeout: float = DEFAULT_TIMEOUT,
    include_energy_flow: bool = True,
    transient_attempts: int = 1,
    retry_delay_seconds: float = 0.0,
) -> dict[str, Any]:
    _, session = _run_bundle_stage(
        "login",
        lambda: login_with_password(
            username=username,
            password=password,
            base_url=base_url,
            company_key=company_key,
            language=language,
            timeout=timeout,
        ),
        transient_attempts=transient_attempts,
        retry_delay_seconds=retry_delay_seconds,
    )
    return fetch_device_bundle_for_collector_with_session(
        session=session,
        collector_pn=collector_pn,
        base_url=base_url,
        language=language,
        app_id=app_id,
        app_version=app_version,
        timeout=timeout,
        include_energy_flow=include_energy_flow,
        transient_attempts=transient_attempts,
        retry_delay_seconds=retry_delay_seconds,
    )


def fetch_control_discovery_bundle_for_collector(
    *,
    username: str,
    password: str,
    collector_pn: str,
    base_url: str = DEFAULT_BASE_URL,
    company_key: str = DEFAULT_COMPANY_KEY,
    language: str = DEFAULT_LANGUAGE,
    app_id: str = DEFAULT_APP_ID,
    app_version: str = DEFAULT_APP_VERSION,
    timeout: float = DEFAULT_TIMEOUT,
) -> dict[str, Any]:
    """Fetch only metadata consumed by control discovery.

    The diagnostic bundle also asks SmartESS for an energy-flow snapshot. That
    read-only snapshot is useful evidence, but control discovery consumes none
    of it. Keeping it out of this critical path prevents an unrelated provider
    timeout from aborting learning after identity, detail and settings have all
    completed.
    """

    return fetch_device_bundle_for_collector(
        username=username,
        password=password,
        collector_pn=collector_pn,
        base_url=base_url,
        company_key=company_key,
        language=language,
        app_id=app_id,
        app_version=app_version,
        timeout=timeout,
        include_energy_flow=False,
        transient_attempts=CONTROL_DISCOVERY_READ_ATTEMPTS,
        retry_delay_seconds=CONTROL_DISCOVERY_RETRY_DELAY_SECONDS,
    )


def login_for_control_discovery(
    *,
    username: str,
    password: str,
    base_url: str = DEFAULT_BASE_URL,
    company_key: str = DEFAULT_COMPANY_KEY,
    language: str = DEFAULT_LANGUAGE,
    timeout: float = DEFAULT_TIMEOUT,
) -> tuple[ApiEnvelope, SessionCredentials]:
    """Authenticate the read-only discovery session with bounded retries."""

    return _run_bundle_stage(
        "control_login",
        lambda: login_with_password(
            username=username,
            password=password,
            base_url=base_url,
            company_key=company_key,
            language=language,
            timeout=timeout,
        ),
        transient_attempts=CONTROL_DISCOVERY_READ_ATTEMPTS,
        retry_delay_seconds=CONTROL_DISCOVERY_RETRY_DELAY_SECONDS,
    )


def fetch_device_bundle_for_collector_with_session(
    *,
    session: SessionCredentials,
    collector_pn: str,
    base_url: str = DEFAULT_BASE_URL,
    language: str = DEFAULT_LANGUAGE,
    app_id: str = DEFAULT_APP_ID,
    app_version: str = DEFAULT_APP_VERSION,
    timeout: float = DEFAULT_TIMEOUT,
    include_energy_flow: bool = True,
    transient_attempts: int = 1,
    retry_delay_seconds: float = 0.0,
) -> dict[str, Any]:
    """Fetch one SmartESS evidence bundle through an existing login session."""

    list_action = build_device_list_action(
        pn=collector_pn,
        pagesize=50,
    )
    list_envelope = _run_bundle_stage(
        "identity_device_list",
        lambda: fetch_signed_action(
            action=list_action,
            session=session,
            base_url=base_url,
            language=language,
            app_id=app_id,
            app_version=app_version,
            timeout=timeout,
        ),
        transient_attempts=transient_attempts,
        retry_delay_seconds=retry_delay_seconds,
    )
    normalized_list = normalize_device_list(list_envelope.dat) or {"devices": []}
    device = _resolve_bundle_device_identity(normalized_list, collector_pn=collector_pn)

    return fetch_device_bundle_for_identity(
        session=session,
        session_source="login",
        pn=str(device["pn"]),
        sn=str(device["sn"]),
        devcode=int(device["devcode"]),
        devaddr=int(device["devaddr"]),
        base_url=base_url,
        language=language,
        app_id=app_id,
        app_version=app_version,
        timeout=timeout,
        include_energy_flow=include_energy_flow,
        transient_attempts=transient_attempts,
        retry_delay_seconds=retry_delay_seconds,
    )


def _resolve_bundle_device_identity(
    normalized_list: dict[str, Any],
    *,
    collector_pn: str,
) -> dict[str, Any]:
    devices = list(normalized_list.get("devices") or [])
    if not devices:
        raise SmartEssCloudError("collector_device_identity_not_found")

    prefix_matches = [
        device
        for device in devices
        if str(device.get("pn") or "").startswith(collector_pn)
        or str(device.get("sn") or "").startswith(collector_pn)
    ]
    candidates = prefix_matches or devices
    if len(candidates) != 1:
        raise SmartEssCloudError(
            f"collector_device_identity_ambiguous:{len(candidates)}"
        )

    device = candidates[0]
    devcode = _maybe_int(device.get("devcode"))
    devaddr = _maybe_int(device.get("devaddr"))
    pn = str(device.get("pn") or "").strip()
    sn = str(device.get("sn") or "").strip()
    if not pn or not sn or devcode is None or devaddr is None:
        raise SmartEssCloudError("collector_device_identity_incomplete")
    return {
        "pn": pn,
        "sn": sn,
        "devcode": devcode,
        "devaddr": devaddr,
    }
