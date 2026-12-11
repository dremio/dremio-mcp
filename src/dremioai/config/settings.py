#
#  Copyright (C) 2017-2025 Dremio Corporation
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
#
import uuid
import hashlib
import threading
from dataclasses import dataclass
from uuid import UUID
from urllib.parse import urlparse

from pydantic import (
    Field,
    HttpUrl,
    AfterValidator,
    BaseModel,
    ConfigDict,
    field_serializer,
    AliasChoices,
    SerializationInfo,
    SerializerFunctionWrapHandler,
    WrapSerializer,
)
from pydantic_settings import (
    BaseSettings,
    SettingsConfigDict,
    PydanticBaseSettingsSource,
    YamlConfigSettingsSource,
)
from typing import (
    Optional,
    Union,
    Annotated,
    Self,
    List,
    Dict,
    Any,
    Callable,
    Literal,
    Tuple,
    get_args,
    get_type_hints,
)
from dremioai.config.tools import ToolType
from enum import auto, StrEnum
from pathlib import Path
from yaml import add_representer, dump
from functools import reduce
from operator import ior
from shutil import which
from contextvars import ContextVar
from os import environ
from importlib.util import find_spec
from datetime import datetime
from types import NoneType
from dremioai import log
from dremioai.config.feature_flags import FeatureFlagManager
from dataclasses import dataclass

ProjectId = Union[UUID, Literal["DREMIO_DYNAMIC"]]


class GetterMixin:
    """Mixin that adds .get(field_name) to any Pydantic model.

    Raises AttributeError if field_name is not a valid attribute.
    Use with BaseModel or BaseSettings via multiple inheritance.
    """

    def get(self, field_name: str):
        return getattr(self, field_name)


# Annotated marker to exclude a field from LaunchDarkly flag lookups.
# Usage: field: Annotated[type, NoFlag()] = Field(...)
class NoFlag:
    """Mark a field to skip LD flag lookups in FlagAwareMixin.get()."""

    pass


class RuntimeMutable:
    """Mark a field as safe to update from a runtime config reload."""

    pass


class Secret(WrapSerializer):
    """Mark a field as holding a credential; masked when dumped with REDACT_SECRETS.

    Usage: field: Annotated[str, Secret()] = Field(...)
    """

    REDACTED = "<redacted>"
    # serialization context key: model_dump(context={Secret.REDACT_SECRETS: True})
    REDACT_SECRETS = "redact_secrets"

    @staticmethod
    def _serialize(
        value: Any, handler: SerializerFunctionWrapHandler, info: SerializationInfo
    ) -> Any:
        out = handler(value)
        # file references (@/path/to/token) do not contain the secret, so they are kept
        if (
            (info.context or {}).get(Secret.REDACT_SECRETS)
            and isinstance(out, str)
            and out
            and not out.startswith("@")
        ):
            return Secret.REDACTED
        return out

    def __init__(self):
        super().__init__(Secret._serialize)


@dataclass
class FlagName:
    name: str = None


def _has_no_flag(model_cls: type[BaseModel], field_name: str) -> bool:
    """Check if a field has the NoFlag annotation marker."""
    info = model_cls.model_fields.get(field_name)
    return info is not None and any(isinstance(m, NoFlag) for m in info.metadata)


def _has_runtime_mutable(model_cls: type[BaseModel], field_name: str) -> bool:
    """Check if a field has the RuntimeMutable annotation marker."""
    info = model_cls.model_fields.get(field_name)
    return info is not None and any(
        isinstance(m, RuntimeMutable) for m in info.metadata
    )


# FlagAwareMixin overrides .get() to check LaunchDarkly before returning the
# config value. The LD flag key is "{_flag_prefix}.{field_name}", e.g.
# "dremio.allow_dml" or "dremio.api.http_retry.max_retries".
#
# _flag_prefix is auto-set by _propagate_flag_prefixes() during
# Settings.model_post_init — it mirrors the model's nesting path.
#
# Direct attribute access (obj.field) always returns the config value;
# only .get() consults LD. This keeps model_dump() and serialization
# unaffected by remote flag state.
#
# Fields annotated with NoFlag() are excluded from LD lookups.
class FlagAwareMixin(GetterMixin):
    _flag_prefix: str = ""

    def get(self, field_name: str):
        if _has_no_flag(type(self), field_name):
            return super().get(field_name)
        key = f"{self._flag_prefix}.{field_name}" if self._flag_prefix else field_name
        return FeatureFlagManager.instance().get_flag(key, super().get(field_name))


# Convenience base for sub-models that need both FlagAwareMixin and BaseModel.
class FlagAwareModel(FlagAwareMixin, BaseModel):
    model_config = ConfigDict(validate_assignment=True)


def _resolve_tools_settings(server_mode: Union[ToolType, int, str]) -> ToolType:
    if isinstance(server_mode, str):
        try:
            server_mode = reduce(
                ior, [ToolType[m.upper()] for m in server_mode.split(",")]
            )
        except KeyError:
            return _resolve_tools_settings(int(server_mode))

    if isinstance(server_mode, int):
        return ToolType(server_mode)

    return server_mode


class Tools(BaseModel):
    server_mode: Annotated[
        Optional[Union[ToolType, int, str]], AfterValidator(_resolve_tools_settings)
    ] = Field(default=ToolType.FOR_SELF)
    model_config = ConfigDict(validate_assignment=True, use_enum_values=True)

    @field_serializer("server_mode")
    def serialize_server_mode(self, server_mode: ToolType):
        return ",".join(m.name for m in ToolType if m & server_mode)


class DremioCloudUri(StrEnum):
    PROD = auto()
    PRODEMEA = auto()


def _resolve_dremio_uri(
    uri: Union[str, DremioCloudUri, HttpUrl],
) -> Union[HttpUrl, str]:
    if isinstance(uri, str):
        try:
            uri = DremioCloudUri[uri.upper()]
        except KeyError:
            uri = HttpUrl(uri)

    if isinstance(uri, DremioCloudUri):
        match uri:
            case DremioCloudUri.PROD:
                return f"https://api.dremio.cloud"
            case DremioCloudUri.PRODEMEA:
                return f"https://api.eu.dremio.cloud"
        return uri

    elif isinstance(uri, HttpUrl):
        uri = str(uri)

    return uri.rstrip("/")


def _resolve_token_file(pat: str) -> str:
    return (
        Path(pat[1:]).expanduser().read_text().strip() if pat.startswith("@") else pat
    )


class Model(StrEnum):
    ollama = auto()
    openai = auto()


class OAuth2(BaseModel):
    client_id: str
    refresh_token: Annotated[Optional[str], Secret()] = None
    dremio_user_identifier: Optional[str] = None
    expiry: Optional[datetime] = None
    model_config = ConfigDict(validate_assignment=True)

    @property
    def has_expired(self) -> bool:
        return self.expiry is not None and self.expiry < datetime.now()


class BasicAuth(BaseModel):
    """Username/password login for Dremio Software deployments that cannot
    issue PATs (e.g. Community edition). The credentials are exchanged for a
    session token via /apiv2/login, which the REST API also accepts as a
    Bearer token. Not applicable to Dremio Cloud."""

    username: str
    raw_password: Annotated[str, NoFlag()] = Field(
        alias="password",
        description="Password for basic login (can be a file path with @ prefix or direct value)",
    )
    expiry: Optional[datetime] = None
    model_config = ConfigDict(validate_assignment=True, populate_by_name=True)

    @property
    def password(self) -> str:
        return _resolve_token_file(self.raw_password)

    @field_serializer("raw_password")
    def serialize_password(self, password: str):
        return self.raw_password if password != self.raw_password else password

    @property
    def has_expired(self) -> bool:
        return self.expiry is not None and self.expiry < datetime.now()


class Wlm(FlagAwareModel):
    engine_name: Optional[str] = None


class Metrics(FlagAwareModel):
    enabled: Optional[bool] = True
    port: Optional[int] = 9091


class HttpRetry(FlagAwareModel):

    max_retries: Annotated[Optional[int], RuntimeMutable()] = Field(
        default=20,
        description="Maximum number of retry attempts for rate-limited requests",
    )
    initial_delay: Annotated[Optional[float], RuntimeMutable()] = Field(
        default=1.0, description="Initial delay in seconds before first retry"
    )
    max_delay: Annotated[Optional[float], RuntimeMutable()] = Field(
        default=60.0, description="Maximum delay in seconds between retries"
    )
    backoff_multiplier: Annotated[Optional[float], RuntimeMutable()] = Field(
        default=2.0, description="Multiplier for exponential backoff"
    )


class ApiSettings(FlagAwareModel):
    # HTTP retry configuration
    http_retry: Optional[HttpRetry] = Field(default_factory=HttpRetry)
    polling_interval: Annotated[Optional[float], RuntimeMutable()] = Field(
        default=1, description="Polling interval for REST api in seconds"
    )


class LaunchDarkly(BaseModel):

    sdk_key: Optional[
        Annotated[str, AfterValidator(_resolve_token_file), Secret()]
    ] = Field(
        default=None,
        description="LaunchDarkly SDK key (can be file path with @ prefix or direct value)",
    )
    model_config = ConfigDict(validate_assignment=True)

    @property
    def enabled(self) -> bool:
        return self.sdk_key is not None


class Dremio(FlagAwareModel):
    uri: Annotated[
        Union[str, HttpUrl, DremioCloudUri],
        AfterValidator(_resolve_dremio_uri),
        NoFlag(),
    ]
    raw_pat: Annotated[Optional[str], NoFlag(), Secret()] = Field(
        default=None, alias="pat"
    )
    raw_project_id: Annotated[Optional[ProjectId], NoFlag()] = Field(
        default=None, alias="project_id"
    )
    enable_search: Annotated[Optional[bool], RuntimeMutable()] = Field(
        default=False,
        alias=AliasChoices("enable_search", "enable_experimental"),
        description="enable experimental tools",
    )
    oauth2: Optional[OAuth2] = None
    basic_auth: Optional[BasicAuth] = None
    allow_dml: Annotated[Optional[bool], RuntimeMutable()] = Field(default=False)
    extract_org_id_from_jwt: Optional[bool] = Field(
        default=False,
        description="Extract org ID from JWT aud claim for LD context targeting",
    )
    auth_issuer_uri_override: Optional[str] = None
    # Deployments commonly terminate TLS or rewrite the public host at a proxy,
    # so OAuth discovery needs a way to advertise the externally reachable MCP
    # origin instead of an internal app URL. Keep this as static config rather
    # than trusting raw X-Forwarded-* headers on unauthenticated requests.
    auth_resource_uri_override: Annotated[Optional[str], NoFlag()] = Field(
        default=None,
        description="Canonical public base URL for OAuth protected-resource metadata "
        "and WWW-Authenticate resource_metadata challenges. When unset, the MCP "
        "server derives the origin from the request URL without trusting raw "
        "forwarded headers.",
    )
    jwks_uri: Optional[str] = Field(
        default=None,
        description="JWKS endpoint URL for JWT signature verification and expiry checking. "
        "When set, the MCP server validates token expiry before tool execution "
        "so expired tokens trigger HTTP 401 and the client's OAuth refresh flow. "
        "Example: https://your-auth0-tenant.auth0.com/.well-known/jwks.json",
    )
    implicit_pat_exchange: Annotated[bool, RuntimeMutable()] = Field(
        default=True,
        description="Accept a PAT as an MCP bearer token by exchanging it for a JWT at the "
        "configured OAuth token endpoint when jwks_uri is configured. Enabled by "
        "default; set to false to disable automatic exchange.",
    )
    jwks_cache_lifespan: Optional[int] = Field(
        default=3600,
        description="How long (seconds) to cache JWKS keys before refetching. Default: 3600 (1 hour).",
    )
    jwks_token_expiry_buffer_secs: int = Field(
        default=60,
        description="Seconds to subtract from the JWT exp claim before passing it to AccessToken. "
        "The MCP server rejects the token this many seconds before Auth0 considers it expired, "
        "giving the client's OAuth refresh flow a clean window ahead of downstream API failures. "
        "Settable via LaunchDarkly. Default: 60.",
    )
    wlm: Optional[Wlm] = None
    max_result_bytes: Annotated[Optional[int], RuntimeMutable()] = Field(
        default=204_800,
        description="Maximum UTF-8 byte size of the RunSqlQuery response text returned to the MCP client, "
        "including its metadata; rows that do not fit are dropped and the result is marked partial. "
        "Use 0 for unlimited.",
    )
    api: Optional[ApiSettings] = Field(default_factory=ApiSettings)
    metrics: Optional[Metrics] = None
    enable_remote_tools: Annotated[Optional[bool], RuntimeMutable()] = Field(
        default=True,
        description="Expose remote tools from Dremio's Java-side tool registry (enabled by default)",
    )
    enable_semantic_layer: Annotated[Optional[bool], RuntimeMutable()] = Field(
        default=False,
        description=(
            "Enable semantic layer enrichment in SearchTableAndViews: calls getTableRelationShips "
            "on results and searchMetrics in parallel, and exposes SearchMetrics / "
            "GetTableRelationships as standalone MCP tools."
        ),
    )
    search_topN: Annotated[Optional[int], RuntimeMutable()] = Field(
        default=10,
        description="Server-side upper limit on the number of TABLE/VIEW results returned by SearchTableAndViews.",
    )

    @property
    def oauth_configured(self) -> bool:
        return self.oauth2 is not None

    @property
    def basic_auth_configured(self) -> bool:
        return self.basic_auth is not None and not self.is_cloud

    @property
    def oauth_supported(self) -> bool:
        return self.project_id is not None

    @property
    def project_id(self) -> Optional[str]:
        return str(self.raw_project_id) if self.raw_project_id else None

    @project_id.setter
    def project_id(self, v: str):
        self.raw_project_id = uuid.UUID(v)

    @property
    def pat(self) -> str:
        if v := getattr(self, "_pat_resolved", None):
            return v
        if self.raw_pat is not None and self.raw_pat.startswith("@"):
            self._pat_resolved = _resolve_token_file(self.raw_pat)
            return self._pat_resolved
        return self.raw_pat

    @pat.setter
    def pat(self, v: str):
        self.raw_pat = v
        self._pat_resolved = None

    @property
    def is_cloud(self) -> bool:
        return self.project_id is not None

    @property
    def auth_issuer_uri(self) -> Optional[str]:
        if self.auth_issuer_uri_override is not None:
            return self.auth_issuer_uri_override
        if self.is_cloud:
            uri = urlparse(self.uri)
            if uri.netloc.startswith("api."):
                uri = uri._replace(netloc=f"login.{uri.netloc[4:]}")
            return uri.geturl()
        log.logger("settings").error("Oauth not supported for non-cloud instances")
        return None

    @property
    def auth_endpoints(self) -> Optional[Tuple[str, str, str]]:
        if issuer_uri := self.auth_issuer_uri:
            return (
                f"{issuer_uri}/oauth/authorize",
                f"{issuer_uri}/oauth/token",
                f"{issuer_uri}/oauth/register",
            )
        return None

    @property
    def prometheus_metrics_enabled(self) -> bool:
        return self.metrics is not None and self.metrics.enabled

    @property
    def prometheus_metrics_port(self) -> int | None:
        return self.metrics.port if self.metrics is not None else None


class OpenAi(BaseModel):
    api_key: Annotated[str, AfterValidator(_resolve_token_file), Secret()] = None
    model: Optional[str] = Field(default="gpt-4o")
    org: Optional[str] = Field(default=None)
    model_config = ConfigDict(validate_assignment=True)


class Ollama(BaseModel):
    model: Optional[str] = Field(default="llama3.1")
    model_config = ConfigDict(validate_assignment=True)


class LangChain(BaseModel):
    llm: Optional[Model] = None
    openai: Optional[OpenAi] = Field(default_factory=OpenAi)
    ollama: Optional[Ollama] = Field(default=None)
    model_config = ConfigDict(validate_assignment=True)


class Prometheus(BaseModel):
    uri: Union[HttpUrl, str]
    token: Annotated[str, Secret()]
    model_config = ConfigDict(validate_assignment=True)


def _resolve_executable(executable: str) -> str:
    executable = Path(executable).expanduser()
    if not executable.is_absolute():
        if (c := which(executable)) is not None:
            executable = Path(c)
    executable = executable.resolve()
    if not executable.is_file():
        raise FileNotFoundError(f"Command {executable} not found.")
    return str(executable)


class MCPServer(BaseModel):
    command: Annotated[str, AfterValidator(_resolve_executable)]
    args: Optional[List[str]] = Field(default_factory=list)
    env: Optional[Dict[str, str]] = Field(default_factory=dict)
    model_config = ConfigDict(validate_assignment=True)


class Anthropic(BaseModel):
    api_key: Annotated[str, AfterValidator(_resolve_token_file), Secret()] = None
    chat_model: Optional[str] = Field(default=None)
    model_config = ConfigDict(validate_assignment=True)


class BeeAI(BaseModel):
    mcp_server: Optional[MCPServer] = Field(default=None)
    sliding_memory_size: Optional[int] = Field(default=10)
    anthropic: Optional[Anthropic] = Field(default=None)
    openai: Optional[OpenAi] = Field(default=None)
    ollama: Optional[Ollama] = Field(default=None)
    model_config = ConfigDict(validate_assignment=True)


class Settings(FlagAwareMixin, BaseSettings):
    log_level: Annotated[Optional[str], RuntimeMutable()] = Field(default="INFO")
    loggers: Annotated[Optional[List[str]], RuntimeMutable(), NoFlag()] = Field(
        default=None,
        description="Optional logger names to scope log_level to; when unset, log_level applies globally.",
    )
    dremio: Optional[Dremio] = Field(default=None)
    tools: Optional[Tools] = Field(default_factory=Tools)
    launchdarkly: Optional[LaunchDarkly] = Field(default_factory=LaunchDarkly)
    prometheus: Optional[Prometheus] = Field(default=None)
    langchain: Optional[LangChain] = Field(default=None)
    beeai: Optional[BeeAI] = Field(default=None)
    model_config = SettingsConfigDict(
        env_file=".env",
        env_nested_delimiter="__",
        env_prefix="DREMIOAI_",
        env_extra="allow",
        use_enum_values=True,
        validate_assignment=True,
    )

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        return (
            init_settings,
            env_settings,
            dotenv_settings,
            YamlConfigSettingsSource(settings_cls, yaml_file=_yaml_file),
            file_secret_settings,
        )

    def model_post_init(self, __context):
        _propagate_flag_prefixes(self, "")

    def with_overrides(self, overrides: Dict[str, Any]) -> Self:
        def set_values(aparts: List[str], value: Any, obj: Any):
            if len(aparts) == 1 and hasattr(obj, aparts[0]):
                setattr(obj, aparts[0], value)
            elif hasattr(obj, aparts[0]):
                set_values(aparts[1:], value, getattr(obj, aparts[0]))

        for aparts, value in [
            (attr.split("."), value)
            for attr, value in overrides.items()
            if value is not None
        ]:
            set_values(aparts, value, self)

        return self


def _propagate_flag_prefixes(obj: BaseModel, prefix: str):
    for name in type(obj).model_fields:
        child = getattr(obj, name, None)
        if isinstance(child, FlagAwareMixin):
            child_prefix = f"{prefix}.{name}" if prefix else name
            child._flag_prefix = child_prefix
            _propagate_flag_prefixes(child, child_prefix)


def collect_flag_keys(model_cls: type, prefix: str = "") -> list[str]:
    """Recursively collect all LD flag keys from a FlagAwareMixin model class."""
    keys = []
    hints = get_type_hints(model_cls, include_extras=True)
    for name in model_cls.model_fields:
        if _has_no_flag(model_cls, name):
            continue
        key = f"{prefix}.{name}" if prefix else name
        annotation = hints[name]
        # Unwrap Optional[X] (Union[X, None]) to get the inner type X.
        # Without this, annotation is a generic alias (not a type), so
        # isinstance(annotation, type) would be False and we'd never
        # recurse into sub-models. We only unwrap when there's exactly
        # one non-None arg (i.e. Optional[X]); complex Unions are left as-is.
        inner = [a for a in get_args(annotation) if a is not type(None)]
        if len(inner) == 1:
            annotation = inner[0]
        if isinstance(annotation, type) and issubclass(annotation, FlagAwareMixin):
            keys.extend(collect_flag_keys(annotation, key))
        elif isinstance(annotation, type) and issubclass(annotation, BaseModel):
            # Non-flag-aware sub-models (e.g. LangChain, BeeAI) are opaque
            # objects, not individual LD flags — skip them entirely.
            continue
        else:
            keys.append(key)
    return sorted(keys)


# Module-level holder so configure() can pass the YAML path to the Settings constructor
_yaml_file: Path | None = None


@dataclass(frozen=True)
class ConfigFingerprint:
    path: str
    inode: int
    size: int
    mtime_ns: int
    content_hash: str

    @classmethod
    def from_resolved_path(cls, resolved: Path) -> Self:
        stat = resolved.stat()
        return cls(
            path=str(resolved),
            inode=stat.st_ino,
            size=stat.st_size,
            mtime_ns=stat.st_mtime_ns,
            content_hash=hashlib.sha256(resolved.read_bytes()).hexdigest(),
        )


class SettingsReloader:
    """Singleton runtime helper for base settings snapshots and config reloads.

    The active settings snapshot must be process-wide so background refreshes
    are visible across request contexts. Request-scoped overrides remain in a
    ContextVar so `run_with()` keeps its existing isolation semantics.
    """

    def __init__(self):
        self.base_settings: Settings | None = None
        self.settings_override: ContextVar[Settings | None] = ContextVar(
            "settings_override", default=None
        )
        self.config_fingerprint: ConfigFingerprint | None = None
        self.lock = threading.RLock()

    def initialize_launchdarkly(self, inst: Settings | None):
        sdk_key = (
            inst.launchdarkly.sdk_key
            if isinstance(inst, Settings)
            and inst.launchdarkly is not None
            and inst.launchdarkly.sdk_key
            else None
        )
        FeatureFlagManager.initialize(sdk_key)

    def activate_base_settings(
        self,
        inst: Settings,
        *,
        fingerprint: ConfigFingerprint | None = None,
        initialize_ld: bool = True,
    ) -> Settings:
        """Activate a base settings snapshot and optionally refresh LD wiring.

        Candidate validation during reload intentionally skips LD reinitialization
        so the refresh loop can compare a scratch `Settings()` object without
        reconfiguring LaunchDarkly on every tick.
        """
        with self.lock:
            self.base_settings = inst
            self.config_fingerprint = fingerprint
            if initialize_ld:
                self.initialize_launchdarkly(inst)
        return inst

    def reset_for_tests(self):
        global _yaml_file
        with self.lock:
            _yaml_file = None
            self.base_settings = None
            self.config_fingerprint = None
            FeatureFlagManager.reset()

    def build_candidate(self) -> Settings:
        return Settings()

    def compute_fingerprint(self, cfg: Path | None) -> ConfigFingerprint | None:
        """Return a config fingerprint for the resolved config path."""
        if cfg is None:
            return None
        return ConfigFingerprint.from_resolved_path(cfg.resolve())

    def unwrap_optional_annotation(self, annotation: Any) -> Any:
        """Unwrap Optional[T] / T | None, but leave broader unions unchanged."""
        args = tuple(a for a in get_args(annotation) if a is not NoneType)
        if len(args) == 1:
            return args[0]
        return annotation

    def copy_runtime_mutable_fields(
        self,
        current_obj: Any,
        candidate_obj: Any,
        model_cls: type,
        changed_paths: list[str],
        prefix: str = "",
    ):
        """Copy only RuntimeMutable leaves from candidate_obj into current_obj."""
        hints = get_type_hints(model_cls, include_extras=True)
        for field_name in model_cls.model_fields:
            value = getattr(candidate_obj, field_name, None)
            current_value = getattr(current_obj, field_name, None)
            field_path = f"{prefix}.{field_name}" if prefix else field_name
            annotation = self.unwrap_optional_annotation(hints[field_name])

            if _has_runtime_mutable(model_cls, field_name):
                if current_value != value:
                    setattr(current_obj, field_name, value)
                    changed_paths.append(field_path)
                continue

            if (
                isinstance(annotation, type)
                and issubclass(annotation, BaseModel)
                and current_value is not None
                and value is not None
            ):
                self.copy_runtime_mutable_fields(
                    current_value, value, annotation, changed_paths, field_path
                )

    def reload_if_changed(self) -> list[str]:
        _log = log.logger("settings_reload")
        if _yaml_file is None:
            return []

        try:
            fingerprint = self.compute_fingerprint(_yaml_file)
            candidate = self.build_candidate()
        except Exception:
            _log.exception(f"Skipping config reload for {_yaml_file}")
            return []

        with self.lock:
            if fingerprint == self.config_fingerprint:
                return []

            if not isinstance(self.base_settings, Settings):
                self.base_settings = candidate
                self.config_fingerprint = fingerprint
                return []

            current_base = self.base_settings
            current_fingerprint = self.config_fingerprint

        updated = current_base.model_copy(deep=True)
        changed_paths: list[str] = []
        self.copy_runtime_mutable_fields(updated, candidate, Settings, changed_paths)

        with self.lock:
            if (
                self.base_settings is not current_base
                or self.config_fingerprint != current_fingerprint
            ):
                return []
            self.base_settings = updated
            self.config_fingerprint = fingerprint

        if changed_paths:
            _log.info(
                f"Reloaded runtime-mutable settings from {_yaml_file}: {', '.join(changed_paths)}"
            )
        else:
            _log.info(
                f"Config file {_yaml_file} changed but runtime-mutable settings were unchanged"
            )
        return changed_paths


settings_reloader = SettingsReloader()


def set_base_settings(
    inst: Settings,
    *,
    fingerprint: ConfigFingerprint | None = None,
    initialize_ld: bool = True,
) -> Settings:
    return settings_reloader.activate_base_settings(
        inst, fingerprint=fingerprint, initialize_ld=initialize_ld
    )


def reset_state_for_tests():
    settings_reloader.reset_for_tests()


def push_settings_override(inst: Settings):
    return settings_reloader.settings_override.set(inst)


def pop_settings_override(token):
    settings_reloader.settings_override.reset(token)


def reload_mutable_settings_if_changed() -> list[str]:
    return settings_reloader.reload_if_changed()


# the default config is ~/.config/dremioai/config.yaml, use it if it exists
def default_config() -> Path:
    _top = "dremioai"
    if (_top := find_spec(__name__)) and _top.name:
        _top = _top.name.split(".")[0]
    return (
        Path(environ.get("XDG_CONFIG_HOME", Path.home() / ".config"))
        / _top
        / "config.yaml"
    )


# configures the settings using the given config file and overwrites the global
# settings instance if force is True
def configure(cfg: Union[str, Path] = None, force=False) -> Settings:
    global _yaml_file
    if force and isinstance(settings_reloader.base_settings, Settings):
        old_settings = settings_reloader.base_settings
        old_yaml_file = _yaml_file
        old_fingerprint = settings_reloader.config_fingerprint
        try:
            settings_reloader.base_settings = None
            settings_reloader.config_fingerprint = None
            return configure(cfg, force=False)
        except Exception:
            # don't replace the old if there is an issue setting the new value
            settings_reloader.base_settings = old_settings
            _yaml_file = old_yaml_file
            settings_reloader.config_fingerprint = old_fingerprint
            raise

    if isinstance(cfg, str):
        cfg = Path(cfg)

    if cfg is None:
        cfg = default_config()

    if not cfg.exists():
        cfg.parent.mkdir(parents=True, exist_ok=True)
        cfg.touch()

    _yaml_file = cfg
    candidate = settings_reloader.build_candidate()
    return set_base_settings(
        candidate,
        fingerprint=settings_reloader.compute_fingerprint(cfg),
        initialize_ld=True,
    )


# Get the current settings instance if one has been configured. If not try
# to configure it using the default config file. If that fails, create a new
# empty settings instance.
def instance() -> Settings | None:
    override = settings_reloader.settings_override.get()
    if isinstance(override, Settings):
        return override
    with settings_reloader.lock:
        base_settings = settings_reloader.base_settings
    if not isinstance(base_settings, Settings):
        try:
            configure()  # use default config, if exists
        except FileNotFoundError:
            # no default config, create a new default one
            set_base_settings(Settings())
        with settings_reloader.lock:
            return settings_reloader.base_settings
    return base_settings


async def run_with(
    func: Callable,
    overrides: Optional[Dict[str, Any]] = {},
    args: Optional[List[Any]] = [],
    kw: Optional[Dict[str, Any]] = {},
) -> Any:
    async def _call():
        tok = push_settings_override(
            instance().model_copy(deep=True).with_overrides(overrides)
        )
        try:
            return await func(*args, **kw)
        finally:
            pop_settings_override(tok)

    return await _call()


def write_settings(
    cfg: Path = None, inst: Settings = None, dry_run: bool = False
) -> str | None:
    if cfg is None:
        cfg = default_config()

    if not isinstance(inst, Settings):
        inst = instance()

    d = inst.model_dump(
        exclude_none=True,
        mode="json",
        exclude_unset=True,
        by_alias=True,
        # never echo credentials on a dry run; only the real write needs the raw values
        context={Secret.REDACT_SECRETS: dry_run},
    )
    add_representer(
        str,
        lambda dumper, data: dumper.represent_scalar(
            "tag:yaml.org,2002:str", data, style=('"' if "@" in data else None)
        ),
    )
    if dry_run:
        return dump(d)

    if not cfg.exists() or not cfg.parent.exists():
        cfg.parent.mkdir(parents=True, exist_ok=True)

    with cfg.open("w") as f:
        dump(d, f)
