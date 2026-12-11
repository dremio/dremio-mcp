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

import asyncio
import os
import uuid

import pydantic
import pytest
import yaml
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from pydantic_core import ValidationError

from dremioai.config import settings
from dremioai.config.tools import ToolType
from dremioai.tools.tools import get_tools


def test_configure_with_no_file_works(mock_config_dir):
    s = settings.instance()
    assert settings.instance() is not None
    settings.configure(force=True)
    assert settings.instance() is not None
    assert settings.instance() is not s


def test_configure_creates_default_config(mock_config_dir):
    """Test that configure creates the default config file if it doesn't exist"""
    default_path = mock_config_dir / "dremioai" / "config.yaml"
    assert default_path == settings.default_config()
    assert not default_path.exists()
    # Call configure with no arguments (should use default path)
    settings.configure()
    # Check that the default config file was created
    assert default_path.exists()
    assert settings.instance() is not None and settings.instance().dremio is None


def test_create_default_config(mock_config_dir):
    uri = settings.DremioCloudUri.PRODEMEA.value
    pat = "test-pat"
    project_id = uuid.uuid4()
    mode = ToolType.FOR_DATA_PATTERNS
    settings.configure(force=True)
    settings.set_base_settings(
        settings.instance().model_validate(
            {
                "dremio": {
                    "uri": uri,
                    "pat": pat,
                    "project_id": project_id,
                },
                "tools": {"server_mode": mode.name},
            }
        )
    )
    settings.write_settings()
    assert settings.default_config().exists()
    settings.configure(force=True)
    dremio = settings.instance().dremio
    assert (
        dremio.uri == "https://api.eu.dremio.cloud"
        and dremio.pat == pat
        and dremio.project_id == str(project_id)
    )
    tools = settings.instance().tools
    assert tools.server_mode == mode


def test_pat_exchange_enabled_by_default():
    dremio = settings.Dremio(uri="https://api.dremio.cloud")
    assert dremio.implicit_pat_exchange is True


async def _read_runtime_settings():
    cfg = settings.instance()
    return (
        cfg.log_level,
        cfg.dremio.enable_search,
        cfg.dremio.api.polling_interval,
    )


async def _read_runtime_settings_after_event(
    started: asyncio.Event, release: asyncio.Event
):
    started.set()
    await release.wait()
    return await _read_runtime_settings()


@pytest.mark.asyncio
async def test_run_with_keeps_overrides_request_scoped():
    base = settings.Settings.model_validate(
        {
            "log_level": "INFO",
            "dremio": {
                "uri": "https://test.dremio.cloud",
                "pat": "test-pat",
                "enable_search": False,
                "api": {"polling_interval": 1.0},
            },
        }
    )
    settings.set_base_settings(base)

    original = await _read_runtime_settings()
    overridden = await settings.run_with(
        _read_runtime_settings,
        overrides={
            "log_level": "DEBUG",
            "dremio.enable_search": True,
            "dremio.api.polling_interval": 3.5,
        },
    )

    assert overridden == ("DEBUG", True, 3.5)
    assert await _read_runtime_settings() == original


@pytest.mark.asyncio
async def test_run_with_keeps_overrides_request_scoped_under_concurrency():
    base = settings.Settings.model_validate(
        {
            "log_level": "INFO",
            "dremio": {
                "uri": "https://test.dremio.cloud",
                "pat": "test-pat",
                "enable_search": False,
                "api": {"polling_interval": 1.0},
            },
        }
    )
    settings.set_base_settings(base)

    started_one = asyncio.Event()
    started_two = asyncio.Event()
    release = asyncio.Event()

    override_one = asyncio.create_task(
        settings.run_with(
            _read_runtime_settings_after_event,
            overrides={
                "log_level": "DEBUG",
                "dremio.enable_search": True,
                "dremio.api.polling_interval": 3.5,
            },
            args=[started_one, release],
        )
    )
    override_two = asyncio.create_task(
        settings.run_with(
            _read_runtime_settings_after_event,
            overrides={
                "log_level": "ERROR",
                "dremio.enable_search": False,
                "dremio.api.polling_interval": 9.0,
            },
            args=[started_two, release],
        )
    )

    await asyncio.gather(started_one.wait(), started_two.wait())
    base_read = await _read_runtime_settings()
    release.set()

    result_one, result_two = await asyncio.gather(override_one, override_two)

    assert base_read == ("INFO", False, 1.0)
    assert result_one == ("DEBUG", True, 3.5)
    assert result_two == ("ERROR", False, 9.0)
    assert await _read_runtime_settings() == ("INFO", False, 1.0)


def test_reload_mutable_settings_if_changed_updates_runtime_mutable_only(tmp_path):
    cfg = tmp_path / "config.yaml"
    cfg.write_text(
        yaml.safe_dump(
            {
                "log_level": "INFO",
                "loggers": ["initial.logger"],
                "dremio": {
                    "uri": "https://one.dremio.cloud",
                    "pat": "test-pat",
                    "enable_search": False,
                    "allow_dml": False,
                    "api": {
                        "polling_interval": 1.0,
                        "http_retry": {"max_retries": 5},
                    },
                },
            }
        )
    )

    settings.configure(cfg)

    cfg.write_text(
        yaml.safe_dump(
            {
                "log_level": "DEBUG",
                "loggers": ["updated.logger"],
                "dremio": {
                    "uri": "https://two.dremio.cloud",
                    "pat": "changed-pat",
                    "enable_search": True,
                    "allow_dml": True,
                    "api": {
                        "polling_interval": 9.0,
                        "http_retry": {"max_retries": 11},
                    },
                },
            }
        )
    )

    changed = settings.reload_mutable_settings_if_changed()

    assert changed == [
        "log_level",
        "loggers",
        "dremio.enable_search",
        "dremio.allow_dml",
        "dremio.api.http_retry.max_retries",
        "dremio.api.polling_interval",
    ]
    assert settings.instance().log_level == "DEBUG"
    assert settings.instance().loggers == ["updated.logger"]
    assert settings.instance().dremio.enable_search is True
    assert settings.instance().dremio.allow_dml is True
    assert settings.instance().dremio.api.http_retry.max_retries == 11
    assert settings.instance().dremio.api.polling_interval == 9.0
    assert settings.instance().dremio.uri == "https://one.dremio.cloud"
    assert settings.instance().dremio.pat == "test-pat"


def test_reload_mutable_settings_if_changed_preserves_base_on_invalid_yaml(tmp_path):
    cfg = tmp_path / "config.yaml"
    cfg.write_text(
        yaml.safe_dump(
            {
                "log_level": "INFO",
                "dremio": {"uri": "https://test.dremio.cloud", "pat": "test-pat"},
            }
        )
    )
    settings.configure(cfg)

    before = settings.instance().model_copy(deep=True)
    cfg.write_text("dremio: [")

    changed = settings.reload_mutable_settings_if_changed()

    assert changed == []
    assert settings.instance().model_dump() == before.model_dump()


def test_reload_mutable_settings_if_changed_ignores_non_mutable_changes(tmp_path):
    cfg = tmp_path / "config.yaml"
    cfg.write_text(
        yaml.safe_dump(
            {
                "log_level": "INFO",
                "dremio": {"uri": "https://one.dremio.cloud", "pat": "test-pat"},
            }
        )
    )
    settings.configure(cfg)

    cfg.write_text(
        yaml.safe_dump(
            {
                "log_level": "INFO",
                "dremio": {"uri": "https://two.dremio.cloud", "pat": "changed-pat"},
            }
        )
    )

    changed = settings.reload_mutable_settings_if_changed()

    assert changed == []
    assert settings.instance().dremio.uri == "https://one.dremio.cloud"
    assert settings.instance().dremio.pat == "test-pat"


def test_reload_mutable_settings_if_changed_does_not_materialize_missing_subtree(
    tmp_path,
):
    cfg = tmp_path / "config.yaml"
    cfg.write_text(yaml.safe_dump({"log_level": "INFO"}))
    settings.configure(cfg)

    cfg.write_text(
        yaml.safe_dump(
            {
                "log_level": "INFO",
                "dremio": {
                    "uri": "https://later.dremio.cloud",
                    "pat": "later-pat",
                    "allow_dml": True,
                    "api": {"polling_interval": 7.0},
                },
            }
        )
    )

    changed = settings.reload_mutable_settings_if_changed()

    assert changed == []
    assert settings.instance().dremio is None


def test_reload_mutable_settings_if_changed_keeps_tools_server_mode_startup_only(
    tmp_path,
):
    cfg = tmp_path / "config.yaml"
    cfg.write_text(
        yaml.safe_dump(
            {
                "log_level": "INFO",
                "dremio": {"uri": "https://one.dremio.cloud", "pat": "test-pat"},
                "tools": {"server_mode": ToolType.FOR_SELF.name},
            }
        )
    )
    settings.configure(cfg)

    before_mode = settings.instance().tools.server_mode
    before_tools = {tool.__name__ for tool in get_tools(For=before_mode)}

    cfg.write_text(
        yaml.safe_dump(
            {
                "log_level": "DEBUG",
                "dremio": {"uri": "https://one.dremio.cloud", "pat": "test-pat"},
                "tools": {"server_mode": ToolType.FOR_DATA_PATTERNS.name},
            }
        )
    )

    changed = settings.reload_mutable_settings_if_changed()
    after_mode = settings.instance().tools.server_mode
    after_tools = {tool.__name__ for tool in get_tools(For=after_mode)}

    assert changed == ["log_level"]
    assert after_mode == before_mode
    assert after_tools == before_tools


@pytest.mark.parametrize(
    "name,value",
    [
        (name, value)
        for name in ("enable_search", "enable_experimental")
        for value in (True, False)
    ],
)
def test_experimental_rename(name: str, value: bool):
    d = settings.Dremio.model_validate(
        {name: value, "uri": "https://foo", "pat": "bar"}
    )
    assert d.enable_search == value


@pytest.mark.parametrize(
    "project_id,error",
    [
        pytest.param(str(uuid.uuid4()), False, id="valid project id"),
        pytest.param(None, False, id="no project id"),
        pytest.param("asdfsa safsa", True, id="invalid project id"),
        pytest.param(str(uuid.uuid4())[:-1] + "a", True, id="invalid project id"),
        pytest.param("DREMIO_DYNAMIC", False, id="dynamic project id"),
    ],
)
def test_projects(project_id: str | None, error: bool):
    val = {"uri": "https://foo", "project_id": project_id}
    if error:
        try:
            settings.Dremio.model_validate(val)
            assert False
        except:
            pass
    else:
        d = settings.Dremio.model_validate(val)
        assert d.project_id == project_id or d.project_id is None and project_id is None


def test_env_file(mock_config_dir):
    try:
        os.environ["DREMIOAI_DREMIO__URI"] = "https://foo"
        os.environ["DREMIOAI_DREMIO__PAT"] = "bar"
        os.environ["DREMIOAI_TOOLS__SERVER_MODE"] = "FOR_DATA_PATTERNS"
        settings.configure(force=True)
        assert settings.instance().dremio.uri == "https://foo"
        assert settings.instance().dremio.pat == "bar"
        assert settings.instance().tools.server_mode == ToolType.FOR_DATA_PATTERNS
    finally:
        os.environ.pop("DREMIOAI_DREMIO__URI", None)
        os.environ.pop("DREMIOAI_DREMIO__PAT", None)
        os.environ.pop("DREMIOAI_TOOLS__SERVER_MODE", None)


@pytest.mark.parametrize(
    "uri,project_id,issuer,error,iss_override",
    [
        pytest.param(
            uri,
            project_id,
            iss,
            project_id is None,
            iss_override,
            id=f"{label} with {plabel}",
        )
        for uri, iss, label in (
            ("https://foo", "https://foo", "custom-uri"),
            ("https://api.dremio.cloud", "https://login.dremio.cloud", "prod"),
            (
                "https://api.eu.dremio.cloud",
                "https://login.eu.dremio.cloud",
                "prodemea",
            ),
            ("https://api.dev.dremio.site", "https://login.dev.dremio.site", "dev"),
        )
        for project_id, plabel in (
            (None, "no-project-id"),
            ("DREMIO_DYNAMIC", "dynamic-project-id"),
            (str(uuid.uuid4()), "project-id"),
        )
        for iss_override in (None, "https://my-override")
    ],
)
def test_auth_urls(
    uri: str, project_id: str | None, issuer: str, error: bool, iss_override: str | None
):
    d = settings.Dremio.model_validate(
        {
            "uri": uri,
            "project_id": project_id,
            "auth_issuer_uri_override": (
                iss_override if iss_override and not error else None
            ),
        }
    )
    if iss_override:
        issuer = iss_override
    auth = (
        (
            f"{issuer}/oauth/authorize",
            f"{issuer}/oauth/token",
            f"{issuer}/oauth/register",
        )
        if not error
        else None
    )
    issuer = issuer if not error else None
    assert d.auth_issuer_uri == issuer
    assert d.auth_endpoints == auth


@pytest.mark.parametrize("sdk_key", ["sdk-env-key-12345", "sdk-env-key-67890"])
def test_launchdarkly_sdk_key_from_env(monkeypatch, sdk_key):
    monkeypatch.setenv("DREMIOAI_LAUNCHDARKLY__SDK_KEY", sdk_key)

    s = settings.Settings.model_validate(
        {
            "dremio": {
                "uri": "https://test.dremio.cloud",
                "pat": "test-pat",
            }
        }
    )

    assert s.launchdarkly.sdk_key == sdk_key
    assert s.launchdarkly.enabled is True


def test_launchdarkly_sdk_key_from_file(tmp_path):
    """Test that LaunchDarkly SDK key can be loaded from a file."""
    sdk_key_file = tmp_path / "sdk_key.txt"
    sdk_key_file.write_text("sdk-file-key-abcdef")

    s = settings.Settings.model_validate(
        {"launchdarkly": {"sdk_key": f"@{sdk_key_file}"}}
    )

    assert s.launchdarkly.sdk_key == "sdk-file-key-abcdef"
    assert s.launchdarkly.enabled is True


def test_launchdarkly_defaults():
    """Test that LaunchDarkly has correct default values."""
    s = settings.Settings.model_validate({})

    assert s.launchdarkly is not None
    assert s.launchdarkly.sdk_key is None
    assert s.launchdarkly.enabled is False


def test_dremio_get_without_launchdarkly():
    """Test that get() returns config value when LaunchDarkly is not configured."""
    s = settings.Settings.model_validate(
        {
            "dremio": {
                "uri": "https://test.dremio.cloud",
                "pat": "test-pat",
                "allow_dml": True,
            }
        }
    )

    assert s.dremio.get("allow_dml") is True


def test_dremio_get_with_launchdarkly_disabled():
    """Test that get() returns config value when LaunchDarkly is disabled."""
    s = settings.Settings.model_validate(
        {
            "dremio": {
                "uri": "https://test.dremio.cloud",
                "pat": "test-pat",
                "enable_search": True,
            }
        }
    )

    assert s.dremio.get("enable_search") is True


def test_dremio_enable_search_fallback():
    """Test that enable_search returns config value when LD is disabled."""
    s = settings.Settings.model_validate(
        {
            "dremio": {
                "uri": "https://test.dremio.cloud",
                "pat": "test-pat",
                "enable_search": True,
            }
        }
    )

    assert s.dremio.enable_search is True
    assert s.dremio.get("enable_search") is True


def test_dremio_allow_dml_fallback():
    """Test that allow_dml returns config value when LD is disabled."""
    s = settings.Settings.model_validate(
        {
            "dremio": {
                "uri": "https://test.dremio.cloud",
                "pat": "test-pat",
                "allow_dml": True,
            }
        }
    )

    assert s.dremio.allow_dml is True
    assert s.dremio.get("allow_dml") is True


SECRET_PAT = "super-secret-pat-value"


def _settings_with_pat(pat: str) -> settings.Settings:
    return settings.Settings.model_validate(
        {
            "dremio": {"uri": "https://api.dremio.cloud", "pat": pat},
            "tools": {"server_mode": ToolType.FOR_DATA_PATTERNS.name},
        }
    )


def test_write_settings_dry_run_redacts_inline_pat():
    out = settings.write_settings(inst=_settings_with_pat(SECRET_PAT), dry_run=True)
    assert SECRET_PAT not in out
    assert settings.Secret.REDACTED in out


def test_write_settings_dry_run_keeps_pat_file_reference():
    out = settings.write_settings(
        inst=_settings_with_pat("@/path/to/token"), dry_run=True
    )
    assert "@/path/to/token" in out
    assert settings.Secret.REDACTED not in out


def test_write_settings_still_persists_raw_pat(tmp_path):
    cfg = tmp_path / "config.yaml"
    settings.write_settings(cfg=cfg, inst=_settings_with_pat(SECRET_PAT))
    assert SECRET_PAT in cfg.read_text()


def test_config_create_dry_run_never_prints_pat(mock_config_dir):
    from typer.testing import CliRunner
    from dremioai.servers import mcp as mcp_server

    result = CliRunner().invoke(
        mcp_server.ty,
        [
            "config", "create", "dremioai",
            "--uri", "https://api.dremio.cloud",
            "--pat", SECRET_PAT,
            "--dry-run",
        ],
    )
    assert result.exit_code == 0, result.output
    assert SECRET_PAT not in result.output


def test_config_list_never_prints_pat(mock_config_dir):
    from typer.testing import CliRunner
    from dremioai.servers import mcp as mcp_server

    settings.write_settings(
        cfg=settings.default_config(), inst=_settings_with_pat(SECRET_PAT)
    )
    result = CliRunner().invoke(mcp_server.ty, ["config", "list", "--type", "dremioai"])
    assert result.exit_code == 0, result.output
    assert SECRET_PAT not in result.output
    assert settings.Secret.REDACTED in result.output


def test_write_settings_dry_run_redacts_all_secret_fields():
    s = settings.Settings.model_validate(
        {
            "dremio": {
                "uri": "https://api.dremio.cloud",
                "pat": SECRET_PAT,
                "oauth2": {"client_id": "cid", "refresh_token": "secret-refresh"},
            },
            "launchdarkly": {"sdk_key": "secret-sdk-key"},
            "tools": {"server_mode": ToolType.FOR_DATA_PATTERNS.name},
        }
    )
    out = settings.write_settings(inst=s, dry_run=True)
    for secret in (SECRET_PAT, "secret-refresh", "secret-sdk-key"):
        assert secret not in out
    assert out.count(settings.Secret.REDACTED) == 3
    assert "cid" in out
