"""Relay's settings are checked when they are saved: a bad one used to be kept without a word and stop the next start."""

from unittest.mock import MagicMock

import pytest
import relay
from arc.settings import SettingsError, SettingsManager


@pytest.fixture
def settings(tmp_path):
    """The settings as relay.register() declares them."""

    (tmp_path / ".arc").mkdir()
    (tmp_path / ".arc" / "arc.toml").write_text('[project]\nname = "shop"\n')

    kernel = MagicMock(settings=SettingsManager(tmp_path / ".arc"), project_root=tmp_path)
    relay.register(kernel)
    return kernel.settings


def refused(settings, key, value):
    with pytest.raises(SettingsError, match=key) as error:
        settings.set(key, value)
    return str(error.value)


def test_each_limit_is_one_row_or_more(settings):
    for key in ("relay_list_default_limit", "relay_list_max_limit"):
        for value in ("0", "-5"):
            assert "it must be 1 or more" in refused(settings, key, value)
        assert "int" in refused(settings, key, "many")


def test_the_usual_limit_is_never_above_the_highest(settings):
    message = refused(settings, "relay_list_default_limit", "1001")
    assert "Change relay_list_max_limit first" in message
    assert "Change relay_list_default_limit first" in refused(settings, "relay_list_max_limit", "19")
    settings.set("relay_list_default_limit", "1000")  # the same is fine
    settings.set("relay_list_max_limit", "5000")
    settings.set("relay_list_default_limit", "2000")
    refused(settings, "relay_list_max_limit", "1999")
    with pytest.raises(SettingsError, match="Change relay_list_default_limit first"):
        settings.delete("relay_list_max_limit")  # 1000 again
    assert (settings.get("relay_list_default_limit"), settings.get("relay_list_max_limit")) == (2000, 5000)


def test_the_lock_timeout(settings):
    assert "0 means do not wait" in refused(settings, "relay_lock_timeout_seconds", "-1")
    refused(settings, "relay_lock_timeout_seconds", "nan")
    settings.set("relay_lock_timeout_seconds", "0")
    settings.set("relay_lock_timeout_seconds", "2.5")
    assert settings.get("relay_lock_timeout_seconds") == 2.5
