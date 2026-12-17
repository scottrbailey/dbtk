"""Tests for the encryption key file (~/.config/dbtk.key)."""

import base64
import os
import subprocess
import sys
from pathlib import Path
from typing import Any, List
from unittest.mock import MagicMock

import pytest
from cryptography.fernet import Fernet

import dbtk.config as config_module
from dbtk.config import ConfigManager

KEY = Fernet.generate_key().decode()
OTHER_KEY = Fernet.generate_key().decode()

posix_only = pytest.mark.skipif(os.name == 'nt', reason="POSIX permission checks")


@pytest.fixture
def key_path(tmp_path, monkeypatch) -> Path:
    """Point the key file at a temp dir, clear the env key and disable the keyring."""
    path = tmp_path / '.config' / 'dbtk.key'
    monkeypatch.setattr(config_module, '_key_file_path', lambda: path)
    monkeypatch.delenv('DBTK_ENCRYPTION_KEY', raising=False)
    monkeypatch.setattr(config_module, 'HAS_KEYRING', False)
    return path


@pytest.fixture
def manager() -> ConfigManager:
    return ConfigManager(Path(__file__).parent / 'test.yml')


def write_key(path: Path, key: str = KEY, mode: int = 0o600) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(key + '\n')
    os.chmod(str(path), mode)


def fake_keyring(monkeypatch, value: Any = None, error: Exception = None) -> MagicMock:
    """Install a mock keyring module."""
    kr = MagicMock()
    if error is not None:
        kr.get_password.side_effect = error
    else:
        kr.get_password.return_value = value
    monkeypatch.setattr(config_module, 'keyring', kr, raising=False)
    monkeypatch.setattr(config_module, 'HAS_KEYRING', True)
    return kr


# ---------------------------------------------------------------------------
# Lookup order
# ---------------------------------------------------------------------------

def test_default_path_is_under_config_dir(monkeypatch, tmp_path):
    monkeypatch.setattr(Path, 'home', classmethod(lambda cls: tmp_path))
    assert config_module._key_file_path() == tmp_path / '.config' / 'dbtk.key'


@posix_only
def test_key_file_used_when_no_env(key_path, manager):
    write_key(key_path)
    assert manager._get_encryption_key() == KEY.encode()


@posix_only
def test_env_wins_over_key_file(key_path, manager, monkeypatch):
    write_key(key_path)
    monkeypatch.setenv('DBTK_ENCRYPTION_KEY', OTHER_KEY)
    assert manager._get_encryption_key() == OTHER_KEY.encode()


@posix_only
def test_key_file_wins_over_keyring_without_touching_it(key_path, manager, monkeypatch):
    write_key(key_path)
    kr = fake_keyring(monkeypatch, value=OTHER_KEY)
    assert manager._get_encryption_key() == KEY.encode()
    kr.get_password.assert_not_called()


def test_keyring_used_when_no_key_file(key_path, manager, monkeypatch):
    fake_keyring(monkeypatch, value=OTHER_KEY)
    assert manager._get_encryption_key() == OTHER_KEY.encode()


@posix_only
def test_surrounding_whitespace_stripped(key_path, manager):
    write_key(key_path, key='  ' + KEY + '\r\n\n')
    assert manager._get_encryption_key() == KEY.encode()


@posix_only
def test_decrypt_with_key_file(key_path, manager):
    write_key(key_path)
    token = Fernet(KEY.encode()).encrypt(b'secret').decode()
    assert manager.decrypt_password(token) == 'secret'


def test_missing_everywhere_message_mentions_key_file(key_path, manager):
    with pytest.raises(ValueError) as exc:
        manager._get_encryption_key()
    msg = str(exc.value)
    assert str(key_path) in msg
    assert 'dbtk store-key --file' in msg
    assert 'keyring package not installed' in msg


# ---------------------------------------------------------------------------
# POSIX permission checks
# ---------------------------------------------------------------------------

@posix_only
@pytest.mark.parametrize('mode', [0o644, 0o640, 0o604, 0o660, 0o602])
def test_group_or_other_access_refused(key_path, manager, mode):
    write_key(key_path, mode=mode)
    with pytest.raises(PermissionError, match=r'chmod 600'):
        manager._get_encryption_key()


@posix_only
@pytest.mark.parametrize('mode', [0o600, 0o400])
def test_private_modes_accepted(key_path, manager, mode):
    write_key(key_path, mode=mode)
    assert manager._get_encryption_key() == KEY.encode()


@posix_only
def test_refused_file_does_not_fall_through_to_keyring(key_path, manager, monkeypatch):
    write_key(key_path, mode=0o644)
    kr = fake_keyring(monkeypatch, value=OTHER_KEY)
    with pytest.raises(PermissionError):
        manager._get_encryption_key()
    kr.get_password.assert_not_called()


@posix_only
def test_file_owned_by_someone_else_refused(key_path, manager, monkeypatch):
    write_key(key_path)
    owner = key_path.stat().st_uid
    monkeypatch.setattr(config_module.os, 'getuid', lambda: owner + 1)
    with pytest.raises(PermissionError, match=r'owned by uid'):
        manager._get_encryption_key()


@posix_only
def test_invalid_key_in_file_raises(key_path, manager):
    write_key(key_path, key='not-a-key')
    with pytest.raises(ValueError, match='does not contain a valid encryption key'):
        manager._get_encryption_key()


# ---------------------------------------------------------------------------
# Windows branch (exercised on any OS via _IS_WINDOWS)
# ---------------------------------------------------------------------------

@pytest.fixture
def windows(monkeypatch, tmp_path) -> Path:
    """Pretend to be Windows with USERPROFILE at tmp_path/profile."""
    profile = tmp_path / 'profile'
    profile.mkdir()
    monkeypatch.setattr(config_module, '_IS_WINDOWS', True)
    monkeypatch.setenv('USERPROFILE', str(profile))
    monkeypatch.setenv('USERNAME', 'scott')
    monkeypatch.setenv('USERDOMAIN', 'CAMPUS')
    monkeypatch.delenv('DBTK_ENCRYPTION_KEY', raising=False)
    monkeypatch.setattr(config_module, 'HAS_KEYRING', False)
    return profile


def test_windows_file_inside_profile_accepted_regardless_of_mode(windows, monkeypatch, manager):
    path = windows / '.config' / 'dbtk.key'
    write_key(path, mode=0o644)
    monkeypatch.setattr(config_module, '_key_file_path', lambda: path)
    assert manager._get_encryption_key() == KEY.encode()


def test_windows_file_outside_profile_refused(windows, tmp_path, monkeypatch, manager):
    path = tmp_path / 'shared' / '.config' / 'dbtk.key'
    write_key(path)
    monkeypatch.setattr(config_module, '_key_file_path', lambda: path)
    with pytest.raises(PermissionError, match='not inside your user profile'):
        manager._get_encryption_key()


def test_windows_without_userprofile_refused(windows, monkeypatch, manager):
    path = windows / '.config' / 'dbtk.key'
    write_key(path)
    monkeypatch.setattr(config_module, '_key_file_path', lambda: path)
    monkeypatch.delenv('USERPROFILE')
    with pytest.raises(PermissionError, match='USERPROFILE not set'):
        manager._get_encryption_key()


def test_windows_store_restricts_acl_with_icacls(windows, monkeypatch):
    path = windows / '.config' / 'dbtk.key'
    monkeypatch.setattr(config_module, '_key_file_path', lambda: path)
    calls: List[List[str]] = []

    def fake_run(cmd, **kwargs):
        calls.append(cmd)
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr(config_module.subprocess, 'run', fake_run)
    config_module.store_key(KEY, to_file=True)
    assert path.read_text().strip() == KEY
    assert calls == [['icacls', str(path), '/inheritance:r', '/grant:r', 'CAMPUS\\scott:F']]


@pytest.mark.parametrize('failure', ['exit', 'missing'])
def test_windows_icacls_failure_warns_and_keeps_file(windows, monkeypatch, caplog, failure):
    path = windows / '.config' / 'dbtk.key'
    monkeypatch.setattr(config_module, '_key_file_path', lambda: path)

    def fake_run(cmd, **kwargs):
        if failure == 'missing':
            raise FileNotFoundError('icacls')
        return subprocess.CompletedProcess(cmd, 5)

    monkeypatch.setattr(config_module.subprocess, 'run', fake_run)
    config_module.store_key(KEY, to_file=True)
    assert path.read_text().strip() == KEY
    assert 'Could not restrict permissions' in caplog.text


# ---------------------------------------------------------------------------
# store-key --file
# ---------------------------------------------------------------------------

@posix_only
def test_store_creates_private_file_with_generated_key(key_path):
    old_umask = os.umask(0)  # even a permissive umask must not loosen the file
    try:
        config_module.store_key(to_file=True)
    finally:
        os.umask(old_umask)
    assert key_path.stat().st_mode & 0o777 == 0o600
    assert config_module._valid_fernet(key_path.read_text().strip())


def test_store_refuses_to_overwrite_without_force(key_path, capsys):
    write_key(key_path, key=OTHER_KEY)
    config_module.store_key(KEY, to_file=True)
    assert key_path.read_text().strip() == OTHER_KEY
    assert 'Use --force to overwrite' in capsys.readouterr().out


@posix_only
def test_store_force_replaces_key_and_fixes_permissions(key_path):
    write_key(key_path, key=OTHER_KEY, mode=0o644)
    config_module.store_key(KEY, force=True, to_file=True)
    assert key_path.read_text().strip() == KEY
    assert key_path.stat().st_mode & 0o777 == 0o600
    assert list(key_path.parent.iterdir()) == [key_path]  # no temp file left


def test_store_force_cleans_stale_temp_file(key_path):
    write_key(key_path, key=OTHER_KEY)
    stale = key_path.with_name(f'.dbtk.key.tmp{os.getpid()}')
    stale.write_text('junk')
    config_module.store_key(KEY, force=True, to_file=True)
    assert key_path.read_text().strip() == KEY
    assert not stale.exists()


def test_store_rejects_invalid_key(key_path):
    with pytest.raises(ValueError, match='Invalid encryption key'):
        config_module.store_key('nope', to_file=True)
    assert not key_path.exists()


def test_cli_store_key_file_flag(key_path, monkeypatch):
    from dbtk import cli
    # A Fernet key can start with '-', which argparse reads as an option, so
    # use one that does and pass it after '--'.
    dash_key = base64.urlsafe_b64encode(b'\xf8' + bytes(31)).decode()
    assert dash_key.startswith('-')
    monkeypatch.setattr(sys, 'argv', ['dbtk', 'store-key', '--file', '--', dash_key])
    cli.main()
    assert key_path.read_text().strip() == dash_key


def test_keyring_store_without_keyring_suggests_file(key_path):
    with pytest.raises(ValueError, match='store-key --file'):
        config_module.store_key(KEY)


# ---------------------------------------------------------------------------
# Key generation never yields a leading '-'
# ---------------------------------------------------------------------------

def key_from(first_byte: int, rest: bytes = bytes(31)) -> bytes:
    return base64.urlsafe_b64encode(bytes([first_byte]) + rest)


def test_generated_key_regenerates_until_no_leading_dash(monkeypatch):
    dash1, dash2, good = key_from(0xF8), key_from(0xFB), key_from(0x00)
    assert dash1.startswith(b'-') and dash2.startswith(b'-')
    gen = MagicMock(side_effect=[dash1, dash2, good])
    monkeypatch.setattr(config_module.Fernet, 'generate_key', gen)
    assert config_module._generate_encryption_key() == good.decode()
    assert gen.call_count == 3


def test_generated_key_keeps_dash_after_first_char(monkeypatch):
    middle_dash = key_from(0x00, rest=b'\xf8' * 31)
    assert not middle_dash.startswith(b'-') and b'-' in middle_dash
    monkeypatch.setattr(config_module.Fernet, 'generate_key', MagicMock(return_value=middle_dash))
    assert config_module._generate_encryption_key() == middle_dash.decode()


def test_generated_keys_are_valid_and_never_start_with_dash():
    keys = [config_module._generate_encryption_key() for _ in range(2000)]
    assert not any(k.startswith('-') for k in keys)
    assert all(config_module._valid_fernet(k) for k in keys[:50])


# ---------------------------------------------------------------------------
# diagnose_config
# ---------------------------------------------------------------------------

def diagnose() -> List[str]:
    return [f"{status} {msg}" for status, msg in
            config_module.diagnose_config(str(Path(__file__).parent / 'test.yml'))]


@posix_only
def test_diagnose_reports_key_file_in_use(key_path):
    write_key(key_path)
    lines = diagnose()
    assert f"✓ Key file set: {key_path}" in lines
    assert "✓ Key file valid" in lines
    assert "✓ Using key from: key file" in lines


@posix_only
def test_diagnose_reports_refused_key_file(key_path, monkeypatch):
    write_key(key_path, mode=0o644)
    fake_keyring(monkeypatch, value=KEY)
    lines = diagnose()
    assert any(line.startswith("✗ Key file refused:") for line in lines)
    assert "✗ No usable key: fix or remove the key file" in lines
    assert not any(line.startswith("✓ Using key from") for line in lines)


@posix_only
def test_diagnose_reports_mismatch(key_path, monkeypatch):
    write_key(key_path)
    monkeypatch.setenv('DBTK_ENCRYPTION_KEY', OTHER_KEY)
    lines = diagnose()
    assert "✓ Using key from: env" in lines
    assert "✗ KEYS MISMATCH (env, key file)" in lines


@posix_only
def test_diagnose_reports_matching_sources(key_path, monkeypatch):
    write_key(key_path)
    fake_keyring(monkeypatch, value=KEY)
    assert "✓ Keys match (key file, keyring)" in diagnose()


def test_diagnose_survives_broken_keyring(key_path, monkeypatch):
    fake_keyring(monkeypatch, error=RuntimeError('no Secret Service'))
    lines = diagnose()
    assert "? Keyring not accessible: no Secret Service" in lines
    assert f"? No key file ({key_path})" in lines
