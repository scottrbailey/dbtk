# dbtk/config.py
"""
Configuration management for database connections.
Supports YAML configuration files with optional password encryption and global settings.
"""

import os
import subprocess
from textwrap import dedent
import logging
from pathlib import Path
from typing import Dict, Any, Optional, List, Tuple, Union
from cryptography.fernet import Fernet
from .defaults import settings # noqa: F401
from .database import Database, _get_params_for_database
from .cursors import Cursor

try:
    import yaml
except ImportError:
    raise ImportError("PyYAML is required. Install with: pip install PyYAML")

try:
    import keyring
    HAS_KEYRING = True
except ImportError:
    HAS_KEYRING = False

logger = logging.getLogger(__name__)

# Module-level so tests can exercise the Windows branch on POSIX (patching
# os.name itself breaks pathlib).
_IS_WINDOWS = os.name == 'nt'


def _key_file_path() -> Path:
    """Path of the encryption key file: ``~/.config/dbtk.key`` for the user running the process."""
    return Path.home() / '.config' / 'dbtk.key'


def _check_key_file_permissions(path: Path) -> None:
    """Refuse a key file that isn't private to the current user.

    POSIX: the file must be owned by the current user and have no group or
    other permissions (like SSH private keys). Windows: mode bits don't
    reflect NTFS ACLs, so instead the file must be inside the user's profile
    (``USERPROFILE``), whose ACLs are private by default; ACLs are not
    checked.

    Raises
    ------
    PermissionError
        If the file fails the check, with a message saying how to fix it.
    """
    if _IS_WINDOWS:
        profile = os.environ.get('USERPROFILE')
        try:
            if not profile:
                raise ValueError
            Path(os.path.normcase(str(path.resolve()))).relative_to(
                os.path.normcase(str(Path(profile).resolve())))
        except ValueError:
            raise PermissionError(
                f"Key file {path} is not inside your user profile ({profile or 'USERPROFILE not set'}). "
                f"DBTK only reads a key file from the profile, whose permissions are private by default. "
                f"Check whether HOME is set to another location."
            )
        return

    st = path.stat()
    uid = os.getuid()
    if st.st_uid != uid:
        raise PermissionError(
            f"Key file {path} is owned by uid {st.st_uid}, not the current user (uid {uid}). "
            f"Only a key file you own is used."
        )
    if st.st_mode & 0o077:
        raise PermissionError(
            f"Key file {path} is accessible by other users (mode {oct(st.st_mode & 0o777)}). "
            f"Run: chmod 600 {path}"
        )


def _read_key_file(path: Path) -> Optional[str]:
    """Return the key stored in ``path``, or None if the file doesn't exist.

    Raises
    ------
    PermissionError
        If the file isn't private to the current user.
    ValueError
        If the file doesn't hold a valid Fernet key.
    """
    if not path.is_file():
        return None
    _check_key_file_permissions(path)
    key = path.read_text(encoding='ascii').strip()
    if not _valid_fernet(key):
        raise ValueError(f"Key file {path} does not contain a valid encryption key")
    return key


def _restrict_windows_acl(path: Path) -> None:
    """Best effort: make ``path`` readable only by the current Windows user.

    Removes inherited permissions and grants full control to the current user
    only, with ``icacls``. Only its exit code is checked (its output is
    localized). On failure the file is kept and a warning is logged.
    """
    user = os.environ.get('USERNAME', '')
    domain = os.environ.get('USERDOMAIN', '')
    principal = f"{domain}\\{user}" if domain else user
    try:
        result = subprocess.run(
            ['icacls', str(path), '/inheritance:r', '/grant:r', f"{principal}:F"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        ok = result.returncode == 0
    except OSError:
        ok = False
    if not ok:
        logger.warning(
            f"Could not restrict permissions on {path} with icacls; it keeps the permissions "
            f"inherited from your profile. Check them with: icacls \"{path}\""
        )


def _write_key_file(path: Path, key: str, force: bool) -> bool:
    """Write ``key`` to ``path`` so it is never readable by other users.

    The file is created with mode 0o600 (``O_EXCL``, so an existing file is
    never truncated). With ``force``, the key is written to a temporary file
    and moved into place, so a key file always exists and the new one gets
    fresh permissions.

    Returns
    -------
    bool
        True if the key was written; False if a key file already exists and
        ``force`` is False.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    target = path.with_name(f".{path.name}.tmp{os.getpid()}") if force else path
    if force and target.exists():
        target.unlink()  # left behind by an earlier crashed run with this pid
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, 'O_BINARY', 0)
    try:
        fd = os.open(str(target), flags, 0o600)
    except FileExistsError:
        return False
    try:
        with os.fdopen(fd, 'wb') as f:
            f.write(key.encode('ascii') + b'\n')
        if _IS_WINDOWS:
            _restrict_windows_acl(target)
        if force:
            os.replace(str(target), str(path))
    except Exception:
        if force and target.exists():
            target.unlink()
        raise
    return True


def _expand_env_var(value: str) -> str:
    """
    Expand environment variable reference with optional default.

    Syntax:
        ${VAR_NAME} - required, raises ValueError if not set
        ${VAR_NAME:default} - use default if VAR_NAME not set
        ${VAR_NAME:} - use empty string if VAR_NAME not set

    Args:
        value: String potentially containing ${VAR} or ${VAR:default}

    Returns:
        Expanded value, or original value if not an env var reference

    Raises:
        ValueError: If env var not set and no default provided
    """
    if not (isinstance(value, str) and value.startswith('${') and value.endswith('}')):
        return value

    content = value[2:-1]  # Strip ${ and }

    if ':' in content:
        var_name, default = content.split(':', 1)
        return os.environ.get(var_name, default)
    else:
        result = os.environ.get(content)
        if result is None:
            raise ValueError(f"Environment variable {content} not set")
        return result


def _expand_env_vars(value: Any) -> Any:
    """Recursively expand env var references in strings and dicts."""
    if isinstance(value, str):
        return _expand_env_var(value)
    if isinstance(value, dict):
        return {k: _expand_env_vars(v) for k, v in value.items()}
    return value


def _ensure_sample_config():
    """Copy sample config to ~/.config if no config exists and sample doesn't exist there."""
    import shutil

    # Define paths
    user_config_dir = Path.home() / '.config'
    user_config_file = user_config_dir / 'dbtk.yml'

    # If user config already exists, nothing to do
    if user_config_file.exists():
        return

    # Find sample config in package
    package_dir = Path(__file__).parent
    sample_config = package_dir / 'dbtk_sample.yml'
    sample_target = user_config_dir / 'dbtk_sample.yml'

    if not sample_config.exists():
        return  # No sample to copy

    try:
        # Create ~/.config if it doesn't exist
        user_config_dir.mkdir(parents=True, exist_ok=True)

        # Copy sample config
        shutil.copy(sample_config, sample_target)
        logger.info(f"Created sample config at {sample_target}")
        import sys
        print(f"Created sample DBTK config at {sample_target}", file=sys.stderr)

    except Exception as e:
        logger.debug(f"Could not create sample config: {e}")
        # Don't fail - just continue without config


def diagnose_config(config_file: Optional[str] = None) -> List[Tuple[str, str]]:
    """Full config health check using a real ConfigManager instance."""
    results = []

    # 1. Spin up a REAL manager — handles path, sample creation, everything
    try:
        mgr = ConfigManager(config_file)
        results.append(('✓', f"Config loaded: {mgr.config_file}"))
    except Exception as e:
        results.append(('✗', f"Config failed: {e}"))
        return results

    # 2. Deps
    results.append(('✓', "keyring ready") if HAS_KEYRING else ('?', "keyring optional"))

    # 3. Keys — safe peek, no decrypt
    env_key = os.getenv('DBTK_ENCRYPTION_KEY')
    keyring_key = None
    keyring_error = None
    if HAS_KEYRING:
        try:
            keyring_key = keyring.get_password('dbtk', 'encryption_key')
        except Exception as e:  # e.g. no Secret Service on a headless server
            keyring_error = e

    if env_key:
        results.append(('✓', "DBTK_ENCRYPTION_KEY set"))
        results.append(('✓', "Env key valid") if _valid_fernet(env_key) else ('✗', "Env key invalid"))
    else:
        results.append(('?', "No env key"))

    key_file = _key_file_path()
    file_key = None
    file_unusable = False
    if key_file.is_file():
        try:
            file_key = _read_key_file(key_file)
            results.append(('✓', f"Key file set: {key_file}"))
            results.append(('✓', "Key file valid"))
        except PermissionError as e:
            file_unusable = True
            results.append(('✗', f"Key file refused: {e}"))
        except ValueError:
            file_unusable = True
            results.append(('✓', f"Key file set: {key_file}"))
            results.append(('✗', "Key file invalid"))
    else:
        results.append(('?', f"No key file ({key_file})"))

    if keyring_error is not None:
        results.append(('?', f"Keyring not accessible: {keyring_error}"))
    elif keyring_key:
        results.append(('✓', "Keyring key set"))
        results.append(('✓', "Keyring key valid") if _valid_fernet(keyring_key) else ('✗', "Keyring key invalid"))
    elif HAS_KEYRING:
        results.append(('?', "Keyring empty"))

    sources = [(name, key) for name, key in
               (('env', env_key), ('key file', file_key), ('keyring', keyring_key)) if key]
    if file_unusable and not env_key:
        # lookup stops at an unusable key file rather than falling through to the keyring
        results.append(('✗', "No usable key: fix or remove the key file"))
    elif sources:
        results.append(('✓', f"Using key from: {sources[0][0]}"))
    if len(sources) > 1:
        names = ', '.join(name for name, _ in sources)
        if len({key for _, key in sources}) == 1:
            results.append(('✓', f"Keys match ({names})"))
        else:
            results.append(('✗', f"KEYS MISMATCH ({names})"))

    # 4. Encrypted passwords? — ask the manager, not the file
    enc_count = sum(
        1 for c in mgr.config.get('connections', {}).values()
        if 'encrypted_password' in c
    ) + sum(
        1 for p in mgr.config.get('passwords', {}).values()
        if 'encrypted_password' in p
    )

    results.append(('✓', f"{enc_count} encrypted passwords") if enc_count else ('✓', "No encrypted passwords"))

    # 5. Unencrypted passwords
    uenc_count = sum(
        1 for c in mgr.config.get('connections', {}).values()
        if 'password' in c and not(c.get('password', '').startswith('${'))
    ) + sum(
        1 for p in mgr.config.get('passwords', {}).values()
        if 'password' in p and not(p.get('password', '').startswith('${'))
    )
    results.append(("✗", f"{uenc_count} unencrypted passwords! (run `dbtk encrypt-config` to fix)") \
                       if uenc_count else ('✓', "No unencrypted passwords"))
    return results


def _valid_fernet(key: str) -> bool:
    try:
        Fernet(key.encode())
        return True
    except Exception:
        return False


class ConfigManager:
    """
    Manage DBTK configuration from YAML files.

    ConfigManager handles loading and parsing YAML configuration files that define
    database connections, encrypted passwords, and global settings. It searches for
    configuration files in standard locations, validates the structure, and provides
    methods for accessing connections and passwords.

    The manager supports encrypted passwords using Fernet symmetric encryption,
    environment variable substitution, and automatic sample config generation for
    new users.

    Configuration File Structure
    ----------------------------
    ::

        # dbtk.yml
        settings:
          default_timezone: UTC
          default_country: US
          default_paramstyle: named

        connections:
          my_db:
            type: postgres
            host: localhost
            database: myapp
            user: admin
            encrypted_password: gAAAAABh...

        passwords:
          api_key:
            encrypted_password: gAAAAABh...
            description: API key for external service

    Configuration Locations
    -----------------------
    ConfigManager searches for configuration files in this order:

    1. File specified in config_file parameter
    2. ``./dbtk.yml`` (current directory)
    3. ``./dbtk.yaml`` (current directory)
    4. ``~/.config/dbtk.yml`` (user config directory)
    5. ``~/.config/dbtk.yaml`` (user config directory)

    If no config is found, creates a sample config at ``~/.config/dbtk_sample.yml``.

    Parameters
    ----------
    config_file : str or Path, optional
        Path to YAML config file. If None, searches standard locations.

    Attributes
    ----------
    config_file : Path
        Path to the loaded configuration file
    config : dict
        Parsed configuration dictionary

    Example
    -------
    ::

        from dbtk.config import ConfigManager

        # Load from default location
        config_mgr = ConfigManager()

        # Access connection settings
        conn_params = config_mgr.get_connection('production_db')

        # Get encrypted password
        api_key = config_mgr.get_password('external_api')

        # Load specific config file
        config_mgr = ConfigManager('/path/to/custom.yml')

    See Also
    --------
    dbtk.connect : Connect to database using config
    generate_encryption_key : Create encryption key for passwords
    encrypt_config_file : Encrypt passwords in config file

    Notes
    -----
    * YAML files must have .yml or .yaml extension
    * Connections require 'type' field (postgres, oracle, mysql, etc.)
    * Encrypted passwords require DBTK_ENCRYPTION_KEY environment variable
    * Environment variables can be used with ${VAR_NAME} syntax
    * Sample config is created at ~/.config/dbtk_sample.yml on first run if no config exists
    """

    def __init__(self, config_file: Optional[Union[str, Path]] = None):
        """
        Initialize config manager and load configuration.

        Parameters
        ----------
        config_file : str or Path, optional
            Path to YAML config file. If None, searches for:

            * ``dbtk.yml`` in current directory
            * ``dbtk.yaml`` in current directory
            * ``~/.config/dbtk.yml``
            * ``~/.config/dbtk.yaml``

        Raises
        ------
        FileNotFoundError
            If no config file found in any search location
        ValueError
            If config file is invalid or malformed

        Example
        -------
        ::

            # Use default config location
            config = ConfigManager()

            # Use specific config file
            config = ConfigManager('/etc/dbtk/production.yml')

            # Config auto-creates sample if none exists
            config = ConfigManager()  # Creates ~/.config/dbtk.yml if needed
        """
        self.config_file = self._find_config_file(config_file)
        self.config = self._load_config()
        self._fernet = None

        # Apply global settings
        self._apply_settings()

    def _find_config_file(self, config_file: Optional[Union[str, Path]]) -> Path:
        """Find the configuration file."""
        if config_file:
            path = Path(config_file).expanduser()
            if not path.exists():
                raise FileNotFoundError(f"Config file not found: {config_file}")
            return path

        # Look for default locations
        candidates = [
            Path("dbtk.yml"),
            Path("dbtk.yaml"),
            Path.home() / ".config" / "dbtk.yml",
            Path.home() / ".config" / "dbtk.yaml"
        ]

        for candidate in candidates:
            if candidate.exists():
                return candidate

        # No config found - try to create sample config
        _ensure_sample_config()

        # Check again after creating sample
        for candidate in candidates:
            if candidate.exists():
                return candidate

        raise FileNotFoundError(
            "No config file found. Looked in: " +
            ", ".join(str(c) for c in candidates)
        )

    def _load_config(self) -> Dict[str, Any]:
        """Load and validate configuration file."""
        try:
            with open(self.config_file, 'r') as f:
                config = yaml.safe_load(f) or {}
            if not isinstance(config, dict):
                raise ValueError(f"Invalid config file {self.config_file}.")

            # Normalize empty/null sections to empty dicts
            for section in ('connections', 'passwords', 'drivers'):
                if config.get(section) is None:
                    config[section] = {}

            # Validate connections section if it exists
            if 'connections' in config:
                for name, conn in config.get('connections', {}).items():
                    if not isinstance(conn, dict) or ('type' not in conn and 'driver' not in conn):
                        raise ValueError(f"Invalid connection '{name}' in {self.config_file}: 'type' or 'driver' is required")

            # Validate passwords section if it exists
            if 'passwords' in config:
                if not isinstance(config['passwords'], dict):
                    raise ValueError(f"Invalid config file {self.config_file}: 'passwords' must be a dictionary")
                for name, password_data in config['passwords'].items():
                    if not isinstance(password_data, dict):
                        raise ValueError(f"Invalid password entry '{name}' in {self.config_file}: must be a dictionary")
                    if 'password' not in password_data and 'encrypted_password' not in password_data:
                        raise ValueError(
                            f"Invalid password entry '{name}' in {self.config_file}: 'password' or 'encrypted_password' is required")

            # Validate settings section if it exists
            if 'settings' in config:
                if not isinstance(config['settings'], dict):
                    raise ValueError(f"Invalid config file {self.config_file}: 'settings' must be a dictionary")

            logger.info(f"Loaded config from {self.config_file}")
            return config
        except Exception as e:
            raise ValueError(f"Failed to load config file {self.config_file}: {e}")

    def _apply_settings(self) -> None:
        """Apply global settings from config."""
        global settings

        config_settings = self.config.get('settings', {})
        settings.update(config_settings)

        # Apply specific settings that need special handling
        default_tz = settings.get('default_timezone')
        if default_tz:
            try:
                from .etl.transforms.datetime import set_default_timezone
                set_default_timezone(default_tz)
                logger.info(f"Set default timezone to: {default_tz}")
            except ValueError as e:
                logger.warning(f"Failed to set default timezone '{default_tz}': {e}")


    def get_setting(self, key: str, default: Any = None) -> Any:
        """
        Get a setting value from the config.

        Args:
            key: Setting key (supports dot notation like 'database.timeout')
            default: Default value if key not found

        Returns:
            Setting value or default

        Example:
            timeout = config.get_setting('database.timeout', 30)
            tz = config.get_setting('default_timezone', 'UTC')
        """
        config_settings = self.config.get('settings', {})

        # Support dot notation for nested settings
        keys = key.split('.')
        value = config_settings

        for k in keys:
            if isinstance(value, dict) and k in value:
                value = value[k]
            elif default:
                return default
            else:
                return settings.get(k)

        return _expand_env_vars(value)

    def set_setting(self, key: str, value: Any) -> None:
        """
        Set a setting value and save config.

        Args:
            key: Setting key (supports dot notation)
            value: Setting value
        """
        settings = self.config.setdefault('settings', {})

        # Support dot notation for nested settings
        keys = key.split('.')
        current = settings

        for k in keys[:-1]:
            current = current.setdefault(k, {})

        current[keys[-1]] = value
        self._save_config()

        # Re-apply settings
        self._apply_settings()

    def _get_encryption_key(self) -> bytes:
        """Get the encryption key.

        Looks in order at the ``DBTK_ENCRYPTION_KEY`` environment variable,
        the key file ``~/.config/dbtk.key``, then the system keyring. A key
        file that exists but isn't private to the current user, or holds an
        invalid key, raises instead of falling through to the keyring.
        """
        # environment variable takes precedence
        key_str = os.environ.get('DBTK_ENCRYPTION_KEY')
        if key_str:
            logger.debug("Using DBTK_ENCRYPTION_KEY from environment")
            return key_str.encode()

        # key file is an explicit choice: use it without touching the keyring,
        # which on headless servers often fails (no D-Bus/Secret Service)
        key_file = _key_file_path()
        key_str = _read_key_file(key_file)
        if key_str:
            logger.debug(f"Using encryption key from {key_file}")
            return key_str.encode()

        if HAS_KEYRING:
            try:
                key_str = keyring.get_password('dbtk', 'encryption_key')
                if key_str:
                    logger.debug("Using encryption key from keyring")
                    return key_str.encode()
                else:
                    raise ValueError("Keyring entry exists but is empty")
            except Exception as e:
                logger.warning(f"Keyring access failed: {e}")


        keyring_note = "" if HAS_KEYRING else " (keyring package not installed)"
        msg = (
            "Encryption key not found. DBTK looks in:\n"
            "  1. the DBTK_ENCRYPTION_KEY environment variable\n"
            f"  2. the key file {key_file}\n"
            f"  3. the system keyring{keyring_note}\n"
        )
        if HAS_KEYRING:
            msg += "Run `dbtk store-key` to generate a key and store it in the keyring, or\n"
        msg += (
            f"run `dbtk store-key --file` to store it in {key_file} "
            "(for servers without a keyring)."
        )
        raise ValueError(msg)

    def _get_fernet(self) -> Fernet:
        """Get or create Fernet instance for encryption/decryption."""
        if self._fernet is None:
            self._fernet = Fernet(self._get_encryption_key())
        return self._fernet

    def decrypt_password(self, encrypted_password: str) -> str:
        """Decrypt an encrypted password."""
        try:
            fernet = self._get_fernet()
            return fernet.decrypt(encrypted_password.encode()).decode()
        except Exception as e:
            raise ValueError(f"Failed to decrypt password: {e}")

    def encrypt_password(self, password: str) -> str:
        """Encrypt a password for storage."""
        try:
            fernet = self._get_fernet()
            return fernet.encrypt(password.encode()).decode()
        except Exception as e:
            raise ValueError(f"Failed to encrypt password: {e}")

    def get_connection_config(self, name: str) -> Dict[str, Any]:
        """Get configuration for a named connection."""
        connections = self.config.get('connections', {})

        if name not in connections:
            available = list(connections.keys())
            raise ValueError(
                f"Connection '{name}' not found in config. "
                f"Available connections: {available}"
            )

        config = connections[name].copy()

        # Decrypt any encrypted_* keys before env var expansion
        for key in list(config.keys()):
            if key.startswith('encrypted_'):
                plain_key = key[len('encrypted_'):]
                config[plain_key] = self.decrypt_password(config[key])
                del config[key]

        # Expand environment variables in all string connection params
        # Supports ${VAR} and ${VAR:default} syntax
        for key, value in config.items():
            if isinstance(value, str):
                config[key] = _expand_env_var(value)

        return config

    def list_connections(self) -> list:
        """List all available connection names."""
        return list(self.config.get('connections', {}).keys())

    def get_password(self, name: str) -> str:
        """
        Get a stored password by name.

        Args:
            name: Password name/key

        Returns:
            Decrypted password string

        Raises:
            ValueError: If password not found or decryption fails
        """
        passwords = self.config.get('passwords', {})

        if name not in passwords:
            available = list(passwords.keys())
            raise ValueError(
                f"Password '{name}' not found in config. "
                f"Available passwords: {available}"
            )

        password_entry = passwords[name]

        # Handle encrypted passwords
        if 'encrypted_password' in password_entry:
            return self.decrypt_password(password_entry['encrypted_password'])

        # Handle plain text passwords (with env var expansion)
        if 'password' in password_entry:
            return _expand_env_var(password_entry['password'])

        raise ValueError(f"Invalid password entry '{name}': no password or encrypted_password found")

    def list_passwords(self) -> list:
        """List all available password names."""
        return list(self.config.get('passwords', {}).keys())

    def add_password(self, name: str, password: str, description: str = None, encrypt: bool = True) -> None:
        """
        Add or update a password entry.

        Args:
            name: Password name/key
            password: Password value
            description: Optional description
            encrypt: Whether to encrypt the password (default: True)
        """
        passwords = self.config.setdefault('passwords', {})

        entry = {}
        if description:
            entry['description'] = description

        if encrypt:
            entry['encrypted_password'] = self.encrypt_password(password)
        else:
            entry['password'] = password

        passwords[name] = entry
        self._save_config()

        logger.info(f"Password '{name}' {'updated' if name in passwords else 'added'} successfully")

    def remove_password(self, name: str) -> None:
        """
        Remove a password entry.

        Args:
            name: Password name to remove

        Raises:
            ValueError: If password not found
        """
        passwords = self.config.get('passwords', {})

        if name not in passwords:
            available = list(passwords.keys())
            raise ValueError(
                f"Password '{name}' not found in config. "
                f"Available passwords: {available}"
            )

        del passwords[name]
        self._save_config()

        logger.info(f"Password '{name}' removed successfully")


    def _save_config(self) -> None:
        """Save config with consistent key ordering."""
        ordered_config = {}

        # Settings first
        if 'settings' in self.config:
            ordered_config['settings'] = self.config['settings']

        # Connections second, sorted by name
        if 'connections' in self.config:
            ordered_connections = {}
            connection_key_order = ['type', 'database', 'user', 'password', 'encrypted_password', 'host', 'port']

            for conn_name in sorted(self.config['connections'].keys()):
                connection = self.config['connections'][conn_name]
                ordered_connection = {}

                # Add keys in preferred order
                for key in connection_key_order:
                    if key in connection:
                        ordered_connection[key] = connection[key]

                # Add remaining keys alphabetically
                remaining_keys = sorted(set(connection.keys()) - set(connection_key_order))
                for key in remaining_keys:
                    ordered_connection[key] = connection[key]

                ordered_connections[conn_name] = ordered_connection

            ordered_config['connections'] = ordered_connections

        # Passwords last, sorted by name
        if 'passwords' in self.config:
            ordered_config['passwords'] = dict(sorted(self.config['passwords'].items()))

        with open(self.config_file, 'w') as f:
            yaml.safe_dump(ordered_config, f, default_flow_style=False, sort_keys=False)


# Global config manager instance
_config_manager: Optional[ConfigManager] = None


def store_key(key: Optional[str] = None, force: bool = False, to_file: bool = False) -> None:
    """CLI utility to store the encryption key in the system keyring or the key file.

    Parameters
    ----------
    key : str, optional
        Key to store. If omitted, a new key is generated.
    force : bool, default False
        Overwrite an existing key.
    to_file : bool, default False
        Store the key in ``~/.config/dbtk.key`` (readable only by the current
        user) instead of the system keyring. For servers without a keyring.
    """
    if to_file:
        if key is None:
            key = _generate_encryption_key()
        elif not _valid_fernet(key):
            raise ValueError("Invalid encryption key. Must be 32 url-safe base64-encoded bytes.")
        path = _key_file_path()
        existed = path.exists()
        if not _write_key_file(path, key, force):
            msg = f"Encryption key file {path} already exists. Use --force to overwrite."
            logger.warning(msg)
            print(msg)
            return
        if existed:
            msg = f"Encryption key file {path} already existed. Overwritten!"
            logger.warning(msg)
            print(msg)
        msg = f"Stored encryption key in {path}"
        logger.info(msg)
        print(msg)
        return

    if not HAS_KEYRING:
        raise ValueError("Keyring not available. Install keyring package to store key in system keyring, "
                         "or use `dbtk store-key --file` to store it in the key file.")

    try:
        # check if we have a current key
        current_key = keyring.get_password("dbtk", "encryption_key")
    except Exception:
        current_key = None

    if current_key:
        if force:
            msg = "Encryption key already stored in system keyring. Overwriting!"
            logger.warning(msg)
            print(msg)
        else:
            msg = "Encryption key already stored in system keyring. Use --force to overwrite."
            logger.warning(msg)
            print(msg)
            return

    if key is None:
        key = _generate_encryption_key()
    else:
        # make sure passed in key is valid
        if not _valid_fernet(key):
           raise ValueError("Invalid encryption key. Must be 32 url-safe base64-encoded bytes.")

    try:
        keyring.set_password("dbtk", "encryption_key", key)
        msg = "Stored encryption key in system keyring"
        logger.info(msg)
        print(msg)
        return
    except Exception as e:
        msg = f"Failed to store encryption key in system keyring: {e}"
        logger.error(msg)
        raise ValueError(msg)


def _generate_encryption_key() -> str:
    """Generate a Fernet encryption key that doesn't start with '-'.

    About 1 in 64 Fernet keys starts with '-', which the command line reads
    as an option. Such keys are discarded and a new one generated, so every
    remaining first character stays equally likely.
    """
    while True:
        key = Fernet.generate_key().decode()
        if not key.startswith('-'):
            return key


def generate_encryption_key() -> str:
    """
    Generate a random encryption key.

    This function generates a random encryption key that can be used to encrypt
    and decrypt data securely. The key is returned as a string and should be
    stored in the DBTK_ENCRYPTION_KEY environment variable,
    in the key file by calling `dbtk store-key --file [your key]`,
    or on keyring by calling `dbtk store-key [your key]`


    Returns:
        str: A randomly generated encryption key."""
    key = _generate_encryption_key()
    if HAS_KEYRING:
        msg = ("Key generated.  Store in system keyring with `dbtk store-key [your key]` "
               "or in the key file with `dbtk store-key --file [your key]`")
    else:
        msg = ("Key generated.  Store in the key file with `dbtk store-key --file [your key]` "
               "or in the DBTK_ENCRYPTION_KEY environment variable")
    print(msg)
    return key


def set_config_file(config_file: Union[str, Path]) -> None:
    """Set the configuration file to use globally."""
    global _config_manager
    _config_manager = ConfigManager(config_file)


def connect(name: str, password: str = None, config_file: Optional[Union[str, Path]] = None) -> Database:
    """
    Connect to a named database from configuration.

    Args:
        name: Connection name from config file
        password: Optional password if not stored in config
        config_file: Optional path to config file

    Returns:
        Database connection instance

    Example:
        db = connect('prod_warehouse')
        cursor = db.cursor()
        cursor.execute("SELECT * FROM users")
    """
    global _config_manager

    # Use provided config file or global instance
    if config_file:
        config_mgr = ConfigManager(config_file)
    else:
        if _config_manager is None:
            _config_manager = ConfigManager()
        config_mgr = _config_manager

    config = config_mgr.get_connection_config(name)
    if password:
        config['password'] = password

    # Extract database type
    db_type = config.pop('type', None)
    if not db_type:
        db_type = config.pop('database_type', 'postgres')
    # Extract driver if specified
    driver = config.pop('driver', None)
    cursor_settings = config.pop('cursor', None)
    if cursor_settings is not None:
        unknown = set(cursor_settings.keys()) - set(Cursor.WRAPPER_SETTINGS)
        if unknown:
            logger.warning(f"Unknown cursor settings (ignored): {unknown}")

    # remove any params that are not allowed for the database type
    allowed_params = _get_params_for_database(db_type)
    config = {key: val for key, val in config.items() if key in allowed_params}

    # Create database connection with connection name
    return Database.create(db_type, driver=driver, connection_name=name,
                          cursor_settings=cursor_settings, **config)


def get_password(name: str, config_file: Optional[Union[str, Path]] = None) -> str:
    """
    Get a stored password from configuration.

    Args:
        name: Password name from config file
        config_file: Optional path to config file

    Returns:
        Decrypted password string

    Example:
        api_key = get_password('openai_api_key')
        secret = get_password('jwt_secret')
    """
    global _config_manager

    # Use provided config file or global instance
    if config_file:
        config_mgr = ConfigManager(config_file)
    else:
        if _config_manager is None:
            _config_manager = ConfigManager()
        config_mgr = _config_manager

    return config_mgr.get_password(name)


def get_setting(key: str, default: Any = None, config_file: Optional[Union[str, Path]] = None) -> Any:
    """
    Get a setting value from configuration.

    Args:
        key: Setting key (supports dot notation like 'database.timeout')
        default: Default value if key not found
        config_file: Optional path to config file

    Returns:
        Setting value or default

    Example:
        timeout = get_setting('database.timeout', 30)
        tz = get_setting('default_timezone', 'UTC')
    """
    global _config_manager

    # Use provided config file or global instance
    if config_file:
        config_mgr = ConfigManager(config_file)
    else:
        if _config_manager is None:
            _config_manager = ConfigManager()
        config_mgr = _config_manager

    return config_mgr.get_setting(key, default)


def encrypt_password(password: str = None, encryption_key: str = None) -> str:
    """
    CLI utility function to encrypt a password.

    Args:
        password: Password to encrypt (if None, prompts for input)
        encryption_key: Optional encryption key. If None, uses DBTK_ENCRYPTION_KEY env var

    Returns:
        str: Encrypted password
    """
    if password is None:
        import getpass
        password = getpass.getpass("Enter password to encrypt: ")

    if encryption_key:
        # Use provided key
        fernet = Fernet(encryption_key.encode())
        encrypted = fernet.encrypt(password.encode()).decode()
    else:
        # Use DBTK_ENCRYPTION_KEY to encrypt
        temp_config = ConfigManager.__new__(ConfigManager)
        temp_config._fernet = None
        encrypted = temp_config.encrypt_password(password)

    return encrypted


def encrypt_config_file(filename: Union[str, Path, None] = None) -> None:
    """CLI Utility to encrypt all passwords in a config file."""
    if filename is None:
        for candidate in [
            Path("dbtk.yml"),
            Path("dbtk.yaml"),
            Path.home() / ".config" / "dbtk.yml",
            Path.home() / ".config" / "dbtk.yaml",
        ]:
            if candidate.exists():
                filename = candidate
                break
        if filename is None:
            print("No config file found. Specify a path or run 'dbtk config-setup'.")
            return
    else:
        filename = Path(filename).expanduser()
    temp_config = ConfigManager.__new__(ConfigManager)
    temp_config._fernet = None
    with open(filename) as fp:
        config = yaml.safe_load(fp)
    changes = 0
    if config:
        # Encrypt connection passwords
        for key, val in config.get('connections', {}).items():
            password = val.pop('password', None)
            if password:
                enc_password = temp_config.encrypt_password(password)
                if enc_password:
                    val['encrypted_password'] = enc_password
                    changes += 1
                else:
                    # encryption didn't work, put password back
                    val['password'] = password

        # Encrypt standalone passwords
        for key, val in config.get('passwords', {}).items():
            if 'password' in val and 'encrypted_password' not in val:
                password = val.pop('password')
                if password:
                    enc_password = temp_config.encrypt_password(password)
                    if enc_password:
                        val['encrypted_password'] = enc_password
                        changes += 1
                    else:
                        # encryption didn't work, put password back
                        val['password'] = password

        if changes > 0:
            with open(filename, 'w') as fp:
                yaml.safe_dump(config, fp, default_flow_style=False, sort_keys=False)
            print(f"Encrypted {changes} passwords in {filename}")
        else:
            print(f"No passwords to encrypt in {filename}")


def migrate_config(source_file: str, target_file: str, new_encryption_key: str) -> None:
    """Migrate config file with new encryption key."""
    from copy import deepcopy
    source_config_mgr = ConfigManager(source_file)
    new_config = deepcopy(source_config_mgr.config)

    # Re-encrypt all encrypted_* values
    for section in ('connections', 'passwords'):
        for entry_config in new_config.get(section, {}).values():
            for key in list(entry_config.keys()):
                if key.startswith('encrypted_'):
                    value = source_config_mgr.decrypt_password(entry_config[key])
                    entry_config[key] = encrypt_password(value, new_encryption_key)

    with open(target_file, 'w') as f:
        yaml.safe_dump(new_config, f, default_flow_style=False, sort_keys=False)

def setup_config() -> None:
    """
    Interactive setup wizard for DBTK configuration.

    This command guides you through:
    - Choosing config file location (project vs user)
    - Creating a config file from dbtk_sample.yml
    - Setting up encryption (keyring or environment variable)
    - Adding database connections

    Example:
        # Interactive setup
        dbtk config-setup
    """
    import getpass
    import shutil
    import os

    print("\n" + "="*60)
    print("DBTK Configuration Setup Wizard")
    print("="*60)

    # Determine config file location
    print(dedent("""\
    \nWhere should config file be created?
      1. ~/.config/dbtk.yml (all your projects) [default]
      2. ./dbtk.yml (this project only) 
    """))
    choice = input("Choice [1]: ").strip()
    location = 'project' if choice == '2' else 'user'
    if location == 'project':
        config_path = Path('dbtk.yml')
    else:
        config_path = Path.home() / '.config' / 'dbtk.yml'
        config_path.parent.mkdir(parents=True, exist_ok=True)

    # Check if config already exists
    if config_path.exists():
        print(f"\n⚠ Config file already exists at {config_path}")
        overwrite = input("Overwrite? [y/N]: ").strip().lower()
        if overwrite not in ('y', 'yes'):
            print("Cancelled.")
            return

    # Write user config from sample, minus the example connections/passwords
    sample_path = Path(__file__).parent / 'dbtk_sample.yml'
    if not sample_path.exists():
        print(f"⚠ Sample config not found at {sample_path}")
        print("Cannot continue without sample file.")
        return

    with open(sample_path) as f:
        config_data = yaml.safe_load(f) or {}
    # keep settings but clear out example connections, passwords and drivers sections
    config_data['connections'] = {}
    config_data['passwords'] = {}
    config_data['drivers'] = {}
    with open(config_path, 'w') as f:
        yaml.safe_dump(config_data, f, default_flow_style=False, sort_keys=False)
    print(f"\n✓ Created config at {config_path}")

    # Also copy sample to ~/.config for reference
    user_sample_path = Path.home() / '.config' / 'dbtk_sample.yml'
    user_sample_path.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy(sample_path, user_sample_path)
    print(f"✓ Copied sample to {user_sample_path} for reference")

    # Check encryption setup
    print("\n" + "-"*60)
    print("Encryption Setup")
    print("-"*60)

    # Check if encryption key already exists
    has_env_key = 'DBTK_ENCRYPTION_KEY' in os.environ
    has_keyring_key = False

    if HAS_KEYRING:
        try:
            keyring_key = keyring.get_password('dbtk', 'encryption_key')
            has_keyring_key = keyring_key is not None
        except:
            # keyring is available create and store
            has_keyring_key = False

    if has_env_key:
        print("✓ Encryption key found in DBTK_ENCRYPTION_KEY environment variable")
        print("  Your existing encryption key will be used.")
    elif has_keyring_key:
        print("✓ Encryption key found in system keyring")
        print("  Your existing encryption key will be used.")
    else:
        keyring_msg = '✓ installed' if HAS_KEYRING else '⚠ not installed'
        # No encryption key exists - offer to set one up
        print(dedent(f"""\
        No encryption key detected.
        To encrypt passwords in your config, you need an encryption key.
        Options:
          1. Store key in system keyring (recommended - {keyring_msg})
          2. Store key in DBTK_ENCRYPTION_KEY environment variable
          3. Skip encryption setup (passwords stored as plaintext)
        """))
        choice = input("\nChoice [1]: ").strip() or '1'

        if choice == '1':
            # Keyring option
            if not HAS_KEYRING:
                raise RuntimeError(dedent("""\
                ⚠ The 'keyring' library is not installed.

                To store your encryption key, choose one of:
                  1. Install keyring: pip install keyring, then re-run dbtk config-setup
                  2. Set DBTK_ENCRYPTION_KEY environment variable: run dbtk config-setup and choose option 2
                  3. Run dbtk generate-key and export the key manually
                """))
            else:
                # Generate and store in keyring
                key = _generate_encryption_key()
                store_key(key)
                has_keyring_key = True
                print(f"\n✓ Generated encryption key and stored in system keyring")

        elif choice == '2':
            # Environment variable option
            key = _generate_encryption_key()
            print(f"\n✓ Generated encryption key:")
            print(f"\n  {key}")
            if os.name == 'nt':
                print(dedent("""\
                Add the DBTK_ENCRYTPION_KEY as an Environmental Variable 
                  (System Properties > Advanced > Environmental Variables)"""))
            else:
                print(dedent(f"""\
                Add this to your shell profile (~/.bashrc, ~/zshrc, etc.):
                  export DBTK_ENCRYPTION_KEY='{key}'"""))
            # Store in current session so we can continue
            os.environ['DBTK_ENCRYPTION_KEY'] = key
            print("\n✓ Key set for this session (you can add connections below)")

        else:
            print("\nSkipping encryption setup.")
            print("Passwords will be stored as plaintext in the config file.")

    # Ask about adding connections
    print("\n" + "-"*60)
    print("Database Connections")
    print("-"*60)

    if 'connections' not in config_data:
        config_data['connections'] = {}

    add_connection = input("\nAdd a database connection now? [y/N]: ").strip().lower()
    edits = 0
    while add_connection in ('y', 'yes'):
        edits += 1
        conn_name = input("\nConnection name: ").strip()
        if not conn_name:
            print("Connection name cannot be empty. Skipping.")
            break

        if conn_name in config_data['connections']:
            print(f"⚠ Connection '{conn_name}' already exists in config")
            overwrite_conn = input("Overwrite? [y/N]: ").strip().lower()
            if overwrite_conn not in ('y', 'yes'):
                add_connection = input("\nAdd another connection? [y/N]: ").strip().lower()
                continue

        db_types = ['postgres', 'oracle', 'mysql', 'sqlserver', 'sqlite']
        print(f"Database type: {', '.join(db_types)}")
        db_type = input("Type [postgres]: ").strip().lower() or 'postgres'

        if db_type not in db_types:
            print(f"Unknown type '{db_type}', using 'postgres'")
            db_type = 'postgres'

        conn_config = {'type': db_type}

        if db_type != 'sqlite':
            conn_config['host'] = input("Host [localhost]: ").strip() or 'localhost'

            default_ports = {
                'postgres': 5432,
                'oracle': 1521,
                'mysql': 3306,
                'sqlserver': 1433
            }
            default_port = default_ports.get(db_type, 5432)
            port_input = input(f"Port [{default_port}]: ").strip()
            conn_config['port'] = int(port_input) if port_input else default_port

            conn_config['database'] = input("Database name: ").strip()
            if not conn_config['database']:
                print("Database name cannot be empty. Skipping connection.")
                add_connection = input("\nAdd another connection? [y/N]: ").strip().lower()
                continue

            conn_config['user'] = input("Username: ").strip()
            if not conn_config['user']:
                print("Username cannot be empty. Skipping connection.")
                add_connection = input("\nAdd another connection? [y/N]: ").strip().lower()
                continue

            password = getpass.getpass("Password (leave empty to skip): ")
            if password:
                # Check if we can encrypt
                can_encrypt = (has_env_key or has_keyring_key or
                              'DBTK_ENCRYPTION_KEY' in os.environ)

                if can_encrypt:
                    encrypt = input("Encrypt this password? [Y/n]: ").strip().lower()
                    if encrypt in ('', 'y', 'yes'):
                        try:
                            # Use existing or newly created key
                            if 'DBTK_ENCRYPTION_KEY' in os.environ:
                                key = os.environ['DBTK_ENCRYPTION_KEY']
                            elif HAS_KEYRING:
                                key = keyring.get_password('dbtk', 'encryption_key')
                            else:
                                key = os.environ.get('DBTK_ENCRYPTION_KEY')

                            encrypted = encrypt_password(password, key)
                            conn_config['encrypted_password'] = encrypted
                            print("✓ Password encrypted")
                        except Exception as e:
                            print(f"⚠ Encryption failed: {e}")
                            print("Storing password in plaintext")
                            conn_config['password'] = password
                    else:
                        conn_config['password'] = password
                else:
                    print("⚠ Encryption not available. Storing password in plaintext.")
                    conn_config['password'] = password
        else:
            # SQLite
            db_path = input("Database file path [./data.db]: ").strip() or './data.db'
            conn_config['database'] = db_path

        config_data['connections'][conn_name] = conn_config
        print(f"✓ Added connection '{conn_name}'")

        add_connection = input("\nAdd another connection? [y/N]: ").strip().lower()

    if edits:
        with open(config_path, 'w') as f:
            yaml.safe_dump(config_data, f, default_flow_style=False, sort_keys=False)

    # Show summary
    print("\n" + "="*60)
    print("Setup Complete!")
    print("="*60)
    print(f"\nConfig file: {config_path}")
    print(f"Sample file: {user_sample_path}")

    if edits and config_data.get('connections'):
        print(f"\nConnections configured: {', '.join(config_data['connections'].keys())}")
        print("\nTest a connection:")
        first_conn = list(config_data['connections'].keys())[0]
        print(f"  python -c \"import dbtk; db = dbtk.connect('{first_conn}'); print('Connected!')\"")
    else:
        print(f"Edit {config_path} to add connections manually,")
        print("or run 'dbtk config-setup' again.")

    print("\nSee the sample file for all available settings and examples.")
    print()
