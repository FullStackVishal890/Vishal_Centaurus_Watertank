import copy
import json
import logging
import os

logger = logging.getLogger(__name__)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_CONFIG_PATH = os.path.join(BASE_DIR, "config.json")

DEFAULT_CONFIG = {
    "sqlite_db_path": "local_centaurus_water_pumps.db",
    "local_table": "local_centaurus_water_pumps",
    "mysql": {
        "host": "",
        "port": 3306,
        "user": "",
        "password": "",
        "database": "centaurus_db",
        "connect_timeout_sec": 10,
    },
    "tables": {
        "real_table": "centaurus_water_tanks",
        "test_table": "test_centaurus_water_tank",
        "real_alerts_table": "centaurus_alerts",
        "test_alerts_table": "test_centaurus_alerts",
    },
    "alerts": {
        "enabled": True,
        "low_level_threshold_pct": 35,
        "cooldown_sec": 1800,
        "alert_type": 2,
    },
    "TEST_MODE": True,
    "SYNC_INTERVAL_SEC": 420,
    "SYNC_BATCH_SIZE": 500,
    "DB_RETRY_INTERVAL_SEC": 120,
    "POLL_INTERVAL_SEC": 2.0,
    "WATCHDOG_TIMEOUT_SEC": 60,
    "SQLITE_RETENTION_DAYS": 7,
    "DASHBOARD_ENABLED": True,
    "DASHBOARD_REFRESH_SEC": 3,
    "mqtt": {
        "host": "",
        "port": 8883,
        "ssl_port": 8883,
        "topic": "centaurusWaterTanks",
        "ask_topic": "centaurusWaterTanks-ask",
        "username": "",
        "password": "",
        "tls": True,
    },
    "telegram": {
        "enabled": False,
        "bot_token": "",
        "chat_id": "",
    },
    "logging": {
        "level": "INFO",
        "dir": "logs",
        "file": "centaurus_water_tanks.log",
        "error_file": "centaurus_water_tanks_error.log",
        "max_bytes": 5242880,
        "backup_count": 5,
    },
    "plc": {
        "port": 851,
        "controllers": [],
    },
}


def _deep_merge(defaults, overrides):
    """Recursively merge overrides onto a copy of defaults."""
    result = copy.deepcopy(defaults)
    if not isinstance(overrides, dict):
        return result
    for key, value in overrides.items():
        if key in result and isinstance(result[key], dict) and isinstance(value, dict):
            result[key] = _deep_merge(result[key], value)
        else:
            result[key] = value
    return result


def _validate_positive_number(cfg, key, default_val, as_int=True):
    """Ensure a top-level numeric config key is valid and positive."""
    val = cfg.get(key, default_val)
    try:
        num = int(val) if as_int else float(val)
        if num <= 0:
            raise ValueError(f"{key} must be > 0, got {val!r}")
        cfg[key] = num
    except (TypeError, ValueError) as exc:
        logger.error(
            "Invalid config value for '%s' (%r): %s; using safe default %s",
            key,
            val,
            exc,
            default_val,
        )
        cfg[key] = default_val


def _validate_section_keys(raw_data, section_name, required_keys):
    """Log clear errors for missing sections or keys without crashing."""
    if not isinstance(raw_data, dict):
        return
    if section_name not in raw_data or not isinstance(raw_data.get(section_name), dict):
        logger.error("Config missing or invalid section '%s'; using safe defaults", section_name)
        return
    sec = raw_data[section_name]
    for k in required_keys:
        if k not in sec or sec[k] is None or (isinstance(sec[k], str) and not sec[k].strip()):
            logger.warning("Config '%s.%s' is missing or empty", section_name, k)


def validate_config(cfg, raw_data=None):
    """Validate required keys and types, logging clear errors and applying safe defaults."""
    if raw_data is not None and isinstance(raw_data, dict):
        top_required = [
            "sqlite_db_path",
            "local_table",
            "mysql",
            "tables",
            "TEST_MODE",
            "SYNC_INTERVAL_SEC",
            "SYNC_BATCH_SIZE",
            "DB_RETRY_INTERVAL_SEC",
            "mqtt",
            "plc",
            "WATCHDOG_TIMEOUT_SEC",
            "logging",
            "telegram",
        ]
        for key in top_required:
            if key not in raw_data:
                logger.error("Config missing key '%s'; falling back to default", key)

        _validate_section_keys(raw_data, "mysql", ["host", "port", "user", "password", "database"])
        _validate_section_keys(
            raw_data,
            "tables",
            ["real_table", "test_table", "real_alerts_table", "test_alerts_table"],
        )
        _validate_section_keys(raw_data, "mqtt", ["host", "port", "topic", "username", "password"])
        _validate_section_keys(raw_data, "logging", ["level", "dir", "file"])
        _validate_section_keys(raw_data, "plc", ["port", "controllers"])

    if not isinstance(cfg.get("TEST_MODE"), bool):
        logger.error(
            "Invalid config value for 'TEST_MODE' (%r); using safe default True",
            cfg.get("TEST_MODE"),
        )
        cfg["TEST_MODE"] = True

    if not isinstance(cfg.get("DASHBOARD_ENABLED"), bool):
        logger.error(
            "Invalid config value for 'DASHBOARD_ENABLED' (%r); using safe default True",
            cfg.get("DASHBOARD_ENABLED"),
        )
        cfg["DASHBOARD_ENABLED"] = True

    _validate_positive_number(cfg, "SYNC_INTERVAL_SEC", 420, as_int=True)
    _validate_positive_number(cfg, "SYNC_BATCH_SIZE", 500, as_int=True)
    _validate_positive_number(cfg, "DB_RETRY_INTERVAL_SEC", 120, as_int=True)
    _validate_positive_number(cfg, "POLL_INTERVAL_SEC", 2.0, as_int=False)
    _validate_positive_number(cfg, "WATCHDOG_TIMEOUT_SEC", 60, as_int=True)
    _validate_positive_number(cfg, "SQLITE_RETENTION_DAYS", 7, as_int=True)
    _validate_positive_number(cfg, "DASHBOARD_REFRESH_SEC", 3.0, as_int=False)

    alerts_cfg = cfg.get("alerts")
    if not isinstance(alerts_cfg, dict):
        alerts_cfg = copy.deepcopy(DEFAULT_CONFIG["alerts"])
        cfg["alerts"] = alerts_cfg
    if not isinstance(alerts_cfg.get("enabled"), bool):
        logger.error("Invalid alerts.enabled (%r); using default True", alerts_cfg.get("enabled"))
        alerts_cfg["enabled"] = True
    _validate_positive_number(alerts_cfg, "low_level_threshold_pct", 35, as_int=True)
    _validate_positive_number(alerts_cfg, "cooldown_sec", 1800, as_int=True)
    _validate_positive_number(alerts_cfg, "alert_type", 2, as_int=True)

    # Validate nested ports
    for section, port_key, default_port in [
        ("mysql", "port", 3306),
        ("mqtt", "port", 8883),
        ("plc", "port", 851),
    ]:
        sec = cfg.get(section, {})
        try:
            p = int(sec.get(port_key, default_port))
            if not (1 <= p <= 65535):
                raise ValueError("port out of range")
            sec[port_key] = p
        except (TypeError, ValueError) as exc:
            logger.error(
                "Invalid %s.%s (%r): %s; using default %d",
                section,
                port_key,
                sec.get(port_key),
                exc,
                default_port,
            )
            sec[port_key] = default_port

    if not isinstance(cfg.get("sqlite_db_path"), str) or not cfg["sqlite_db_path"].strip():
        logger.error("Invalid sqlite_db_path; using default local_centaurus_water_pumps.db")
        cfg["sqlite_db_path"] = "local_centaurus_water_pumps.db"

    # Resolve relative paths against BASE_DIR
    if not os.path.isabs(cfg["sqlite_db_path"]):
        cfg["sqlite_db_path"] = os.path.join(BASE_DIR, cfg["sqlite_db_path"])

    return cfg


def load_config(config_path=None):
    """Load and validate config.json safely, never raising on bad/missing files."""
    path = config_path or os.environ.get("CENTAURUS_CONFIG_PATH") or DEFAULT_CONFIG_PATH
    raw_data = None

    try:
        with open(path, "r", encoding="utf-8") as fh:
            raw_data = json.load(fh)
        if not isinstance(raw_data, dict):
            logger.error("Config file %s must contain a JSON object; using defaults", path)
            raw_data = {}
    except FileNotFoundError:
        logger.error("Config file not found at %s; using safe defaults", path)
        raw_data = {}
    except json.JSONDecodeError as exc:
        logger.exception("Invalid JSON in config file %s: %s; using safe defaults", path, exc)
        raw_data = {}
    except Exception as exc:
        logger.exception("Failed to read config file %s: %s; using safe defaults", path, exc)
        raw_data = {}

    merged = _deep_merge(DEFAULT_CONFIG, raw_data)
    return validate_config(merged, raw_data=raw_data)
