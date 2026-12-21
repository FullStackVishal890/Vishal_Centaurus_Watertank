from datetime import datetime, timedelta
import logging
import os
import re
import sqlite3
import threading
import time

import mysql.connector

from config_loader import load_config
from dashboard import status_store
from logging_setup import GREEN_EXTRA

logger = logging.getLogger(__name__)

_IDENT_RE = re.compile(r"^[A-Za-z0-9_]+$")

_config_lock = threading.Lock()
_sqlite_write_lock = threading.Lock()
_cfg = None

_last_mysql_fail_ts = None
_mysql_was_down = True
_test_table_verified = False
_test_alerts_table_verified = False
LOCAL_ALERTS_TABLE = "local_centaurus_alerts"


def _validate_identifier(name, label):
    """Ensure SQL table identifiers contain only safe alphanumeric/underscore characters."""
    if not name or not _IDENT_RE.match(name):
        raise ValueError(f"Invalid {label} identifier: {name!r}")
    return name


def configure(cfg=None):
    """Initialize or reload database configuration and ensure local SQLite schema exists."""
    global _cfg, _last_mysql_fail_ts, _mysql_was_down, _test_table_verified, _test_alerts_table_verified
    with _config_lock:
        _cfg = cfg if cfg is not None else load_config()
        _last_mysql_fail_ts = None
        _mysql_was_down = True
        _test_table_verified = False
        _test_alerts_table_verified = False
    init_sqlite_db()
    return _cfg


def _get_cfg():
    """Return active configuration, loading it lazily if configure() was not yet called."""
    global _cfg
    with _config_lock:
        if _cfg is None:
            _cfg = load_config()
        return _cfg


def now_timestamp_str():
    """Return consistent local timestamp string in MySQL DATETIME format."""
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def safe_close(cursor, connection, rollback=False):
    """Safely close cursor and connection (optionally rolling back first) with debug logging."""
    if cursor is not None:
        try:
            cursor.close()
        except Exception as exc:
            logger.debug("Error closing DB cursor: %s", exc)

    if connection is not None:
        if rollback:
            try:
                connection.rollback()
            except Exception as exc:
                logger.debug("Error rolling back DB connection: %s", exc)
        try:
            connection.close()
        except Exception as exc:
            logger.debug("Error closing DB connection: %s", exc)


# ===========================================
# Local SQLite Operations
# ===========================================


def _get_sqlite_connection():
    """Open a local SQLite connection with WAL mode and busy timeout."""
    cfg = _get_cfg()
    db_path = cfg["sqlite_db_path"]
    parent_dir = os.path.dirname(db_path)
    if parent_dir:
        os.makedirs(parent_dir, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=30.0)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def init_sqlite_db():
    """Create local SQLite table and index on synced column if they do not exist."""
    cfg = _get_cfg()
    local_table = _validate_identifier(cfg.get("local_table", "local_centaurus_water_pumps"), "local_table")
    conn = None
    cursor = None
    failed = False

    try:
        with _sqlite_write_lock:
            conn = _get_sqlite_connection()
            cursor = conn.cursor()
            cursor.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {local_table} (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    tank_id TEXT NOT NULL,
                    tank_name TEXT NOT NULL,
                    tank_level_percentage INTEGER NOT NULL,
                    tank_level_litres INTEGER NOT NULL,
                    controller_net_id TEXT NOT NULL,
                    dt TEXT NOT NULL,
                    synced INTEGER NOT NULL DEFAULT 0,
                    synced_at TEXT DEFAULT NULL,
                    created_at TEXT NOT NULL
                )
                """
            )
            cursor.execute(
                f"CREATE INDEX IF NOT EXISTS idx_{local_table}_synced ON {local_table}(synced, id)"
            )
            cursor.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {LOCAL_ALERTS_TABLE} (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    dt TEXT NOT NULL,
                    type INTEGER NOT NULL,
                    message TEXT NOT NULL,
                    ack INTEGER NOT NULL DEFAULT 0,
                    synced INTEGER NOT NULL DEFAULT 0,
                    synced_at TEXT DEFAULT NULL,
                    created_at TEXT NOT NULL
                )
                """
            )
            cursor.execute(
                f"CREATE INDEX IF NOT EXISTS idx_{LOCAL_ALERTS_TABLE}_synced ON {LOCAL_ALERTS_TABLE}(synced, id)"
            )
            conn.commit()
        logger.info("Local SQLite ready at %s (table=%s)", cfg["sqlite_db_path"], local_table)
        status_store.set_system_status("sqlite", "Connected")
        return True
    except Exception as exc:
        failed = True
        status_store.set_system_status("sqlite", "Down")
        logger.exception("Failed to initialize local SQLite database: %s", exc)
        return False
    finally:
        safe_close(cursor, conn, rollback=failed)


def save_tank_readings_to_sqlite(data_list, dt_str=None):
    """Persist PLC tank readings to local SQLite immediately on every read."""
    if not data_list:
        return True

    cfg = _get_cfg()
    local_table = _validate_identifier(cfg.get("local_table", "local_centaurus_water_pumps"), "local_table")
    ts = dt_str or now_timestamp_str()
    created_at = now_timestamp_str()

    rows = [
        (
            str(item.get("id", "")),
            str(item.get("name", "")),
            int(item.get("tank_level_percentage", 0) or 0),
            int(item.get("tank_level_litres", 0) or 0),
            str(item.get("controller_net_id", "")),
            ts,
            0,
            created_at,
        )
        for item in data_list
    ]

    conn = None
    cursor = None
    failed = False
    try:
        with _sqlite_write_lock:
            conn = _get_sqlite_connection()
            cursor = conn.cursor()
            cursor.executemany(
                f"""
                INSERT INTO {local_table}
                (tank_id, tank_name, tank_level_percentage, tank_level_litres, controller_net_id, dt, synced, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
            conn.commit()
        return True
    except Exception as exc:
        failed = True
        logger.exception("Failed to save %d tank readings to SQLite: %s", len(rows), exc)
        return False
    finally:
        safe_close(cursor, conn, rollback=failed)


def save_alerts_to_sqlite(alert_list):
    """Persist tank alerts to local SQLite so they sync reliably to cloud MySQL."""
    if not alert_list:
        return True

    created_at = now_timestamp_str()
    rows = [
        (
            str(item.get("dt") or created_at),
            int(item.get("type", 2)),
            str(item.get("message", ""))[:300],
            int(item.get("ack", 0) or 0),
            0,
            created_at,
        )
        for item in alert_list
        if item.get("message")
    ]
    if not rows:
        return True

    conn = None
    cursor = None
    failed = False
    try:
        with _sqlite_write_lock:
            conn = _get_sqlite_connection()
            cursor = conn.cursor()
            cursor.executemany(
                f"""
                INSERT INTO {LOCAL_ALERTS_TABLE}
                (dt, type, message, ack, synced, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
            conn.commit()
        return True
    except Exception as exc:
        failed = True
        logger.exception("Failed to save %d alert(s) to SQLite: %s", len(rows), exc)
        return False
    finally:
        safe_close(cursor, conn, rollback=failed)


def get_sqlite_alert_counts():
    """Return (unsynced_count, total_count) from local SQLite alerts table."""
    conn = None
    cursor = None
    try:
        conn = _get_sqlite_connection()
        cursor = conn.cursor()
        cursor.execute(
            f"SELECT COALESCE(SUM(CASE WHEN synced = 0 THEN 1 ELSE 0 END), 0), COUNT(*) FROM {LOCAL_ALERTS_TABLE}"
        )
        row = cursor.fetchone()
        return (int(row[0]), int(row[1])) if row else (0, 0)
    except Exception as exc:
        logger.exception("Failed to query SQLite alert counts: %s", exc)
        return (0, 0)
    finally:
        safe_close(cursor, conn)


def get_sqlite_counts():
    """Return (unsynced_count, total_count) from local SQLite for monitoring/heartbeat."""
    cfg = _get_cfg()
    local_table = _validate_identifier(cfg.get("local_table", "local_centaurus_water_pumps"), "local_table")
    conn = None
    cursor = None
    try:
        conn = _get_sqlite_connection()
        cursor = conn.cursor()
        cursor.execute(
            f"SELECT COALESCE(SUM(CASE WHEN synced = 0 THEN 1 ELSE 0 END), 0), COUNT(*) FROM {local_table}"
        )
        row = cursor.fetchone()
        return (int(row[0]), int(row[1])) if row else (0, 0)
    except Exception as exc:
        logger.exception("Failed to query SQLite counts: %s", exc)
        return (0, 0)
    finally:
        safe_close(cursor, conn)


def cleanup_old_synced_rows():
    """Delete synced rows older than SQLITE_RETENTION_DAYS to keep local SQLite compact."""
    cfg = _get_cfg()
    local_table = _validate_identifier(cfg.get("local_table", "local_centaurus_water_pumps"), "local_table")
    retention_days = int(cfg.get("SQLITE_RETENTION_DAYS", 7))
    cutoff = (datetime.now() - timedelta(days=retention_days)).strftime("%Y-%m-%d %H:%M:%S")

    conn = None
    cursor = None
    failed = False
    try:
        with _sqlite_write_lock:
            conn = _get_sqlite_connection()
            cursor = conn.cursor()
            cursor.execute(
                f"DELETE FROM {local_table} WHERE synced = 1 AND synced_at IS NOT NULL AND synced_at < ?",
                (cutoff,),
            )
            deleted = cursor.rowcount
            cursor.execute(
                f"DELETE FROM {LOCAL_ALERTS_TABLE} WHERE synced = 1 AND synced_at IS NOT NULL AND synced_at < ?",
                (cutoff,),
            )
            deleted_alerts = cursor.rowcount
            conn.commit()
        if deleted > 0 or deleted_alerts > 0:
            logger.info(
                "Cleaned up %d old synced reading(s) and %d alert(s) older than %d days",
                deleted,
                deleted_alerts,
                retention_days,
            )
        return deleted
    except Exception as exc:
        failed = True
        logger.exception("Failed to clean up old synced SQLite rows: %s", exc)
        return 0
    finally:
        safe_close(cursor, conn, rollback=failed)


# ===========================================
# Cloud MySQL Operations & Sync
# ===========================================


def open_mysql_connection():
    """Open a direct cloud MySQL connection using config.json settings."""
    cfg = _get_cfg()
    mysql_cfg = cfg["mysql"]
    conn = mysql.connector.connect(
        host=mysql_cfg["host"],
        port=int(mysql_cfg.get("port", 3306)),
        user=mysql_cfg["user"],
        password=mysql_cfg["password"],
        database=mysql_cfg["database"],
        connection_timeout=int(mysql_cfg.get("connect_timeout_sec", 10)),
        autocommit=False,
    )
    return conn


def verify_cloud_mysql_startup():
    """Verify cloud MySQL connectivity and required tables at startup without crashing on failure."""
    global _last_mysql_fail_ts, _mysql_was_down, _test_table_verified, _test_alerts_table_verified

    cfg = _get_cfg()
    db_retry_sec = int(cfg.get("DB_RETRY_INTERVAL_SEC", 120))
    test_table = _validate_identifier(cfg["tables"]["test_table"], "test_table")
    test_alerts_table = _validate_identifier(
        cfg["tables"].get("test_alerts_table", "test_centaurus_alerts"),
        "test_alerts_table",
    )
    pumps_table = "centaurus_water_pumps"

    conn = None
    cursor = None
    try:
        conn = open_mysql_connection()
        ensure_test_table_exists(conn, test_table)
        _test_table_verified = True
        ensure_test_alerts_table_exists(conn, test_alerts_table)
        _test_alerts_table_verified = True

        cursor = conn.cursor()
        cursor.execute("SHOW TABLES LIKE %s", (pumps_table,))
        pumps_exists = cursor.fetchone() is not None
        if not pumps_exists:
            logger.warning("Cloud MySQL table '%s' was not found in %s", pumps_table, cfg["mysql"]["database"])

        _last_mysql_fail_ts = None
        _mysql_was_down = False
        status_store.set_system_status("mysql", "Connected")
        status_store.add_event(
            f"Cloud MySQL connected ({cfg['mysql']['database']})",
            level="OK",
        )
        logger.info(
            "Cloud MySQL connected & verified (%s:%s/%s; %s=OK, %s=OK, %s=%s)",
            cfg["mysql"]["host"],
            cfg["mysql"]["port"],
            cfg["mysql"]["database"],
            test_table,
            test_alerts_table,
            pumps_table,
            "OK" if pumps_exists else "MISSING",
            extra=GREEN_EXTRA,
        )
        return True
    except Exception as exc:
        _last_mysql_fail_ts = time.monotonic()
        _mysql_was_down = True
        status_store.set_system_status("mysql", "Retrying")
        logger.error(
            "Cloud MySQL startup check failed (next retry in %ds): %s",
            db_retry_sec,
            exc,
        )
        return False
    finally:
        safe_close(cursor, conn)


def ensure_test_table_exists(mysql_conn, test_table):
    """Create test_centaurus_water_tank in cloud MySQL if it does not exist."""
    table = _validate_identifier(test_table, "test_table")
    cursor = None
    try:
        cursor = mysql_conn.cursor()
        cursor.execute(
            f"""
            CREATE TABLE IF NOT EXISTS `{table}` (
                `id` INT NOT NULL AUTO_INCREMENT,
                `tank_id` VARCHAR(64) NOT NULL,
                `tank_name` VARCHAR(100) NOT NULL,
                `tank_level_percentage` INT NOT NULL,
                `tank_level_litres` INT NOT NULL,
                `dt` DATETIME NOT NULL,
                `controller_net_id` VARCHAR(64) NOT NULL DEFAULT '',
                `inserted_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (`id`),
                UNIQUE KEY `uq_test_tank_dt_ctrl` (`tank_id`, `dt`, `controller_net_id`),
                KEY `idx_test_tank_dt` (`tank_id`, `dt`)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
            """
        )
        mysql_conn.commit()
    finally:
        safe_close(cursor, None)


def ensure_test_alerts_table_exists(mysql_conn, alerts_table):
    """Create test_centaurus_alerts in cloud MySQL if it does not exist."""
    table = _validate_identifier(alerts_table, "test_alerts_table")
    cursor = None
    try:
        cursor = mysql_conn.cursor()
        cursor.execute(
            f"""
            CREATE TABLE IF NOT EXISTS `{table}` (
                `id` INT NOT NULL AUTO_INCREMENT,
                `dt` DATETIME NOT NULL,
                `type` INT NOT NULL,
                `message` VARCHAR(300) NOT NULL,
                `ack` TINYINT DEFAULT 0,
                PRIMARY KEY (`id`),
                KEY `idx_{table}_dt` (`dt`)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
            """
        )
        mysql_conn.commit()
    finally:
        safe_close(cursor, None)


def _sync_alerts_batch(mysql_conn, mysql_cursor, sqlite_conn, sqlite_cursor, target_alerts_table, batch_size):
    """Sync unsynced local alerts to cloud MySQL alerts table, returning count synced."""
    total_synced = 0
    while True:
        sqlite_cursor.execute(
            f"""
            SELECT id, dt, type, message, ack
            FROM {LOCAL_ALERTS_TABLE}
            WHERE synced = 0
            ORDER BY id ASC
            LIMIT ?
            """,
            (batch_size,),
        )
        batch_rows = sqlite_cursor.fetchall()
        if not batch_rows:
            break

        values = [(row[1], row[2], row[3], row[4]) for row in batch_rows]
        mysql_cursor.executemany(
            f"""
            INSERT INTO `{target_alerts_table}` (dt, type, message, ack)
            VALUES (%s, %s, %s, %s)
            """,
            values,
        )
        mysql_conn.commit()

        row_ids = [row[0] for row in batch_rows]
        placeholders = ", ".join(["?"] * len(row_ids))
        synced_at = now_timestamp_str()
        with _sqlite_write_lock:
            sqlite_cursor.execute(
                f"UPDATE {LOCAL_ALERTS_TABLE} SET synced = 1, synced_at = ? WHERE id IN ({placeholders})",
                [synced_at] + row_ids,
            )
            sqlite_conn.commit()

        total_synced += len(row_ids)
    return total_synced


def _insert_real_table_idempotent(mysql_cursor, target_table, batch_rows):
    """Insert batch rows into the real table without creating duplicates on retry."""
    if not batch_rows:
        return 0

    keys = [(row[1], row[5]) for row in batch_rows]  # (tank_id, dt)
    existing = set()
    # Query existing (tank_id, dt) in chunks to avoid oversized IN clauses
    for idx in range(0, len(keys), 200):
        chunk = keys[idx : idx + 200]
        conds = " OR ".join(["(tank_id = %s AND dt = %s)"] * len(chunk))
        params = [val for pair in chunk for val in pair]
        mysql_cursor.execute(
            f"SELECT tank_id, DATE_FORMAT(dt, '%Y-%m-%d %H:%i:%s') FROM `{target_table}` WHERE {conds}",
            params,
        )
        for t_id, dt_val in mysql_cursor.fetchall():
            existing.add((t_id, dt_val))

    to_insert = [
        (row[1], row[2], row[3], row[4], row[5])
        for row in batch_rows
        if (row[1], row[5]) not in existing
    ]
    if not to_insert:
        return 0

    mysql_cursor.executemany(
        f"""
        INSERT INTO `{target_table}`
        (tank_id, tank_name, tank_level_percentage, tank_level_litres, dt)
        VALUES (%s, %s, %s, %s, %s)
        """,
        to_insert,
    )
    return mysql_cursor.rowcount


def sync_sqlite_to_mysql():
    """Sync unsynced SQLite rows and alerts to cloud MySQL in batches, marking synced=1 only after commit."""
    global _last_mysql_fail_ts, _mysql_was_down, _test_table_verified, _test_alerts_table_verified

    cfg = _get_cfg()
    local_table = _validate_identifier(cfg.get("local_table", "local_centaurus_water_pumps"), "local_table")
    test_mode = bool(cfg.get("TEST_MODE", True))
    target_table = _validate_identifier(
        cfg["tables"]["test_table"] if test_mode else cfg["tables"]["real_table"],
        "target_table",
    )
    target_alerts_table = _validate_identifier(
        cfg["tables"].get("test_alerts_table", "test_centaurus_alerts")
        if test_mode
        else cfg["tables"].get("real_alerts_table", "centaurus_alerts"),
        "target_alerts_table",
    )
    batch_size = int(cfg.get("SYNC_BATCH_SIZE", 500))
    db_retry_sec = int(cfg.get("DB_RETRY_INTERVAL_SEC", 120))

    # Quick check on SQLite before touching MySQL
    unsynced_count, total_count = get_sqlite_counts()
    unsynced_alerts, _ = get_sqlite_alert_counts()
    status_store.update_data_flow(local_total=total_count, waiting_upload=unsynced_count)
    if unsynced_count == 0 and unsynced_alerts == 0:
        logger.info("SQLite -> MySQL sync: 0 unsynced rows to send")
        return True

    # Enforce DB_RETRY_INTERVAL_SEC (120 s) so we never hammer a down MySQL server
    if _last_mysql_fail_ts is not None:
        elapsed = time.monotonic() - _last_mysql_fail_ts
        if elapsed < db_retry_sec:
            remaining = int(db_retry_sec - elapsed)
            status_store.set_system_status("mysql", "Retrying")
            logger.warning(
                "MySQL reconnect backoff active (%ds remaining of %ds); %d SQLite rows buffered",
                remaining,
                db_retry_sec,
                unsynced_count,
            )
            return False

    sqlite_conn = None
    sqlite_cursor = None
    mysql_conn = None
    mysql_cursor = None
    mysql_failed = False
    sqlite_failed = False

    try:
        mysql_conn = open_mysql_connection()
        _last_mysql_fail_ts = None
        if _mysql_was_down:
            logger.info(
                "Connected to cloud MySQL (%s:%s/%s, target=%s)",
                cfg["mysql"]["host"],
                cfg["mysql"]["port"],
                cfg["mysql"]["database"],
                target_table,
                extra=GREEN_EXTRA,
            )
            status_store.add_event("Cloud MySQL reconnected", level="OK")
            _mysql_was_down = False
        status_store.set_system_status("mysql", "Connected")

        if test_mode and not _test_table_verified:
            ensure_test_table_exists(mysql_conn, target_table)
            _test_table_verified = True
        if test_mode and not _test_alerts_table_verified:
            ensure_test_alerts_table_exists(mysql_conn, target_alerts_table)
            _test_alerts_table_verified = True

        mysql_cursor = mysql_conn.cursor()
        sqlite_conn = _get_sqlite_connection()
        sqlite_cursor = sqlite_conn.cursor()

        total_synced = 0
        while True:
            sqlite_cursor.execute(
                f"""
                SELECT id, tank_id, tank_name, tank_level_percentage, tank_level_litres, dt, controller_net_id
                FROM {local_table}
                WHERE synced = 0
                ORDER BY id ASC
                LIMIT ?
                """,
                (batch_size,),
            )
            batch_rows = sqlite_cursor.fetchall()
            if not batch_rows:
                break

            if test_mode:
                values = [
                    (row[1], row[2], row[3], row[4], row[5], row[6])
                    for row in batch_rows
                ]
                mysql_cursor.executemany(
                    f"""
                    INSERT IGNORE INTO `{target_table}`
                    (tank_id, tank_name, tank_level_percentage, tank_level_litres, dt, controller_net_id)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    """,
                    values,
                )
            else:
                _insert_real_table_idempotent(mysql_cursor, target_table, batch_rows)

            # Commit MySQL FIRST; only mark SQLite rows synced=1 after commit succeeds
            mysql_conn.commit()

            row_ids = [row[0] for row in batch_rows]
            placeholders = ", ".join(["?"] * len(row_ids))
            synced_at = now_timestamp_str()
            with _sqlite_write_lock:
                sqlite_cursor.execute(
                    f"UPDATE {local_table} SET synced = 1, synced_at = ? WHERE id IN ({placeholders})",
                    [synced_at] + row_ids,
                )
                sqlite_conn.commit()

            total_synced += len(row_ids)

        total_alerts_synced = _sync_alerts_batch(
            mysql_conn,
            mysql_cursor,
            sqlite_conn,
            sqlite_cursor,
            target_alerts_table,
            batch_size,
        )

        new_unsynced, new_total = get_sqlite_counts()
        status_store.update_data_flow(
            local_total=new_total,
            waiting_upload=new_unsynced,
            last_upload_at=datetime.now().strftime("%H:%M:%S"),
            last_upload_count=total_synced,
        )
        status_store.add_event(
            f"Uploaded {total_synced} row(s) to {target_table}"
            + (f" & {total_alerts_synced} alert(s) to {target_alerts_table}" if total_alerts_synced else ""),
            level="OK",
        )
        logger.info(
            "Synced %d SQLite row(s) to '%s' and %d alert(s) to '%s' (TEST_MODE=%s)",
            total_synced,
            target_table,
            total_alerts_synced,
            target_alerts_table,
            test_mode,
        )
        return True

    except mysql.connector.Error as err:
        mysql_failed = True
        _last_mysql_fail_ts = time.monotonic()
        _mysql_was_down = True
        status_store.set_system_status("mysql", "Retrying")
        logger.exception("Cloud MySQL sync error (next retry in %ds): %s", db_retry_sec, err)
        return False
    except Exception as exc:
        mysql_failed = True
        sqlite_failed = True
        _last_mysql_fail_ts = time.monotonic()
        _mysql_was_down = True
        status_store.set_system_status("mysql", "Retrying")
        logger.exception("Unexpected error during SQLite -> MySQL sync: %s", exc)
        return False
    finally:
        safe_close(mysql_cursor, mysql_conn, rollback=mysql_failed)
        safe_close(sqlite_cursor, sqlite_conn, rollback=sqlite_failed)


# Backward-compatible aliases
def insert_tank_records_batch(data_list):
    return save_tank_readings_to_sqlite(data_list)


def insert_tank_batch_to_local(data_list):
    return save_tank_readings_to_sqlite(data_list)


def transfer_and_delete_data(*_args, **_kwargs):
    return sync_sqlite_to_mysql()
