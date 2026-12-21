from datetime import datetime
import json
import logging
import os
import signal
import sys
import threading
import time

# Configure default logging early so config_loader validation messages are captured
from logging_setup import configure_logging
configure_logging()

import pyads  # noqa: E402

from config_loader import load_config  # noqa: E402
from dashboard import DashboardEventHandler, start_dashboard_thread, status_store  # noqa: E402
import database as db  # noqa: E402
import gvl  # noqa: E402
import mqtt_service as mqtt  # noqa: E402
import plc  # noqa: E402
import telegram_service as tg  # noqa: E402

logger = logging.getLogger(__name__)

HEARTBEAT_INTERVAL_SECONDS = 300.0
_CLEANUP_INTERVAL_SECONDS = 3600.0
_INITIAL_SYNC_DELAY_SECONDS = 5.0

_stop_event = threading.Event()
_plc_connections = {}
_plc_offline_logged = set()
_plc_backoff = {}

_state_lock = threading.Lock()
_poll_last_beat = time.monotonic()
_sync_last_beat = time.monotonic()
_db_thread = None
_db_thread_lock = threading.Lock()
_tank_alert_last_sent = {}


def _is_dashboard_enabled(cfg):
    """Determine whether the live terminal dashboard should be active."""
    if "--no-dashboard" in sys.argv:
        return False
    env_flag = os.environ.get("CENTAURUS_NO_DASHBOARD", "").strip().lower()
    if env_flag in ("1", "true", "yes"):
        return False
    return bool(cfg.get("DASHBOARD_ENABLED", True))


def _apply_config_to_modules(cfg, dashboard_enabled=True):
    """Propagate validated config.json settings to all runtime modules."""
    event_handler = DashboardEventHandler(status_store) if dashboard_enabled else None
    log_file, error_log_file = configure_logging(
        cfg.get("logging"),
        console_enabled=not dashboard_enabled,
        event_handler=event_handler,
    )
    status_store.configure(cfg)
    db.configure(cfg)
    mqtt.configure(cfg)
    tg.configure(cfg)

    plc_cfg = cfg.get("plc", {})
    gvl.controller_port = int(plc_cfg.get("port", gvl.controller_port))

    # Map controller names and ports from config.json onto gvl.parameter_list (single source of truth)
    cfg_controllers = {
        c.get("controller_net_id"): c
        for c in plc_cfg.get("controllers", [])
        if c.get("controller_net_id")
    }
    for device_type in gvl.parameter_list:
        for ctrl in device_type.get("controllers", []):
            net_id = ctrl.get("controller_net_id")
            if net_id in cfg_controllers:
                cfg_ctrl = cfg_controllers[net_id]
                if cfg_ctrl.get("controller_name"):
                    ctrl["controller_name"] = cfg_ctrl["controller_name"]
                if cfg_ctrl.get("port") is not None:
                    ctrl["port"] = int(cfg_ctrl["port"])

    mqtt_cfg = cfg.get("mqtt", {})
    gvl.mqtt_broker_details = {
        "server_url": mqtt_cfg.get("host", ""),
        "port": mqtt_cfg.get("port", 8883),
        "ssl_port": mqtt_cfg.get("ssl_port", 8883),
        "user": mqtt_cfg.get("username", ""),
        "pass": mqtt_cfg.get("password", ""),
    }
    return log_file, error_log_file


def _get_or_open_plc_connection(net_id, port):
    """Reuse an open pyads connection per controller net_id instead of leaking handles."""
    conn = _plc_connections.get(net_id)
    if conn is not None and getattr(conn, "is_open", False):
        return conn

    if conn is not None:
        logger.warning("Cached ADS connection to %s is closed; reopening", net_id)
        _close_plc_connection(net_id)

    conn = pyads.Connection(net_id, port)
    conn.open()
    _plc_connections[net_id] = conn
    logger.info("Opened ADS connection to PLC %s:%s", net_id, port)
    return conn


def _close_plc_connection(net_id):
    """Safely close and remove a cached PLC ADS connection."""
    conn = _plc_connections.pop(net_id, None)
    if conn is not None:
        try:
            conn.close()
            logger.info("Closed ADS connection to PLC %s", net_id)
        except Exception as exc:
            logger.debug("Error closing PLC connection %s: %s", net_id, exc)


def _close_all_plc_connections():
    """Close all cached PLC ADS connections on shutdown."""
    for net_id in list(_plc_connections.keys()):
        _close_plc_connection(net_id)


def _record_plc_failure(net_id, name, err):
    """Apply per-controller exponential backoff and log once per Online->Offline transition."""
    now = time.monotonic()
    state = _plc_backoff.get(net_id, {"failures": 0, "next_retry": 0.0})
    failures = state["failures"] + 1
    backoff_sec = min(2.0 * (2 ** (failures - 1)), 60.0)
    next_retry = now + backoff_sec
    _plc_backoff[net_id] = {"failures": failures, "next_retry": next_retry}

    status_store.update_plc_status(net_id, name, online=False, next_retry_mono=next_retry)

    if net_id not in _plc_offline_logged:
        _plc_offline_logged.add(net_id)
        logger.warning(
            "PLC %s (%s) went offline (retry in %.0fs): %s",
            name,
            net_id,
            backoff_sec,
            err,
        )
    _close_plc_connection(net_id)


def _clear_plc_failure(net_id, name):
    """Reset backoff state when a PLC controller responds normally."""
    was_offline = (net_id in _plc_backoff) or (net_id in _plc_offline_logged)
    _plc_backoff.pop(net_id, None)
    _plc_offline_logged.discard(net_id)

    status_store.update_plc_status(
        net_id,
        name,
        online=True,
        last_read_at=datetime.now().strftime("%H:%M:%S"),
    )
    if was_offline:
        logger.info("PLC controller %s (%s) reconnected and is back online", name, net_id)
        status_store.add_event(f"PLC {name} is back online", level="OK")


def _poll_single_controller(controller, dtype_name, data_sendable, water_tanks_db_data, default_port):
    """Read all configured items/parameters for one PLC controller safely."""
    net_id = controller.get("controller_net_id")
    name = controller.get("controller_name") or net_id
    if not net_id:
        logger.warning("Skipping controller entry missing controller_net_id: %s", controller)
        return False

    # Respect per-controller backoff without blocking healthy controllers
    state = _plc_backoff.get(net_id)
    if state and time.monotonic() < state["next_retry"]:
        return False

    port = int(controller.get("port", default_port))
    try:
        plc_obj = _get_or_open_plc_connection(net_id, port)
    except Exception as exc:
        _record_plc_failure(net_id, name, exc)
        return False

    ads_errors = 0
    for item in controller.get("items", []):
        try:
            item_table_data = {
                "id": item["id"],
                "name": item["name"],
                "controller_net_id": net_id,
            }
            item_has_db_value = False

            for param in item.get("parameters", []):
                var_name = param.get("PLCVariableName")
                mqtt_name = param.get("MQTTVariableName")
                data_type = param.get("PLCVariableDataType")
                if not var_name or not mqtt_name or data_type is None:
                    logger.warning("Skipping incomplete parameter config on %s (%s): %s", name, net_id, param)
                    continue

                try:
                    value = plc_obj.read_by_name(f"GVL.{var_name}", data_type)
                    data_sendable["data"][mqtt_name] = value

                    if "columnName" in param and dtype_name == "waterTanks":
                        item_table_data[param["columnName"]] = value
                        item_has_db_value = True
                except pyads.ADSError as exc:
                    ads_errors += 1
                    logger.warning("ADS read error on %s (%s) GVL.%s: %s", name, net_id, var_name, exc)
                    if ads_errors >= 3:
                        _record_plc_failure(net_id, name, exc)
                        return False
                except Exception as exc:
                    logger.exception("Unexpected error reading %s (%s) GVL.%s: %s", name, net_id, var_name, exc)
                    _record_plc_failure(net_id, name, exc)
                    return False

            if dtype_name == "waterTanks" and item_has_db_value:
                water_tanks_db_data.append(item_table_data)
        except Exception as exc:
            logger.exception("Error processing item on controller %s (%s): %s", name, net_id, exc)

    if ads_errors == 0:
        _clear_plc_failure(net_id, name)
    return True


def _sync_worker(cfg):
    """Background worker that syncs local SQLite -> cloud MySQL every SYNC_INTERVAL_SEC."""
    global _sync_last_beat
    sync_interval = int(cfg.get("SYNC_INTERVAL_SEC", 420))
    last_cleanup = time.monotonic()

    logger.info(
        "SQLite -> MySQL sync worker started (interval=%ds, batch=%d, test_mode=%s)",
        sync_interval,
        int(cfg.get("SYNC_BATCH_SIZE", 500)),
        bool(cfg.get("TEST_MODE", True)),
    )

    # Run one initial sync a few seconds after startup for quick verification
    status_store.update_data_flow(next_upload_mono=time.monotonic() + _INITIAL_SYNC_DELAY_SECONDS)
    if not _stop_event.wait(_INITIAL_SYNC_DELAY_SECONDS):
        try:
            with _state_lock:
                _sync_last_beat = time.monotonic()
            db.sync_sqlite_to_mysql()
        except Exception as exc:
            logger.exception("Initial SQLite -> MySQL sync failed: %s", exc)

    while not _stop_event.is_set():
        with _state_lock:
            _sync_last_beat = time.monotonic()

        status_store.update_data_flow(next_upload_mono=time.monotonic() + sync_interval)
        # Wait for SYNC_INTERVAL_SEC or until shutdown
        if _stop_event.wait(sync_interval):
            break

        try:
            with _state_lock:
                _sync_last_beat = time.monotonic()
            db.sync_sqlite_to_mysql()

            now = time.monotonic()
            if (now - last_cleanup) >= _CLEANUP_INTERVAL_SECONDS:
                db.cleanup_old_synced_rows()
                last_cleanup = now
        except Exception as exc:
            logger.exception("Unhandled error in SQLite -> MySQL sync worker: %s", exc)

    # Attempt one final flush on graceful shutdown if there is no active MySQL backoff
    try:
        db.sync_sqlite_to_mysql()
    except Exception as exc:
        logger.exception("Final shutdown sync attempt failed: %s", exc)
    logger.info("SQLite -> MySQL sync worker stopped")


def _start_sync_worker(cfg):
    """Start (or restart) the SQLite -> MySQL sync worker thread."""
    global _db_thread
    with _db_thread_lock:
        if _db_thread is not None and _db_thread.is_alive():
            return _db_thread
        _db_thread = threading.Thread(
            target=_sync_worker,
            args=(cfg,),
            name="db-sync-worker",
            daemon=False,
        )
        _db_thread.start()
        return _db_thread


def _watchdog_worker(cfg):
    """Monitor polling and sync worker liveness; auto-restart sync worker if it crashes."""
    watchdog_timeout = int(cfg.get("WATCHDOG_TIMEOUT_SEC", 60))
    check_interval = max(5.0, min(15.0, watchdog_timeout / 4.0))

    logger.info("Watchdog started (timeout=%ds)", watchdog_timeout)
    while not _stop_event.is_set():
        try:
            with _db_thread_lock:
                sync_alive = _db_thread is not None and _db_thread.is_alive()

            if not sync_alive and not _stop_event.is_set():
                logger.error("Watchdog detected dead db-sync-worker thread; auto-restarting...")
                tg.send_telegram_alert("Centaurus Water Tanks: db-sync-worker crashed and was restarted.")
                _start_sync_worker(cfg)

            with _state_lock:
                poll_age = time.monotonic() - _poll_last_beat

            if poll_age > watchdog_timeout:
                logger.warning(
                    "Watchdog: PLC polling loop heartbeat stale (%.1fs > %ds)",
                    poll_age,
                    watchdog_timeout,
                )
        except Exception as exc:
            logger.exception("Error in watchdog loop: %s", exc)

        _stop_event.wait(check_interval)
    logger.info("Watchdog stopped")


def _log_heartbeat_if_due(last_heartbeat, total_controllers, connected_controllers, tank_count):
    """Emit a periodic health summary so normal operation and SQLite buffer depth are observable."""
    now = time.monotonic()
    if (now - last_heartbeat) < HEARTBEAT_INTERVAL_SECONDS:
        return last_heartbeat

    unsynced, total_sqlite = db.get_sqlite_counts()
    logger.info(
        "Heartbeat: controllers=%d/%d connected, tanks_polled=%d, mqtt_connected=%s, "
        "sqlite_unsynced=%d, sqlite_total=%d",
        connected_controllers,
        total_controllers,
        tank_count,
        mqtt.is_connected(),
        unsynced,
        total_sqlite,
    )
    return now


def _evaluate_tank_alerts(cfg, tank_readings, dt_str):
    """Evaluate tank level readings against threshold and buffer alerts with per-tank cooldown."""
    alerts_cfg = cfg.get("alerts", {})
    if not alerts_cfg.get("enabled", True):
        return

    threshold = int(alerts_cfg.get("low_level_threshold_pct", 35))
    cooldown_sec = int(alerts_cfg.get("cooldown_sec", 1800))
    alert_type = int(alerts_cfg.get("alert_type", 2))
    now_mono = time.monotonic()

    alerts_to_save = []
    for item in tank_readings:
        pct = item.get("tank_level_percentage")
        if pct is None:
            continue
        pct = int(pct)
        if pct > threshold:
            continue

        tank_id = str(item.get("id") or item.get("name") or "")
        tank_name = str(item.get("name") or tank_id or "Unknown Tank")
        last_sent = _tank_alert_last_sent.get(tank_id)
        if last_sent is not None and (now_mono - last_sent) < cooldown_sec:
            continue

        _tank_alert_last_sent[tank_id] = now_mono
        msg = f"Low Water Level detected in {tank_name} - {pct}%"
        alerts_to_save.append(
            {
                "dt": dt_str,
                "type": alert_type,
                "message": msg,
                "ack": 0,
            }
        )
        logger.warning("Tank alert triggered: %s", msg)
        status_store.add_event(msg, level="WARN")

    if alerts_to_save:
        db.save_alerts_to_sqlite(alerts_to_save)


def data_retrieval_repeater(cfg):
    """Poll PLC controllers continuously, save to SQLite immediately, and publish MQTT on demand."""
    global _poll_last_beat
    poll_interval = float(cfg.get("POLL_INTERVAL_SEC", 2.0))
    default_port = int(cfg.get("plc", {}).get("port", gvl.controller_port))
    last_heartbeat = time.monotonic()

    while not _stop_event.is_set():
        with _state_lock:
            _poll_last_beat = time.monotonic()

        try:
            dt_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            publish_requested = gvl.consume_mqtt_publish_request()
            water_tanks_db_data = []
            total_controllers = 0
            connected_controllers = 0

            for device_type in gvl.parameter_list:
                try:
                    dtype_name = device_type.get("device_type", "unknown")
                    data_sendable = {
                        "device_type": dtype_name,
                        "data": {},
                    }

                    for controller in device_type.get("controllers", []):
                        total_controllers += 1
                        if _poll_single_controller(
                            controller,
                            dtype_name,
                            data_sendable,
                            water_tanks_db_data,
                            default_port,
                        ):
                            connected_controllers += 1
                        # Reset watchdog after EACH PLC read so slow/offline PLCs don't trigger false alerts
                        with _state_lock:
                            _poll_last_beat = time.monotonic()

                    if publish_requested:
                        topic = cfg.get("mqtt", {}).get("topic") or device_type.get("mqtt_topic")
                        if topic:
                            payload_json = json.dumps(data_sendable)
                            logger.info(
                                "Publishing MQTT snapshot to topic %s (%d keys, %d bytes)",
                                topic,
                                len(data_sendable["data"]),
                                len(payload_json),
                            )
                            mqtt.publish(topic, payload_json)
                        else:
                            logger.warning("Missing mqtt_topic for device_type %s", dtype_name)
                except Exception as exc:
                    logger.exception("Error processing device_type cycle: %s", exc)

            # Save PLC readings to local SQLite immediately on every read
            if water_tanks_db_data:
                db.save_tank_readings_to_sqlite(water_tanks_db_data, dt_str=dt_str)
                _evaluate_tank_alerts(cfg, water_tanks_db_data, dt_str)

            unsynced_count, total_sqlite = db.get_sqlite_counts()
            status_store.update_data_flow(local_total=total_sqlite, waiting_upload=unsynced_count)

            last_heartbeat = _log_heartbeat_if_due(
                last_heartbeat,
                total_controllers,
                connected_controllers,
                len(water_tanks_db_data),
            )
        except Exception as exc:
            logger.exception("Unexpected error in data_retrieval_repeater iteration: %s", exc)

        _stop_event.wait(poll_interval)


def _handle_shutdown_signal(signum, _frame):
    """Signal handler for clean termination under systemd, Docker, or console."""
    logger.info("Shutdown signal (%s) received; stopping gracefully...", signum)
    _stop_event.set()


def main():
    """Application entrypoint that supervises telemetry and recovers from transient failures."""
    signal.signal(signal.SIGINT, _handle_shutdown_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_shutdown_signal)

    cfg = load_config()
    dashboard_enabled = _is_dashboard_enabled(cfg)
    log_file, error_log_file = _apply_config_to_modules(cfg, dashboard_enabled=dashboard_enabled)

    logger.info("=" * 80)
    logger.info(
        "Starting Centaurus water tank telemetry service (poll=%.1fs, sync=%ds, test_mode=%s, dashboard=%s)",
        float(cfg.get("POLL_INTERVAL_SEC", 2.0)),
        int(cfg.get("SYNC_INTERVAL_SEC", 420)),
        bool(cfg.get("TEST_MODE", True)),
        dashboard_enabled,
    )
    logger.info("Log files: main=%s | errors=%s", log_file, error_log_file)

    # Verify cloud MySQL connectivity and tables at startup without stopping the app on failure
    db.verify_cloud_mysql_startup()

    if dashboard_enabled:
        start_dashboard_thread(_stop_event, refresh_sec=cfg.get("DASHBOARD_REFRESH_SEC", 3))

    _start_sync_worker(cfg)
    watchdog_thread = threading.Thread(
        target=_watchdog_worker,
        args=(cfg,),
        name="watchdog",
        daemon=True,
    )
    watchdog_thread.start()

    try:
        # Non-blocking MQTT connect so unreachable broker never blocks PLC/SQLite/MySQL
        mqtt.connect(stop_event=_stop_event)

        while not _stop_event.is_set():
            try:
                plc.check_controller_availability(
                    stop_event=_stop_event,
                    max_attempts=1,
                    default_port=cfg.get("plc", {}).get("port", gvl.controller_port),
                )
                if _stop_event.is_set():
                    break

                logger.info("Entering PLC polling loop")
                data_retrieval_repeater(cfg)
            except Exception as exc:
                logger.exception(
                    "Unexpected error in main supervision loop; restarting in 5s: %s",
                    exc,
                )
                _close_all_plc_connections()
                if _stop_event.wait(5):
                    break
    finally:
        _stop_event.set()
        _close_all_plc_connections()
        mqtt.disconnect()
        with _db_thread_lock:
            thread_to_join = _db_thread
        if thread_to_join is not None:
            thread_to_join.join(timeout=15)
        logger.info("Centaurus water tank telemetry service stopped cleanly.")


if __name__ == "__main__":
    main()
