import json
import logging
from logging.handlers import RotatingFileHandler
import os
import queue
import signal
import sys
import threading
import time
from datetime import datetime

LOG_DIR = os.environ.get(
    "CENTAURUS_LOG_DIR",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "logs"),
)
LOG_FILE = os.path.join(LOG_DIR, "centaurus_water_tanks.log")
ERROR_LOG_FILE = os.path.join(LOG_DIR, "centaurus_water_tanks_error.log")
LOG_MAX_BYTES = 5 * 1024 * 1024  # 5 MB
LOG_BACKUP_COUNT = 5


def _resolve_log_level():
    """Resolve log level from CENTAURUS_LOG_LEVEL env var, defaulting to INFO."""
    level_name = os.environ.get("CENTAURUS_LOG_LEVEL", "INFO").strip().upper()
    level = getattr(logging, level_name, None)
    return level if isinstance(level, int) else logging.INFO


def _install_exception_hooks():
    """Ensure uncaught main-thread and worker-thread exceptions are written to logs."""
    def _sys_excepthook(exc_type, exc_value, exc_traceback):
        if issubclass(exc_type, KeyboardInterrupt):
            sys.__excepthook__(exc_type, exc_value, exc_traceback)
            return
        logging.getLogger(__name__).critical(
            "Uncaught exception", exc_info=(exc_type, exc_value, exc_traceback)
        )

    def _thread_excepthook(args):
        if issubclass(args.exc_type, SystemExit):
            return
        logging.getLogger(__name__).critical(
            "Uncaught exception in thread %s",
            args.thread.name if args.thread else "unknown",
            exc_info=(args.exc_type, args.exc_value, args.exc_traceback),
        )

    sys.excepthook = _sys_excepthook
    if hasattr(threading, "excepthook"):
        threading.excepthook = _thread_excepthook


class _CleanLogFormatter(logging.Formatter):
    """Align log columns and normalize noisy logger/thread names for readability."""

    def format(self, record):
        record.logger_label = "main" if record.name == "__main__" else record.name
        thread_name = (record.threadName or "MainThread").rstrip("-")
        if len(thread_name) > 15:
            thread_name = thread_name[:15]
        record.thread_label = thread_name
        return super().format(record)


def _configure_logging():
    """Configure unified stdout, main rotating file, and error-only rotating file logging."""
    formatter = _CleanLogFormatter(
        "%(asctime)s | %(levelname)-8s | %(thread_label)-15s | %(logger_label)-12s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    log_level = _resolve_log_level()

    root_logger = logging.getLogger()
    root_logger.setLevel(log_level)
    root_logger.handlers.clear()

    # Silence verbose third-party plugin registration logs from mysql.connector
    logging.getLogger("mysql.connector").setLevel(logging.WARNING)

    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setLevel(log_level)
    stream_handler.setFormatter(formatter)
    root_logger.addHandler(stream_handler)

    try:
        os.makedirs(LOG_DIR, exist_ok=True)
        file_handler = RotatingFileHandler(
            LOG_FILE,
            maxBytes=LOG_MAX_BYTES,
            backupCount=LOG_BACKUP_COUNT,
            encoding="utf-8",
        )
        file_handler.setLevel(log_level)
        file_handler.setFormatter(formatter)
        root_logger.addHandler(file_handler)

        error_handler = RotatingFileHandler(
            ERROR_LOG_FILE,
            maxBytes=LOG_MAX_BYTES,
            backupCount=LOG_BACKUP_COUNT,
            encoding="utf-8",
        )
        error_handler.setLevel(logging.ERROR)
        error_handler.setFormatter(formatter)
        root_logger.addHandler(error_handler)
    except OSError as e:
        root_logger.warning("Failed to initialize file logging at %s: %s", LOG_FILE, e)

    _install_exception_hooks()


_configure_logging()

import pyads  # noqa: E402

import database as db  # noqa: E402
import gvl  # noqa: E402
import mqtt_service as mqtt  # noqa: E402
import plc  # noqa: E402

logger = logging.getLogger(__name__)

POLL_INTERVAL_SECONDS = 2.0
ERROR_RETRY_SECONDS = 5.0
PLC_ERROR_LOG_INTERVAL_SECONDS = 60.0
HEARTBEAT_INTERVAL_SECONDS = 300.0

_stop_event = threading.Event()
_db_queue = queue.Queue(maxsize=50)
_plc_connections = {}
_plc_offline_log_times = {}

_bucket_lock = threading.Lock()
_last_written_bucket = None
_inflight_bucket = None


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
        except Exception as e:
            logger.debug("Error closing PLC connection %s: %s", net_id, e)


def _close_all_plc_connections():
    """Close all cached PLC ADS connections on shutdown."""
    for net_id in list(_plc_connections.keys()):
        _close_plc_connection(net_id)


def _db_worker():
    """Background worker that syncs buffered local data and persists 10-minute snapshots."""
    global _last_written_bucket, _inflight_bucket

    logger.info("DB sync worker started")
    while not _stop_event.is_set() or not _db_queue.empty():
        try:
            bucket, tank_records = _db_queue.get(timeout=1.0)
        except queue.Empty:
            continue
        except Exception as e:
            logger.exception("Unexpected error reading DB queue: %s", e)
            continue

        try:
            db.transfer_and_delete_data(
                db.local_conn_params,
                db.cloud_conn_params,
                db.local_table,
                db.cloud_table,
            )
            saved = db.insert_tank_records_batch(tank_records)
            if not saved:
                logger.error("Failed to save 10-minute tank snapshot for bucket %s", bucket)
            with _bucket_lock:
                if saved:
                    _last_written_bucket = bucket
                _inflight_bucket = None
        except Exception as e:
            logger.exception("Unhandled error in DB worker: %s", e)
            with _bucket_lock:
                _inflight_bucket = None
        finally:
            try:
                _db_queue.task_done()
            except ValueError:
                pass
    logger.info("DB sync worker stopped")


def _enqueue_tank_snapshot(dt, complete_database_data):
    """Queue a 10-minute tank snapshot once per 10-minute bucket without blocking PLC/MQTT."""
    global _last_written_bucket, _inflight_bucket

    if not complete_database_data:
        return

    # Trigger within the first 2 minutes of each 10-minute mark so slow cycles don't miss a slot
    if dt.minute % 10 > 1:
        return

    bucket = (dt.year, dt.month, dt.day, dt.hour, dt.minute // 10)
    with _bucket_lock:
        if bucket == _last_written_bucket or bucket == _inflight_bucket:
            return
        _inflight_bucket = bucket

    try:
        _db_queue.put_nowait((bucket, list(complete_database_data)))
        logger.info(
            "Queued 10-minute tank snapshot for bucket %s (%d tanks)",
            bucket,
            len(complete_database_data),
        )
    except queue.Full:
        logger.error("DB write queue is full; falling back to synchronous local insert")
        with _bucket_lock:
            _inflight_bucket = None
        try:
            if db.insert_tank_batch_to_local(complete_database_data):
                with _bucket_lock:
                    _last_written_bucket = bucket
        except Exception as e:
            logger.exception("Fallback local insert failed: %s", e)
    except Exception as e:
        logger.exception("Failed to enqueue DB snapshot: %s", e)
        with _bucket_lock:
            _inflight_bucket = None


def _poll_single_controller(controller, dtype_name, data_sendable, water_tanks_db_data):
    """Read all configured items/parameters for one PLC controller safely."""
    net_id = controller.get("controller_net_id")
    if not net_id:
        logger.warning("Skipping controller entry missing controller_net_id: %s", controller)
        return False

    try:
        plc_obj = _get_or_open_plc_connection(net_id, gvl.controller_port)
        if net_id in _plc_offline_log_times:
            _plc_offline_log_times.pop(net_id, None)
            logger.info("PLC controller %s reconnected and is back online", net_id)
    except Exception as e:
        now = time.monotonic()
        last_logged = _plc_offline_log_times.get(net_id)
        if last_logged is None or (now - last_logged) >= PLC_ERROR_LOG_INTERVAL_SECONDS:
            _plc_offline_log_times[net_id] = now
            logger.warning(
                "Failed to open ADS connection to %s (throttled to %.0fs): %s",
                net_id,
                PLC_ERROR_LOG_INTERVAL_SECONDS,
                e,
            )
        _close_plc_connection(net_id)
        return False

    for item in controller.get("items", []):
        try:
            item_table_data = {"id": item["id"], "name": item["name"]}
            item_has_db_value = False

            for param in item.get("parameters", []):
                var_name = param.get("PLCVariableName")
                mqtt_name = param.get("MQTTVariableName")
                data_type = param.get("PLCVariableDataType")
                if not var_name or not mqtt_name or data_type is None:
                    logger.warning("Skipping incomplete parameter config on %s: %s", net_id, param)
                    continue

                try:
                    value = plc_obj.read_by_name(f"GVL.{var_name}", data_type)
                    data_sendable["data"][mqtt_name] = value

                    if "columnName" in param and dtype_name == "waterTanks":
                        item_table_data[param["columnName"]] = value
                        item_has_db_value = True
                except pyads.ADSError as e:
                    logger.warning("ADS read error on %s for GVL.%s: %s", net_id, var_name, e)
                except Exception as e:
                    logger.warning("Unexpected error reading %s GVL.%s: %s", net_id, var_name, e)
                    _close_plc_connection(net_id)
                    return False

            if dtype_name == "waterTanks" and item_has_db_value:
                water_tanks_db_data.append(item_table_data)
        except Exception as e:
            logger.exception("Error processing item on controller %s: %s", net_id, e)

    return True


def _log_heartbeat_if_due(last_heartbeat, total_controllers, connected_controllers, tank_count):
    """Emit a periodic health summary so normal operation and queue depth are observable."""
    now = time.monotonic()
    if (now - last_heartbeat) < HEARTBEAT_INTERVAL_SECONDS:
        return last_heartbeat

    with _bucket_lock:
        last_bucket = _last_written_bucket

    logger.info(
        "Heartbeat: controllers=%d/%d connected, tanks_polled=%d, mqtt_connected=%s, "
        "db_queue=%d, last_db_bucket=%s",
        connected_controllers,
        total_controllers,
        tank_count,
        mqtt.is_connected(),
        _db_queue.qsize(),
        last_bucket,
    )
    return now


def data_retrieval_repeater():
    """Poll PLC controllers continuously, publish MQTT on demand, and queue 10-min DB writes."""
    last_heartbeat = time.monotonic()

    while not _stop_event.is_set():
        try:
            dt = datetime.now()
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
                        ):
                            connected_controllers += 1

                    if publish_requested:
                        topic = device_type.get("mqtt_topic")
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
                except Exception as e:
                    logger.exception("Error processing device_type cycle: %s", e)

            if water_tanks_db_data:
                _enqueue_tank_snapshot(dt, water_tanks_db_data)

            last_heartbeat = _log_heartbeat_if_due(
                last_heartbeat,
                total_controllers,
                connected_controllers,
                len(water_tanks_db_data),
            )
        except Exception as e:
            logger.exception("Unexpected error in data_retrieval_repeater iteration: %s", e)

        _stop_event.wait(POLL_INTERVAL_SECONDS)


def _handle_shutdown_signal(signum, _frame):
    """Signal handler for clean termination under systemd, Docker, or console."""
    logger.info("Shutdown signal (%s) received; stopping gracefully...", signum)
    _stop_event.set()


def main():
    """Application entrypoint that supervises telemetry and recovers from transient failures."""
    signal.signal(signal.SIGINT, _handle_shutdown_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_shutdown_signal)

    logger.info("=" * 80)
    logger.info(
        "Starting Centaurus water tank telemetry service (poll=%.1fs, level=%s)",
        POLL_INTERVAL_SECONDS,
        logging.getLevelName(_resolve_log_level()),
    )
    logger.info("Log files: main=%s | errors=%s", LOG_FILE, ERROR_LOG_FILE)
    db_thread = threading.Thread(target=_db_worker, name="db-sync-worker", daemon=False)
    db_thread.start()

    try:
        while not _stop_event.is_set():
            try:
                if not mqtt.connect(stop_event=_stop_event):
                    logger.info("MQTT connect aborted due to shutdown signal")
                    break

                # Startup availability check logs offline PLCs without permanently blocking healthy ones
                plc.check_controller_availability(stop_event=_stop_event, max_attempts=3)
                if _stop_event.is_set():
                    break

                logger.info("Entering PLC polling loop")
                data_retrieval_repeater()
            except Exception as e:
                logger.exception(
                    "Unexpected error in main supervision loop; restarting in %.0fs: %s",
                    ERROR_RETRY_SECONDS,
                    e,
                )
                _close_all_plc_connections()
                if _stop_event.wait(ERROR_RETRY_SECONDS):
                    break
    finally:
        _stop_event.set()
        _close_all_plc_connections()
        mqtt.disconnect()
        db_thread.join(timeout=15)
        logger.info("Centaurus water tank telemetry service stopped cleanly.")


if __name__ == "__main__":
    main()
