import json
import logging
from logging.handlers import RotatingFileHandler
import os
import queue
import signal
import sys
import threading
from datetime import datetime

LOG_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "logs")
LOG_FILE = os.path.join(LOG_DIR, "centaurus_water_tanks.log")
LOG_MAX_BYTES = 5 * 1024 * 1024  # 5 MB
LOG_BACKUP_COUNT = 5


def _configure_logging():
    """Configure unified stdout and rotating file logging before importing project modules."""
    formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(name)s - %(message)s")

    root_logger = logging.getLogger()
    root_logger.setLevel(logging.INFO)
    root_logger.handlers.clear()

    stream_handler = logging.StreamHandler(sys.stdout)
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
        file_handler.setFormatter(formatter)
        root_logger.addHandler(file_handler)
    except OSError as e:
        root_logger.warning("Failed to initialize file logging at %s: %s", LOG_FILE, e)


_configure_logging()

import pyads  # noqa: E402

import database as db  # noqa: E402
import gvl  # noqa: E402
import mqtt_service as mqtt  # noqa: E402
import plc  # noqa: E402

logger = logging.getLogger(__name__)

POLL_INTERVAL_SECONDS = 2.0
ERROR_RETRY_SECONDS = 5.0

_stop_event = threading.Event()
_db_queue = queue.Queue(maxsize=50)
_plc_connections = {}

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
        return

    try:
        plc_obj = _get_or_open_plc_connection(net_id, gvl.controller_port)
    except Exception as e:
        logger.warning("Failed to open ADS connection to %s: %s", net_id, e)
        _close_plc_connection(net_id)
        return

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
                    return

            if dtype_name == "waterTanks" and item_has_db_value:
                water_tanks_db_data.append(item_table_data)
        except Exception as e:
            logger.exception("Error processing item on controller %s: %s", net_id, e)


def data_retrieval_repeater():
    """Poll PLC controllers continuously, publish MQTT on demand, and queue 10-min DB writes."""
    while not _stop_event.is_set():
        try:
            dt = datetime.now()
            publish_requested = gvl.consume_mqtt_publish_request()
            water_tanks_db_data = []

            for device_type in gvl.parameter_list:
                try:
                    dtype_name = device_type.get("device_type", "unknown")
                    data_sendable = {
                        "device_type": dtype_name,
                        "data": {},
                    }

                    for controller in device_type.get("controllers", []):
                        _poll_single_controller(
                            controller,
                            dtype_name,
                            data_sendable,
                            water_tanks_db_data,
                        )

                    if publish_requested:
                        topic = device_type.get("mqtt_topic")
                        if topic:
                            logger.info("Publishing MQTT snapshot to topic %s", topic)
                            mqtt.publish(topic, json.dumps(data_sendable))
                        else:
                            logger.warning("Missing mqtt_topic for device_type %s", dtype_name)
                except Exception as e:
                    logger.exception("Error processing device_type cycle: %s", e)

            if water_tanks_db_data:
                _enqueue_tank_snapshot(dt, water_tanks_db_data)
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

    logger.info(
        "Starting Centaurus water tank telemetry service (poll=%.1fs, log=%s)",
        POLL_INTERVAL_SECONDS,
        LOG_FILE,
    )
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
