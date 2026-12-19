from datetime import datetime
import logging
import time
import pyads
from dashboard import status_store
import gvl

logger = logging.getLogger(__name__)


def _check_single_controller(net_id, port):
    """Open a temporary ADS connection, verify controller availability, and always close it."""
    conn = pyads.Connection(net_id, port)
    try:
        conn.open()
        available = bool(conn.read_by_name("GVL.controller_available", pyads.PLCTYPE_BOOL))
        return available
    finally:
        try:
            conn.close()
        except Exception as exc:
            logger.debug("Error closing temporary PLC check connection %s: %s", net_id, exc)


def check_controller_availability(stop_event=None, max_attempts=3, default_port=None):
    """Check configured PLC controllers on startup without blocking execution forever."""
    port_fallback = int(default_port or gvl.controller_port)
    try:
        controllers = [
            controller
            for device_type in gvl.parameter_list
            for controller in device_type.get("controllers", [])
        ]
    except Exception as exc:
        logger.exception("Failed to read controller list from gvl.parameter_list: %s", exc)
        return False

    if not controllers:
        logger.warning("No PLC controllers configured in gvl.parameter_list")
        return False

    attempt = 0
    while stop_event is None or not stop_event.is_set():
        attempt += 1
        all_available = True
        unavailable = []
        attempt_limit = max_attempts if max_attempts is not None else "inf"
        logger.info("Checking %d PLC controller(s) (attempt %d/%s)...", len(controllers), attempt, attempt_limit)

        for controller in controllers:
            net_id = controller.get("controller_net_id")
            name = controller.get("controller_name", net_id)
            port = int(controller.get("port", port_fallback))
            if not net_id:
                logger.warning("[MISSING] %s is missing controller_net_id; marking unavailable", name)
                all_available = False
                unavailable.append(str(name))
                continue

            try:
                available = _check_single_controller(net_id, port)
                if available:
                    status_store.update_plc_status(
                        net_id,
                        name,
                        online=True,
                        last_read_at=datetime.now().strftime("%H:%M:%S"),
                    )
                    logger.info("[OK]      %s (%s:%s)", name, net_id, port)
                else:
                    status_store.update_plc_status(net_id, name, online=False)
                    logger.warning("[NOT RDY] %s (%s:%s) reported available=False", name, net_id, port)
                    all_available = False
                    unavailable.append(f"{name} ({net_id})")
            except Exception as exc:
                status_store.update_plc_status(net_id, name, online=False)
                logger.warning("[OFFLINE] %s (%s:%s) - %s", name, net_id, port, exc)
                all_available = False
                unavailable.append(f"{name} ({net_id})")

        if all_available:
            logger.info("All %d PLC controller(s) are available", len(controllers))
            return True

        if max_attempts is not None and attempt >= max_attempts:
            logger.warning(
                "Proceeding with polling loop after %d availability check attempts; "
                "offline/unavailable controllers will retry automatically: %s",
                attempt,
                ", ".join(unavailable),
            )
            return False

        if stop_event is not None:
            if stop_event.wait(5):
                logger.info("Controller availability check cancelled by shutdown signal")
                return False
        else:
            time.sleep(5)
    return False
