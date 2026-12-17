import logging
import time
import pyads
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
        except Exception as e:
            logger.debug("Error closing temporary PLC check connection %s: %s", net_id, e)


def check_controller_availability(stop_event=None, max_attempts=3):
    """Check configured PLC controllers on startup without blocking execution forever.

    Retries up to ``max_attempts`` times (or indefinitely if ``max_attempts`` is ``None``).
    Returns True if all controllers responded as available, False otherwise.
    """
    try:
        controllers = [
            controller
            for device_type in gvl.parameter_list
            for controller in device_type.get("controllers", [])
        ]
    except Exception as e:
        logger.exception("Failed to read controller list from gvl.parameter_list: %s", e)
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
            if not net_id:
                logger.warning("[MISSING] %s is missing controller_net_id; marking unavailable", name)
                all_available = False
                unavailable.append(str(name))
                continue

            try:
                available = _check_single_controller(net_id, gvl.controller_port)
                if available:
                    logger.info("[OK]      %s (%s:%s)", name, net_id, gvl.controller_port)
                else:
                    logger.warning("[NOT RDY] %s (%s:%s) reported available=False", name, net_id, gvl.controller_port)
                    all_available = False
                    unavailable.append(f"{name} ({net_id})")
            except Exception as e:
                logger.warning("[OFFLINE] %s (%s:%s) - %s", name, net_id, gvl.controller_port, e)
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
            if stop_event.wait(10):
                logger.info("Controller availability check cancelled by shutdown signal")
                return False
        else:
            time.sleep(10)
    return False
