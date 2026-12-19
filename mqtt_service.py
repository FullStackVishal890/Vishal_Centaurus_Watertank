import logging
import ssl
import threading

import paho.mqtt.client as mqtt

from config_loader import load_config
from dashboard import status_store
import gvl
from logging_setup import GREEN_EXTRA

logger = logging.getLogger(__name__)

_tls_configured = False
_loop_started = False
_mqtt_cfg = {}
_ask_topic = "centaurusWaterTanks-ask"
_connect_thread = None
_connect_lock = threading.Lock()


def configure(cfg=None):
    """Load MQTT settings from config.json."""
    global _mqtt_cfg, _ask_topic
    full_cfg = cfg if cfg is not None else load_config()
    _mqtt_cfg = full_cfg.get("mqtt", {})
    _ask_topic = _mqtt_cfg.get("ask_topic") or "centaurusWaterTanks-ask"
    return _mqtt_cfg


def handle_message(topic, payload):
    """Handle incoming MQTT messages on subscribed command topics."""
    try:
        if topic == _ask_topic:
            logger.info("MQTT data request received on %s (payload=%s)", topic, payload)
            if payload == "send-data":
                gvl.request_mqtt_publish()
            else:
                logger.warning("Ignoring unrecognized MQTT payload on %s: %s", topic, payload)
    except Exception as exc:
        logger.exception("Error handling MQTT message on %s: %s", topic, exc)


def on_connect(client, userdata, flags, rc):
    """Callback invoked when MQTT broker connection is established."""
    try:
        if rc == 0:
            status_store.set_system_status("mqtt", "Connected")
            status_store.add_event("MQTT broker connected", level="OK")
            logger.info("Connected to MQTT broker (rc=%s)", rc, extra=GREEN_EXTRA)
            client.subscribe(_ask_topic, 0)
        else:
            status_store.set_system_status("mqtt", "Down")
            logger.error("MQTT connection returned non-zero rc=%s", rc)
    except Exception as exc:
        logger.exception("Error in MQTT on_connect callback: %s", exc)


def on_disconnect(client, userdata, rc):
    """Callback invoked on MQTT disconnect; Paho loop_start handles reconnect automatically."""
    try:
        if rc != 0:
            status_store.set_system_status("mqtt", "Retrying")
            logger.warning(
                "Unexpected MQTT disconnect (rc=%s); Paho will reconnect automatically",
                rc,
            )
        else:
            status_store.set_system_status("mqtt", "Down")
            logger.info("MQTT client disconnected cleanly")
    except Exception as exc:
        logger.exception("Error in MQTT on_disconnect callback: %s", exc)


def on_message(client, obj, msg):
    """Decode and dispatch incoming MQTT messages."""
    try:
        payload = msg.payload.decode("utf-8")
        handle_message(msg.topic, payload)
    except UnicodeDecodeError:
        logger.warning("Received non-UTF8 MQTT payload on topic %s", msg.topic)
    except Exception as exc:
        logger.exception("Error processing incoming MQTT message: %s", exc)


def on_publish(client, obj, mid):
    pass


def on_subscribe(client, obj, mid, granted_qos):
    try:
        logger.info("Subscribed to MQTT topic (mid=%s, qos=%s)", mid, granted_qos)
    except Exception as exc:
        logger.debug("Error in MQTT on_subscribe callback: %s", exc)


def on_log(client, obj, level, string):
    logger.debug("MQTT: %s", string)


if hasattr(mqtt, "CallbackAPIVersion"):
    mqttc = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1)
else:
    mqttc = mqtt.Client()

mqttc.on_message = on_message
mqttc.on_connect = on_connect
mqttc.on_disconnect = on_disconnect
mqttc.on_publish = on_publish
mqttc.on_subscribe = on_subscribe
mqttc.on_log = on_log
mqttc.reconnect_delay_set(min_delay=1, max_delay=60)


def _configure_tls_once():
    """Configure TLS once before connecting (paho-mqtt forbids duplicate tls_set calls)."""
    global _tls_configured
    if _tls_configured:
        return
    context = ssl.create_default_context()
    mqttc.tls_set_context(context)
    _tls_configured = True
    logger.info("Configured TLS context for MQTT client")


def _try_connect_once():
    """Attempt a single MQTT broker connection using config.json settings."""
    global _loop_started
    if not _mqtt_cfg:
        configure()

    host = (_mqtt_cfg.get("host") or "").strip()
    port = int(_mqtt_cfg.get("port", 8883))
    ssl_port = int(_mqtt_cfg.get("ssl_port", 8883))
    use_tls = bool(_mqtt_cfg.get("tls", port in (8883, ssl_port)))
    username = _mqtt_cfg.get("username") or ""
    password = _mqtt_cfg.get("password") or ""

    if not host:
        raise ValueError("MQTT host is empty in config")

    logger.info("Connecting to MQTT broker %s:%s (tls=%s)...", host, port, use_tls)

    if use_tls:
        _configure_tls_once()

    if username:
        mqttc.username_pw_set(username, password)

    mqttc.connect(host, port, keepalive=60)
    if not _loop_started:
        mqttc.loop_start()
        _loop_started = True


def connect(stop_event=None):
    """Non-blocking startup: start background MQTT connection retry so PLC/DB never stall."""
    global _connect_thread

    def _connect_worker():
        backoff = 5
        while stop_event is None or not stop_event.is_set():
            try:
                _try_connect_once()
                return
            except Exception as exc:
                status_store.set_system_status("mqtt", "Retrying")
                logger.warning(
                    "Unable to connect to MQTT (retrying in %ds): %s",
                    backoff,
                    exc,
                )
                if stop_event is not None:
                    if stop_event.wait(backoff):
                        return
                else:
                    import time
                    time.sleep(backoff)
                backoff = min(backoff * 2, 60)

    with _connect_lock:
        if _connect_thread is not None and _connect_thread.is_alive():
            return True
        _connect_thread = threading.Thread(
            target=_connect_worker,
            name="mqtt-connect",
            daemon=True,
        )
        _connect_thread.start()
    return True


def subscribe(topic):
    """Subscribe to an MQTT topic with QoS 0."""
    try:
        return mqttc.subscribe(topic, 0)
    except Exception as exc:
        logger.exception("Failed to subscribe to MQTT topic %s: %s", topic, exc)
        return None


def publish(topic, message):
    """Publish a message to an MQTT topic and log delivery errors without raising."""
    try:
        if not mqttc.is_connected():
            logger.warning("MQTT client not connected; skipping publish to %s", topic)
            return None
        info = mqttc.publish(topic, message)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            logger.error("Failed to queue MQTT publish to %s (rc=%s)", topic, info.rc)
        return info
    except Exception as exc:
        logger.exception("Unexpected error publishing MQTT message to %s: %s", topic, exc)
        return None


def is_connected():
    """Return True if the MQTT client currently has an active broker connection."""
    try:
        return bool(mqttc.is_connected())
    except Exception:
        return False


def disconnect():
    """Gracefully stop the MQTT network loop and disconnect from the broker."""
    global _loop_started
    try:
        mqttc.disconnect()
        logger.info("MQTT client disconnected")
    except Exception as exc:
        logger.debug("Error during MQTT disconnect: %s", exc)
    if _loop_started:
        try:
            mqttc.loop_stop()
        except Exception as exc:
            logger.debug("Error stopping MQTT loop: %s", exc)
        _loop_started = False
