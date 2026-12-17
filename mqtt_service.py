import logging
import ssl
import time

import paho.mqtt.client as mqtt

import gvl

logger = logging.getLogger(__name__)

_ASK_TOPIC = "centaurusWaterTanks-ask"
_tls_configured = False
_loop_started = False


def handle_message(topic, payload):
    """Handle incoming MQTT messages on subscribed command topics."""
    try:
        if topic == _ASK_TOPIC:
            logger.info("MQTT data request received on %s (payload=%s)", topic, payload)
            if payload == "send-data":
                gvl.request_mqtt_publish()
            else:
                logger.warning("Ignoring unrecognized MQTT payload on %s: %s", topic, payload)
    except Exception as e:
        logger.exception("Error handling MQTT message on %s: %s", topic, e)


def on_connect(client, userdata, flags, rc):
    """Callback invoked when MQTT broker connection is established."""
    try:
        if rc == 0:
            logger.info("Connected to MQTT broker (rc=%s)", rc)
            client.subscribe(_ASK_TOPIC, 0)
        else:
            logger.warning("MQTT connection returned non-zero rc=%s", rc)
    except Exception as e:
        logger.exception("Error in MQTT on_connect callback: %s", e)


def on_disconnect(client, userdata, rc):
    """Callback invoked on MQTT disconnect; Paho loop_start handles reconnect automatically."""
    try:
        if rc != 0:
            logger.warning(
                "Unexpected MQTT disconnect (rc=%s); Paho will reconnect automatically",
                rc,
            )
        else:
            logger.info("MQTT client disconnected cleanly")
    except Exception as e:
        logger.exception("Error in MQTT on_disconnect callback: %s", e)


def on_message(client, obj, msg):
    """Decode and dispatch incoming MQTT messages."""
    try:
        payload = msg.payload.decode("utf-8")
        handle_message(msg.topic, payload)
    except UnicodeDecodeError:
        logger.warning("Received non-UTF8 MQTT payload on topic %s", msg.topic)
    except Exception as e:
        logger.exception("Error processing incoming MQTT message: %s", e)


def on_publish(client, obj, mid):
    pass


def on_subscribe(client, obj, mid, granted_qos):
    try:
        logger.info("Subscribed to MQTT topic (mid=%s, qos=%s)", mid, granted_qos)
    except Exception as e:
        logger.debug("Error in MQTT on_subscribe callback: %s", e)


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


def connect(stop_event=None):
    """Connect to the MQTT broker with TLS configured prior to connect and retry until ready."""
    global _loop_started

    while stop_event is None or not stop_event.is_set():
        try:
            server_url = gvl.mqtt_broker_details.get("server_url", "")
            port = int(gvl.mqtt_broker_details.get("port", 8883))
            ssl_port = int(gvl.mqtt_broker_details.get("ssl_port", 8883))
            user = gvl.mqtt_broker_details.get("user", "")
            password = gvl.mqtt_broker_details.get("pass", "")

            if not server_url:
                raise ValueError("MQTT server_url is empty")

            logger.info("Connecting to MQTT broker %s:%s...", server_url, port)

            if port in (8883, ssl_port):
                _configure_tls_once()

            if user:
                mqttc.username_pw_set(user, password)

            mqttc.connect(server_url, port, keepalive=60)
            if not _loop_started:
                mqttc.loop_start()
                _loop_started = True
            return True
        except Exception as e:
            logger.error("Unable to connect to MQTT: %s", e)
            if stop_event is not None:
                if stop_event.wait(10):
                    return False
            else:
                time.sleep(10)
    return False


def subscribe(topic):
    """Subscribe to an MQTT topic with QoS 0."""
    try:
        return mqttc.subscribe(topic, 0)
    except Exception as e:
        logger.error("Failed to subscribe to MQTT topic %s: %s", topic, e)
        return None


def publish(topic, message):
    """Publish a message to an MQTT topic and log delivery errors without raising."""
    try:
        if not mqttc.is_connected():
            logger.warning("MQTT client not connected; attempting publish to %s anyway", topic)
        info = mqttc.publish(topic, message)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            logger.error("Failed to queue MQTT publish to %s (rc=%s)", topic, info.rc)
        return info
    except Exception as e:
        logger.error("Unexpected error publishing MQTT message to %s: %s", topic, e)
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
    except Exception as e:
        logger.debug("Error during MQTT disconnect: %s", e)
    if _loop_started:
        try:
            mqttc.loop_stop()
        except Exception as e:
            logger.debug("Error stopping MQTT loop: %s", e)
        _loop_started = False
