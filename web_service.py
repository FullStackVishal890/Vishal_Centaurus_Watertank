import logging

import requests

import gvl

logger = logging.getLogger(__name__)

HTTP_TIMEOUT = 15

TEMPERATURE_RECIEPT_URL = "https://l94nyfvaf3.execute-api.ap-south-1.amazonaws.com/v1/receive-temperature-data"
ZONE_DATA_URL = "https://l94nyfvaf3.execute-api.ap-south-1.amazonaws.com/v1/bms-zone-data"
PARAM_DATA_SEND_URL = "https://l94nyfvaf3.execute-api.ap-south-1.amazonaws.com/v1/bms-param-data"


def get_zone_data():
    """Fetch zone, controller, MQTT, and parameter configuration from AWS API."""
    try:
        logger.info(
            "Connecting to AWS for zone data (client_id=%s, location_id=%s, zone_id=%s)...",
            gvl.client_id,
            gvl.location_id,
            gvl.zone_id,
        )
        data_json = {
            "client_id": gvl.client_id,
            "location_id": gvl.location_id,
            "zone_id": gvl.zone_id,
        }
        r = requests.post(url=ZONE_DATA_URL, json=data_json, timeout=HTTP_TIMEOUT)
        r.raise_for_status()
        data = r.json()

        logger.info("Reply received from AWS server")
        if not data.get("dataAvailable"):
            logger.warning("No data is available from the AWS server")
            return False

        zone_payload = data["data"]
        gvl.zone_name = zone_payload["zone_name"]
        gvl.controller_net_id = zone_payload["controller_address"]
        gvl.controller_port = zone_payload["controller_port"]
        logger.info(
            "Zone=%s, Controller AMS NET ID=%s, Port=%s",
            gvl.zone_name,
            gvl.controller_net_id,
            gvl.controller_port,
        )

        if "mqttData" not in zone_payload:
            logger.error("MQTT Data not available from AWS. Cannot continue without MQTT")
            return False
        gvl.mqtt_broker_details = zone_payload["mqttData"]

        if "parameter_list" not in zone_payload:
            logger.error("Devices and Parameters data (parameter_map) is not available from AWS")
            return False
        gvl.parameter_list = zone_payload["parameter_list"]
        return True
    except requests.RequestException as e:
        logger.error("Failed to fetch zone data from AWS: %s", e)
        return False
    except (ValueError, KeyError, TypeError) as e:
        logger.error("Invalid zone data response from AWS: %s", e)
        return False
    except Exception as e:
        logger.exception("Unexpected error in get_zone_data: %s", e)
        return False


def send_param_data(param_id, param_value):
    """Send a single parameter reading to the AWS API."""
    try:
        logger.info("Sending param data to AWS (param_id=%s, param_value=%s)", param_id, param_value)
        data_json = {"param_id": param_id, "param_value": param_value}
        r = requests.post(
            url=PARAM_DATA_SEND_URL,
            json=data_json,
            headers={"Connection": "close"},
            timeout=HTTP_TIMEOUT,
        )
        r.raise_for_status()
        return True
    except requests.RequestException as e:
        logger.error("Failed to send param data to AWS: %s", e)
        return False
    except Exception as e:
        logger.exception("Unexpected error in send_param_data: %s", e)
        return False


def send_device_type_data(payload):
    """Log device type payload for batch API dispatch."""
    try:
        logger.info("Sending data for all devices of device type: %s", payload)
    except Exception as e:
        logger.error("Error logging device type payload: %s", e)


def sendMail(subject, body, recipients):
    """Send an alert email via the configured email API without logging credentials."""
    try:
        email_url = gvl.email_details.get("url", "")
        if not email_url:
            logger.error("Email API URL is not configured")
            return False

        payload = {
            "quantumEmailAlert": True,
            "username": gvl.email_details.get("username", ""),
            "password": gvl.email_details.get("password", ""),
            "emailSubject": subject,
            "emailBody": body,
            "recipients": recipients,
        }
        logger.info("Sending alert email (subject=%s, recipients=%s)", subject, recipients)
        r = requests.post(email_url, json=payload, timeout=HTTP_TIMEOUT)
        r.raise_for_status()
        return True
    except requests.RequestException as e:
        logger.error("Error while sending email: %s", e)
        return False
    except Exception as e:
        logger.exception("Unexpected error while sending email: %s", e)
        return False
