import datetime
import logging

import pymongo

logger = logging.getLogger(__name__)

MONGO_URI = "mongodb://localhost:27017/"
MONGO_TIMEOUT_MS = 5000


def _get_collection():
    client = pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=MONGO_TIMEOUT_MS)
    db = client["octopus"]
    return client, db["octopus-server-room-monitoring-log"]


def insert_param_record(
    device_id,
    device_name,
    param_id,
    param_name,
    value,
    setpoint_low,
    setpoint_high,
    isAlarm,
):
    """Insert a legacy parameter monitoring record into local MongoDB."""
    client = None
    try:
        logger.info("Inserting record to local MongoDB")
        client, mycol = _get_collection()
        dt = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        mydict = {
            "device_id": device_id,
            "device_name": device_name,
            "param_id": param_id,
            "param_name": param_name,
            "value": value,
            "dt": dt,
            "setpoint_low": setpoint_low,
            "setpoint_high": setpoint_high,
            "isAlarm": isAlarm,
        }
        result = mycol.insert_one(mydict)
        logger.info("Inserted MongoDB record _id=%s", result.inserted_id)
        return result.inserted_id
    except Exception as e:
        logger.error("Failed to insert MongoDB record: %s", e)
        return None
    finally:
        if client is not None:
            try:
                client.close()
            except Exception:
                pass


def get_all_records():
    """Fetch all pending records from local MongoDB."""
    client = None
    try:
        client, mycol = _get_collection()
        return list(mycol.find())
    except Exception as e:
        logger.error("Failed to read MongoDB records: %s", e)
        return []
    finally:
        if client is not None:
            try:
                client.close()
            except Exception:
                pass


def delete_record_by_id(record_id):
    """Delete a synced record by _id from local MongoDB."""
    client = None
    try:
        client, mycol = _get_collection()
        mycol.delete_one({"_id": record_id})
        logger.info("Local MongoDB record deleted (_id=%s)", record_id)
        return True
    except Exception as e:
        logger.error("Failed to delete MongoDB record _id=%s: %s", record_id, e)
        return False
    finally:
        if client is not None:
            try:
                client.close()
            except Exception:
                pass
