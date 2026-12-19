import logging

import mysql.connector

from config_loader import load_config
import database_mongo as local_db
import gvl

logger = logging.getLogger(__name__)


def sync_records():
    """Legacy MongoDB-to-MySQL sync helper using config.json credentials."""
    aws_db = None
    mycursor = None
    try:
        cfg = load_config()
        mysql_cfg = cfg["mysql"]
        aws_db = mysql.connector.connect(
            host=mysql_cfg["host"],
            port=int(mysql_cfg.get("port", 3306)),
            user=mysql_cfg["user"],
            password=mysql_cfg["password"],
            database=mysql_cfg["database"],
            connection_timeout=int(mysql_cfg.get("connect_timeout_sec", 10)),
        )
        mycursor = aws_db.cursor()

        records = local_db.get_all_records()
        logger.info("Syncing legacy local records to AWS server...")

        sql = (
            "INSERT INTO server_monitoring "
            "(client_id,zone_id,device_id,device_name,param_id,param_name,value,dt,setpoint_low,setpoint_high,isAlarm) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)"
        )
        for x in records:
            try:
                val = (
                    gvl.client_id,
                    gvl.zone_id,
                    x["device_id"],
                    x["device_name"],
                    x["param_id"],
                    x["param_name"],
                    x["value"],
                    x["dt"],
                    x["setpoint_low"],
                    x["setpoint_high"],
                    x["isAlarm"],
                )
                mycursor.execute(sql, val)
                aws_db.commit()
                local_db.delete_record_by_id(x["_id"])
            except Exception as row_err:
                logger.exception("Failed syncing record %s: %s", x.get("_id"), row_err)
                if aws_db.is_connected():
                    aws_db.rollback()

    except mysql.connector.Error as err:
        logger.exception("Error while connecting and inserting data into AWS database: %s", err)
    except Exception as e:
        logger.exception("Unexpected error during legacy record sync: %s", e)
    finally:
        if mycursor:
            try:
                mycursor.close()
            except Exception as exc:
                logger.debug("Error closing cursor: %s", exc)
        if aws_db:
            try:
                aws_db.close()
            except Exception as exc:
                logger.debug("Error closing connection: %s", exc)
