import logging
import threading
import time
from datetime import datetime

import mysql.connector
from mysql.connector import pooling

logger = logging.getLogger(__name__)

# Connection timeout in seconds so unreachable DB hosts fail fast instead of stalling telemetry
DB_CONNECT_TIMEOUT = 10
SYNC_BATCH_SIZE = 500

local_conn_params = {
    "host": "localhost",
    "user": "root",
    "password": "root",
    "database": "local_centaurus_db",
    "connection_timeout": DB_CONNECT_TIMEOUT,
}

cloud_conn_params = {
    "host": "claypot-db-instance.ci3ywfy1btrn.ap-south-1.rds.amazonaws.com",
    "user": "claypot_db_user",
    "password": "Claypot#2202$",
    "database": "centaurus_db",
    "connection_timeout": DB_CONNECT_TIMEOUT,
}
0
local_table = "local_centaurus_water_tanks"
cloud_table = "centaurus_water_tanks"

_ALLOWED_TABLES = {
    local_table,
    cloud_table,
}

cloud_pool = None
local_pool = None
_pool_lock = threading.Lock()


def _init_cloud_pool():
    """Initialize the cloud MySQL connection pool."""
    global cloud_pool
    try:
        cloud_pool = pooling.MySQLConnectionPool(
            pool_name="cloud_pool",
            pool_size=5,
            pool_reset_session=True,
            autocommit=False,
            **cloud_conn_params,
        )
        logger.info("Cloud connection pool initialized for tank")
    except Exception as e:
        logger.error("Error initializing cloud connection pool: %s", e)
        cloud_pool = None
    return cloud_pool


def _init_local_pool():
    """Initialize the local MySQL connection pool."""
    global local_pool
    try:
        local_pool = pooling.MySQLConnectionPool(
            pool_name="local_pool",
            pool_size=3,
            pool_reset_session=True,
            autocommit=False,
            **local_conn_params,
        )
        logger.info("Local connection pool initialized for tank")
    except Exception as e:
        logger.error("Error initializing local connection pool: %s", e)
        local_pool = None
    return local_pool


def init_connection_pools():
    """Initialize both cloud and local connection pools."""
    with _pool_lock:
        _init_cloud_pool()
        _init_local_pool()


def _get_pooled_connection(is_cloud):
    """Acquire a verified connection from the target pool, lazily re-initializing if needed."""
    pool_label = "cloud" if is_cloud else "local"
    with _pool_lock:
        pool = cloud_pool if is_cloud else local_pool
        if pool is None:
            pool = _init_cloud_pool() if is_cloud else _init_local_pool()

    if not pool:
        return None

    max_retries = 3
    for attempt in range(max_retries):
        connection = None
        try:
            connection = pool.get_connection()
            if not connection.is_connected():
                connection.reconnect(attempts=1, delay=0)
            if connection.is_connected():
                return connection
            safe_close(None, connection)
        except Exception as e:
            safe_close(None, connection)
            logger.warning(
                "Attempt %d to get %s connection failed: %s",
                attempt + 1,
                pool_label,
                e,
            )
            if attempt < max_retries - 1:
                time.sleep(1)
    return None


def get_cloud_connection():
    """Get a connection from the cloud pool with retry and lazy re-init."""
    return _get_pooled_connection(is_cloud=True)


def get_local_connection():
    """Get a connection from the local pool with retry and lazy re-init."""
    return _get_pooled_connection(is_cloud=False)


def safe_close(cursor, connection, rollback=False):
    """Safely close cursor and return/close connection (optionally rolling back first)."""
    if cursor is not None:
        try:
            cursor.close()
        except Exception:
            pass

    if connection is not None:
        if rollback:
            try:
                if connection.is_connected():
                    connection.rollback()
            except Exception:
                pass
        try:
            # Always call close() so pooled connections are returned/released even if disconnected
            connection.close()
        except Exception:
            pass


# ===========================================
# Batch Insertion Functions for Tank Records
# ===========================================


def _build_tank_batch_rows(data_list, timestamp):
    """Convert tank dictionaries into parameter tuples for batch insertion."""
    return [
        (
            data.get("id", ""),
            data.get("name", ""),
            data.get("tank_level_percentage", 0),
            data.get("tank_level_litres", 0),
            timestamp,
        )
        for data in data_list
    ]


def _insert_tank_batch(data_list, target_table, get_conn_fn, label):
    """Insert a batch of tank records into the specified MySQL target."""
    if not data_list:
        return True

    if target_table not in _ALLOWED_TABLES:
        logger.error("Unsupported tank table: %s", target_table)
        return False

    connection = None
    cursor = None
    failed = False

    try:
        connection = get_conn_fn()
        if not connection:
            logger.error("Failed to connect to %s database", label)
            return False

        cursor = connection.cursor()
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        sql = f"""
            INSERT INTO {target_table}
            (tank_id, tank_name, tank_level_percentage, tank_level_litres, dt)
            VALUES (%s, %s, %s, %s, %s)
        """
        all_values = _build_tank_batch_rows(data_list, timestamp)

        cursor.executemany(sql, all_values)
        connection.commit()

        logger.info("Successfully inserted %d tank records to %s database", len(data_list), label)
        return True

    except mysql.connector.Error as err:
        failed = True
        logger.error("%s database error: %s", label.capitalize(), err)
        if getattr(err, "errno", None) == 1040:
            logger.warning("MySQL overloaded (errno 1040) on %s database", label)
        return False
    except Exception as e:
        failed = True
        logger.error("Unexpected error in %s batch insert: %s", label, e)
        return False
    finally:
        safe_close(cursor, connection, rollback=failed)


def insert_tank_records_batch(data_list):
    """Insert tank records to cloud first, falling back to local DB. Returns True if saved."""
    if not data_list:
        return True

    logger.info("Inserting %d tank records to database", len(data_list))

    if insert_tank_batch_to_cloud(data_list):
        return True

    logger.warning("Cloud insert failed, inserting to local database")
    return insert_tank_batch_to_local(data_list)


def insert_tank_batch_to_cloud(data_list):
    """Insert batch of tank records to cloud database with a single pooled connection."""
    return _insert_tank_batch(data_list, cloud_table, get_cloud_connection, "cloud")


def insert_tank_batch_to_local(data_list):
    """Insert batch of tank records to local database with a single pooled connection."""
    return _insert_tank_batch(data_list, local_table, get_local_connection, "local")


# ===========================================
# Original Functions (Kept for backward compatibility)
# ===========================================


def insert_tank_record(data):
    """Single tank record insert (for backward compatibility)."""
    return insert_tank_records_batch([data])


def local_insert_tank_record(data):
    """Single local tank record insert (for backward compatibility)."""
    return insert_tank_batch_to_local([data])


def insert_alert(data):
    """Insert alert record into cloud database."""
    msg = f"{data.get('pump_name', 'Unknown')} - Status: {'ON' if data.get('run_status') == 2 else 'OFF'}"

    connection = None
    cursor = None
    failed = False

    try:
        connection = get_cloud_connection()
        if not connection:
            logger.error("Cloud connection unavailable for alert")
            return False

        cursor = connection.cursor()
        now = datetime.now()
        dt, tm = now.strftime("%Y-%m-%d"), now.strftime("%H:%M:%S")
        dttm = now.strftime("%Y-%m-%d %H:%M:%S")

        sql = "INSERT INTO centaurus_alerts (dt,tm,dttm,type,message,ack) VALUES (%s,%s,%s,%s,%s,%s)"
        val = (dt, tm, dttm, 3, msg, 0)

        cursor.execute(sql, val)
        connection.commit()

        logger.info("%d alert record inserted.", cursor.rowcount)
        return True

    except mysql.connector.Error as err:
        failed = True
        logger.error("MySQL Error while inserting alert: %s", err)
        return False
    except Exception as e:
        failed = True
        logger.error("General Error while inserting alert: %s", e)
        return False
    finally:
        safe_close(cursor, connection, rollback=failed)


# ===========================================
# Data Sync Functions
# ===========================================


def _open_sync_connection(conn_params, default_params, pool_getter):
    """Use the shared pool when default parameters are passed, else open a direct connection."""
    if conn_params is None or conn_params == default_params:
        return pool_getter()
    params = dict(conn_params)
    params.setdefault("connection_timeout", DB_CONNECT_TIMEOUT)
    return mysql.connector.connect(**params)


def transfer_and_delete_data(
    local_params=local_conn_params,
    cloud_params=cloud_conn_params,
    src_table=local_table,
    dst_table=cloud_table,
):
    """Transfer buffered local rows to cloud in bounded batches and delete only synced rows."""
    if src_table not in _ALLOWED_TABLES or dst_table not in _ALLOWED_TABLES:
        logger.error("Invalid table name for sync: %s -> %s", src_table, dst_table)
        return False

    local_conn = None
    cloud_conn = None
    local_cursor = None
    cloud_cursor = None
    cloud_failed = False
    local_failed = False

    try:
        local_conn = _open_sync_connection(local_params, local_conn_params, get_local_connection)
        if not local_conn:
            logger.warning("Local DB unavailable; skipping local-to-cloud sync")
            return False

        local_cursor = local_conn.cursor()
        local_cursor.execute(f"SELECT COUNT(*) FROM {src_table}")
        count_row = local_cursor.fetchone()
        record_count = count_row[0] if count_row else 0
        if record_count == 0:
            return True

        logger.info("Starting tank data transfer from local to cloud (%d pending rows)...", record_count)

        cloud_conn = _open_sync_connection(cloud_params, cloud_conn_params, get_cloud_connection)
        if not cloud_conn:
            logger.warning("Cloud DB unavailable; deferring %d local rows", record_count)
            return False
        cloud_cursor = cloud_conn.cursor()

        total_transferred = 0
        while True:
            local_cursor.execute(f"SELECT * FROM {src_table} ORDER BY id ASC LIMIT %s", (SYNC_BATCH_SIZE,))
            rows = local_cursor.fetchall()
            if not rows:
                break

            col_meta = local_cursor.description
            id_index = next((idx for idx, col in enumerate(col_meta) if col[0] == "id"), None)
            column_names = [col[0] for col in col_meta if col[0] != "id"]
            columns = ", ".join(column_names)
            placeholders = ", ".join(["%s"] * len(column_names))

            sql_insert_query = f"INSERT INTO {dst_table} ({columns}) VALUES ({placeholders})"
            filtered_rows = [
                tuple(row[i] for i in range(len(row)) if col_meta[i][0] != "id")
                for row in rows
            ]

            cloud_cursor.executemany(sql_insert_query, filtered_rows)
            cloud_conn.commit()
            transferred_now = cloud_cursor.rowcount
            total_transferred += transferred_now

            # Delete only the exact rows committed to cloud so concurrent inserts are preserved
            if id_index is not None:
                transferred_ids = [row[id_index] for row in rows]
                id_placeholders = ", ".join(["%s"] * len(transferred_ids))
                local_cursor.execute(
                    f"DELETE FROM {src_table} WHERE id IN ({id_placeholders})",
                    transferred_ids,
                )
            else:
                local_cursor.execute(f"DELETE FROM {src_table} LIMIT %s", (len(rows),))
            local_conn.commit()

        logger.info("%d tank records transferred to cloud and removed from '%s'.", total_transferred, src_table)
        return True

    except mysql.connector.Error as error:
        cloud_failed = True
        local_failed = True
        logger.error("Error during tank data transfer: %s", error)
        return False
    except Exception as e:
        cloud_failed = True
        local_failed = True
        logger.error("Unexpected error during tank data transfer: %s", e)
        return False
    finally:
        safe_close(local_cursor, local_conn, rollback=local_failed)
        safe_close(cloud_cursor, cloud_conn, rollback=cloud_failed)


# Initialize pools on module import
init_connection_pools()
