import logging

from config_loader import load_config
import database as db

logger = logging.getLogger(__name__)


def print_test_table_summary(limit=10):
    """Print total row count and the last N rows from test_centaurus_water_tank."""
    cfg = load_config()
    db.configure(cfg)
    test_table = cfg["tables"]["test_table"]
    conn = None
    cursor = None
    try:
        conn = db.open_mysql_connection()
        db.ensure_test_table_exists(conn, test_table)
        cursor = conn.cursor()

        cursor.execute(f"SELECT COUNT(*) FROM `{test_table}`")
        total_rows = cursor.fetchone()[0]

        cursor.execute(
            f"""
            SELECT id, tank_id, tank_name, tank_level_percentage, tank_level_litres,
                   dt, controller_net_id, inserted_at
            FROM `{test_table}`
            ORDER BY id DESC
            LIMIT %s
            """,
            (int(limit),),
        )
        rows = cursor.fetchall()

        print(f"Table: {test_table} | Total Rows: {total_rows}")
        print("-" * 110)
        if not rows:
            print("(no rows yet)")
        else:
            for r in rows:
                print(
                    f"id={r[0]} | tank_id={r[1]} | name={r[2]} | pct={r[3]}% | "
                    f"litres={r[4]} | dt={r[5]} | ctrl={r[6]} | inserted_at={r[7]}"
                )
        return total_rows, rows
    except Exception as exc:
        logger.exception("Failed to inspect test table %s: %s", test_table, exc)
        raise
    finally:
        db.safe_close(cursor, conn)


def print_test_alerts_summary(limit=10):
    """Print total row count and the last N rows from test_centaurus_alerts."""
    cfg = load_config()
    db.configure(cfg)
    test_alerts_table = cfg["tables"].get("test_alerts_table", "test_centaurus_alerts")
    conn = None
    cursor = None
    try:
        conn = db.open_mysql_connection()
        db.ensure_test_alerts_table_exists(conn, test_alerts_table)
        cursor = conn.cursor()

        cursor.execute(f"SELECT COUNT(*) FROM `{test_alerts_table}`")
        total_rows = cursor.fetchone()[0]

        cursor.execute(
            f"""
            SELECT id, dt, type, message, ack
            FROM `{test_alerts_table}`
            ORDER BY id DESC
            LIMIT %s
            """,
            (int(limit),),
        )
        rows = cursor.fetchall()

        print()
        print(f"Table: {test_alerts_table} | Total Rows: {total_rows}")
        print("-" * 110)
        if not rows:
            print("(no rows yet)")
        else:
            for r in rows:
                print(f"id={r[0]} | dt={r[1]} | type={r[2]} | ack={r[4]} | message={r[3]}")
        return total_rows, rows
    except Exception as exc:
        logger.exception("Failed to inspect test alerts table %s: %s", test_alerts_table, exc)
        raise
    finally:
        db.safe_close(cursor, conn)


if __name__ == "__main__":
    print_test_table_summary(limit=10)
    print_test_alerts_summary(limit=10)
