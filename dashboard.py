"""Thread-safe terminal dashboard for Centaurus Water Tank telemetry.

Displays a clean, non-technical live status screen using `rich` (with a safe
plain-ANSI fallback if `rich` is unavailable or fails). All rendering runs in
a single background thread and is wrapped in try/except so a UI error can never
interrupt PLC polling, SQLite buffering, or MySQL syncing.
"""

from collections import deque
from datetime import datetime
import logging
import sys
import threading
import time

logger = logging.getLogger(__name__)

# Try importing rich; fall back gracefully to plain ANSI if unavailable
try:
    from rich.console import Console, Group
    from rich.live import Live
    from rich.panel import Panel
    from rich.table import Table
    from rich.text import Text
    from rich import box

    _HAS_RICH = True
except Exception:
    _HAS_RICH = False

_ANSI_GREEN = "\033[92m"
_ANSI_YELLOW = "\033[93m"
_ANSI_RED = "\033[91m"
_ANSI_CYAN = "\033[96m"
_ANSI_BOLD = "\033[1m"
_ANSI_RESET = "\033[0m"


def _status_symbol_and_color(state):
    """Map a status string to an accessible symbol + color name."""
    s = (state or "").strip().lower()
    if s in ("connected", "online", "ok"):
        return "●", "green", _ANSI_GREEN
    if s in ("retrying", "checking", "waiting", "pending"):
        return "◐", "yellow", _ANSI_YELLOW
    return "○", "red", _ANSI_RED


class StatusStore:
    """Thread-safe shared state updated by PLC, sync, MQTT, and watchdog threads."""

    def __init__(self):
        self._lock = threading.Lock()
        self._service_name = "Centaurus Water Tank Monitor"
        self._mode = "TEST"
        self._system = {
            "mqtt": "Retrying",
            "mysql": "Checking",
            "sqlite": "Checking",
        }
        self._plcs = {}
        self._plc_order = []
        self._data_flow = {
            "local_total": 0,
            "waiting_upload": 0,
            "last_upload_at": None,
            "last_upload_count": None,
            "next_upload_mono": None,
            "sync_interval_sec": 420,
        }
        self._events = deque(maxlen=5)

    def configure(self, cfg):
        """Initialize dashboard metadata and controller rows from validated config."""
        with self._lock:
            self._mode = "TEST" if cfg.get("TEST_MODE", True) else "LIVE"
            self._data_flow["sync_interval_sec"] = int(cfg.get("SYNC_INTERVAL_SEC", 420))
            controllers = cfg.get("plc", {}).get("controllers", [])
            for ctrl in controllers:
                net_id = ctrl.get("controller_net_id")
                if not net_id:
                    continue
                name = ctrl.get("controller_name") or net_id
                if net_id not in self._plcs:
                    self._plc_order.append(net_id)
                    self._plcs[net_id] = {
                        "net_id": net_id,
                        "name": name,
                        "status": "Checking",
                        "last_read_at": None,
                        "next_retry_mono": None,
                    }
                else:
                    self._plcs[net_id]["name"] = name

    def set_system_status(self, component, status):
        """Update status for mqtt, mysql, or sqlite ('Connected', 'Retrying', 'Down')."""
        with self._lock:
            if component in self._system:
                self._system[component] = status

    def update_plc_status(self, net_id, name, online, last_read_at=None, next_retry_mono=None):
        """Update a single PLC controller's Online/Offline state and retry timer."""
        with self._lock:
            if net_id not in self._plcs:
                self._plc_order.append(net_id)
                self._plcs[net_id] = {
                    "net_id": net_id,
                    "name": name or net_id,
                    "status": "Online" if online else "Offline",
                    "last_read_at": last_read_at,
                    "next_retry_mono": None if online else next_retry_mono,
                }
            else:
                entry = self._plcs[net_id]
                if name:
                    entry["name"] = name
                entry["status"] = "Online" if online else "Offline"
                if last_read_at is not None:
                    entry["last_read_at"] = last_read_at
                entry["next_retry_mono"] = None if online else next_retry_mono

    def update_data_flow(
        self,
        local_total=None,
        waiting_upload=None,
        last_upload_at=None,
        last_upload_count=None,
        next_upload_mono=None,
    ):
        """Update SQLite buffer counts and cloud upload progress."""
        with self._lock:
            if local_total is not None:
                self._data_flow["local_total"] = int(local_total)
            if waiting_upload is not None:
                self._data_flow["waiting_upload"] = int(waiting_upload)
            if last_upload_at is not None:
                self._data_flow["last_upload_at"] = last_upload_at
            if last_upload_count is not None:
                self._data_flow["last_upload_count"] = int(last_upload_count)
            if next_upload_mono is not None:
                self._data_flow["next_upload_mono"] = next_upload_mono

    def add_event(self, message, level="INFO"):
        """Append a short plain-English event (keeps the most recent 5)."""
        clean_msg = " ".join(str(message).splitlines()).strip()
        if len(clean_msg) > 95:
            clean_msg = clean_msg[:92] + "..."
        ts = datetime.now().strftime("%H:%M:%S")
        with self._lock:
            self._events.append({"time": ts, "level": level.upper(), "message": clean_msg})

    def snapshot(self):
        """Return a consistent copy of all dashboard state for rendering."""
        with self._lock:
            return {
                "service_name": self._service_name,
                "mode": self._mode,
                "now_str": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "now_mono": time.monotonic(),
                "system": dict(self._system),
                "plcs": [dict(self._plcs[k]) for k in self._plc_order],
                "data_flow": dict(self._data_flow),
                "events": list(self._events),
            }


# Global shared instance used across threads
status_store = StatusStore()


class DashboardEventHandler(logging.Handler):
    """Forward WARNING and ERROR log records to the dashboard's Recent Events panel."""

    def __init__(self, store=status_store):
        super().__init__(level=logging.WARNING)
        self._store = store

    def emit(self, record):
        try:
            level = "ERROR" if record.levelno >= logging.ERROR else "WARN"
            msg = record.getMessage()
            self._store.add_event(msg, level=level)
        except Exception:
            # Never raise from a logging handler
            pass


def _format_countdown(target_mono, now_mono):
    """Format remaining seconds until target_mono as a short human string."""
    if target_mono is None:
        return "-"
    rem = max(0, int(round(target_mono - now_mono)))
    if rem >= 60:
        mins, secs = divmod(rem, 60)
        return f"{mins}m {secs:02d}s"
    return f"{rem}s"


def _build_rich_renderable(snap):
    """Build the Rich Group containing Header, System Status, PLCs, Data Flow, and Events."""
    now_mono = snap["now_mono"]
    mode_style = "bold yellow" if snap["mode"] == "TEST" else "bold green"

    # 1. Header
    header_text = Text()
    header_text.append(f"{snap['service_name']}   ", style="bold cyan")
    header_text.append(f"[{snap['mode']} MODE]   ", style=mode_style)
    header_text.append(snap["now_str"], style="white")
    header_panel = Panel(header_text, box=box.ROUNDED, border_style="cyan")

    # 2. System Status
    sys_table = Table(box=box.SIMPLE, show_header=True, header_style="bold", expand=True)
    sys_table.add_column("Component")
    sys_table.add_column("Status")
    sys_table.add_column("Mode")
    for label, key in [("MQTT Broker", "mqtt"), ("Cloud MySQL", "mysql"), ("Local SQLite", "sqlite")]:
        state = snap["system"].get(key, "Unknown")
        sym, color, _ = _status_symbol_and_color(state)
        sys_table.add_row(
            label,
            f"[{color}]{sym} {state}[/{color}]",
            snap["mode"] if key == "mysql" else "-",
        )
    sys_panel = Panel(sys_table, title="System Status", box=box.ROUNDED, border_style="blue")

    # 3. PLC Controllers Table
    plc_table = Table(box=box.SIMPLE, show_header=True, header_style="bold", expand=True)
    plc_table.add_column("Controller")
    plc_table.add_column("Status")
    plc_table.add_column("Last Read")
    plc_table.add_column("Retry In")
    if not snap["plcs"]:
        plc_table.add_row("No controllers configured", "-", "-", "-")
    else:
        for plc in snap["plcs"]:
            sym, color, _ = _status_symbol_and_color(plc["status"])
            last_read = plc["last_read_at"] or "Never"
            retry_in = (
                _format_countdown(plc["next_retry_mono"], now_mono)
                if plc["status"] == "Offline"
                else "-"
            )
            plc_table.add_row(
                plc["name"],
                f"[{color}]{sym} {plc['status']}[/{color}]",
                last_read,
                retry_in,
            )
    plc_panel = Panel(plc_table, title="PLC Controllers", box=box.ROUNDED, border_style="blue")

    # 4. Data Flow
    df = snap["data_flow"]
    last_up = (
        f"{df['last_upload_at']} ({df['last_upload_count']} rows)"
        if df["last_upload_at"] is not None
        else "Waiting for first upload"
    )
    next_up = _format_countdown(df["next_upload_mono"], now_mono)
    df_table = Table(box=box.SIMPLE, show_header=False, expand=True)
    df_table.add_column("Metric", style="bold")
    df_table.add_column("Value")
    df_table.add_row("Saved Locally (SQLite)", f"{df['local_total']} records")
    df_table.add_row(
        "Waiting to Upload",
        f"[yellow]{df['waiting_upload']} records[/yellow]"
        if df["waiting_upload"] > 0
        else "[green]0 records[/green]",
    )
    df_table.add_row("Last Cloud Upload", last_up)
    df_table.add_row("Next Upload In", next_up)
    df_panel = Panel(df_table, title="Data Flow", box=box.ROUNDED, border_style="blue")

    # 5. Recent Events
    ev_lines = []
    if not snap["events"]:
        ev_lines.append("[dim]No events recorded yet.[/dim]")
    else:
        for ev in snap["events"]:
            lvl = ev["level"]
            if lvl in ("ERROR",):
                badge = "[red]○ ERROR[/red]"
            elif lvl in ("WARN", "WARNING"):
                badge = "[yellow]◐ WARN [/yellow]"
            elif lvl == "OK":
                badge = "[green]● OK   [/green]"
            else:
                badge = "[cyan]● INFO [/cyan]"
            ev_lines.append(f"[dim]{ev['time']}[/dim]  {badge}  {ev['message']}")
    ev_panel = Panel("\n".join(ev_lines), title="Recent Events (Last 5)", box=box.ROUNDED, border_style="blue")

    return Group(header_panel, sys_panel, plc_panel, df_panel, ev_panel)


def _render_ansi_screen(snap):
    """Plain ANSI fallback renderer when `rich` is not installed or fails."""
    now_mono = snap["now_mono"]
    lines = [
        "\033[2J\033[H",
        f"{_ANSI_BOLD}{_ANSI_CYAN}{snap['service_name']} [{snap['mode']} MODE] - {snap['now_str']}{_ANSI_RESET}",
        "-" * 72,
        f"{_ANSI_BOLD}System Status:{_ANSI_RESET}",
    ]
    for label, key in [("MQTT Broker", "mqtt"), ("Cloud MySQL", "mysql"), ("Local SQLite", "sqlite")]:
        state = snap["system"].get(key, "Unknown")
        sym, _, ansi = _status_symbol_and_color(state)
        lines.append(f"  {label:<14}: {ansi}{sym} {state}{_ANSI_RESET}")

    lines.append("")
    lines.append(f"{_ANSI_BOLD}PLC Controllers:{_ANSI_RESET}")
    lines.append(f"  {'Controller':<24} {'Status':<12} {'Last Read':<20} {'Retry In'}")
    for plc in snap["plcs"]:
        sym, _, ansi = _status_symbol_and_color(plc["status"])
        last_read = plc["last_read_at"] or "Never"
        retry_in = (
            _format_countdown(plc["next_retry_mono"], now_mono)
            if plc["status"] == "Offline"
            else "-"
        )
        lines.append(
            f"  {plc['name']:<24} {ansi}{sym} {plc['status']:<10}{_ANSI_RESET} {last_read:<20} {retry_in}"
        )

    df = snap["data_flow"]
    last_up = (
        f"{df['last_upload_at']} ({df['last_upload_count']} rows)"
        if df["last_upload_at"] is not None
        else "Waiting for first upload"
    )
    lines.extend(
        [
            "",
            f"{_ANSI_BOLD}Data Flow:{_ANSI_RESET}",
            f"  Saved Locally : {df['local_total']} records",
            f"  Waiting Upload: {df['waiting_upload']} records",
            f"  Last Upload   : {last_up}",
            f"  Next Upload In: {_format_countdown(df['next_upload_mono'], now_mono)}",
            "",
            f"{_ANSI_BOLD}Recent Events:{_ANSI_RESET}",
        ]
    )
    if not snap["events"]:
        lines.append("  (none)")
    else:
        for ev in snap["events"]:
            lines.append(f"  {ev['time']} [{ev['level']}] {ev['message']}")

    sys.stdout.write("\n".join(lines) + "\n")
    sys.stdout.flush()


def start_dashboard_thread(stop_event, refresh_sec=3.0):
    """Start the single render thread that refreshes the console dashboard in place."""
    interval = max(1.0, min(10.0, float(refresh_sec or 3.0)))

    def _render_loop():
        use_rich = _HAS_RICH
        if use_rich:
            try:
                console = Console()
                with Live(
                    _build_rich_renderable(status_store.snapshot()),
                    console=console,
                    refresh_per_second=1.0,
                    screen=False,
                    transient=False,
                ) as live:
                    while not stop_event.is_set():
                        try:
                            live.update(_build_rich_renderable(status_store.snapshot()))
                        except Exception as exc:
                            logger.exception("Dashboard render error (rich): %s", exc)
                        stop_event.wait(interval)
                return
            except Exception as exc:
                logger.exception("Rich Live failed; falling back to ANSI dashboard: %s", exc)
                use_rich = False

        # Plain ANSI fallback loop
        while not stop_event.is_set():
            try:
                _render_ansi_screen(status_store.snapshot())
            except Exception as exc:
                logger.exception("Dashboard render error (ANSI): %s", exc)
            stop_event.wait(interval)

    t = threading.Thread(target=_render_loop, name="dashboard-render", daemon=True)
    t.start()
    return t
