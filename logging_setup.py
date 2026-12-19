import logging
from logging.handlers import RotatingFileHandler
import os
import sys
import threading

try:
    import colorama
    colorama.init(autoreset=True)
    _HAS_COLORAMA = True
except Exception:
    _HAS_COLORAMA = False

GREEN_EXTRA = {"console_color": "green"}

_ANSI_GREEN = "\033[92m"
_ANSI_YELLOW = "\033[93m"
_ANSI_RED = "\033[91m"
_ANSI_RESET = "\033[0m"


class _CleanLogFormatter(logging.Formatter):
    """Align log columns and normalize logger/thread names for readability."""

    def __init__(self, fmt, datefmt=None, use_color=False):
        super().__init__(fmt, datefmt=datefmt)
        self.use_color = use_color

    def format(self, record):
        record.logger_label = "main" if record.name == "__main__" else record.name
        thread_name = (record.threadName or "MainThread").rstrip("-")
        if len(thread_name) > 15:
            thread_name = thread_name[:15]
        record.thread_label = thread_name
        formatted = super().format(record)

        if not self.use_color:
            return formatted

        color = getattr(record, "console_color", None)
        if color == "green":
            return f"{_ANSI_GREEN}{formatted}{_ANSI_RESET}"
        if record.levelno >= logging.ERROR:
            return f"{_ANSI_RED}{formatted}{_ANSI_RESET}"
        if record.levelno >= logging.WARNING:
            return f"{_ANSI_YELLOW}{formatted}{_ANSI_RESET}"
        return formatted


def _resolve_log_level(level_name):
    """Resolve log level string to logging integer constant, defaulting to INFO."""
    env_level = os.environ.get("CENTAURUS_LOG_LEVEL")
    name = (env_level or level_name or "INFO").strip().upper()
    level = getattr(logging, name, None)
    return level if isinstance(level, int) else logging.INFO


def _install_exception_hooks():
    """Ensure uncaught main-thread and worker-thread exceptions are written to logs."""
    def _sys_excepthook(exc_type, exc_value, exc_traceback):
        if issubclass(exc_type, KeyboardInterrupt):
            sys.__excepthook__(exc_type, exc_value, exc_traceback)
            return
        logging.getLogger(__name__).critical(
            "Uncaught exception", exc_info=(exc_type, exc_value, exc_traceback)
        )

    def _thread_excepthook(args):
        if issubclass(args.exc_type, SystemExit):
            return
        logging.getLogger(__name__).critical(
            "Uncaught exception in thread %s",
            args.thread.name if args.thread else "unknown",
            exc_info=(args.exc_type, args.exc_value, args.exc_traceback),
        )

    sys.excepthook = _sys_excepthook
    if hasattr(threading, "excepthook"):
        threading.excepthook = _thread_excepthook


def configure_logging(log_cfg=None, console_enabled=True, event_handler=None):
    """Configure optional console output, main rotating file, and error-only rotating file."""
    log_cfg = log_cfg or {}
    base_dir = os.path.dirname(os.path.abspath(__file__))
    log_dir = os.environ.get("CENTAURUS_LOG_DIR") or log_cfg.get("dir", "logs")
    if not os.path.isabs(log_dir):
        log_dir = os.path.join(base_dir, log_dir)

    log_file = os.path.join(log_dir, log_cfg.get("file", "centaurus_water_tanks.log"))
    error_log_file = os.path.join(log_dir, log_cfg.get("error_file", "centaurus_water_tanks_error.log"))
    max_bytes = int(log_cfg.get("max_bytes", 5 * 1024 * 1024))
    backup_count = int(log_cfg.get("backup_count", 5))
    log_level = _resolve_log_level(log_cfg.get("level", "INFO"))

    fmt = "%(asctime)s | %(levelname)-8s | %(thread_label)-15s | %(logger_label)-14s | %(message)s"
    datefmt = "%Y-%m-%d %H:%M:%S"

    console_formatter = _CleanLogFormatter(fmt, datefmt=datefmt, use_color=True)
    file_formatter = _CleanLogFormatter(fmt, datefmt=datefmt, use_color=False)

    root_logger = logging.getLogger()
    root_logger.setLevel(log_level)
    root_logger.handlers.clear()

    # Silence verbose third-party plugin registration logs from mysql.connector
    logging.getLogger("mysql.connector").setLevel(logging.WARNING)

    if console_enabled:
        stream_handler = logging.StreamHandler(sys.stdout)
        stream_handler.setLevel(log_level)
        stream_handler.setFormatter(console_formatter)
        root_logger.addHandler(stream_handler)

    if event_handler is not None:
        root_logger.addHandler(event_handler)

    try:
        os.makedirs(log_dir, exist_ok=True)
        file_handler = RotatingFileHandler(
            log_file,
            maxBytes=max_bytes,
            backupCount=backup_count,
            encoding="utf-8",
        )
        file_handler.setLevel(log_level)
        file_handler.setFormatter(file_formatter)
        root_logger.addHandler(file_handler)

        error_handler = RotatingFileHandler(
            error_log_file,
            maxBytes=max_bytes,
            backupCount=backup_count,
            encoding="utf-8",
        )
        error_handler.setLevel(logging.ERROR)
        error_handler.setFormatter(file_formatter)
        root_logger.addHandler(error_handler)
    except OSError as exc:
        root_logger.warning("Failed to initialize file logging at %s: %s", log_file, exc)

    _install_exception_hooks()
    return log_file, error_log_file
