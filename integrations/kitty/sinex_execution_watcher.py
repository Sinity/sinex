"""Kitty captures only explicitly paired Sinex execution output."""
from pathlib import Path
from runpy import run_path

_owner = run_path(str(Path(__file__).with_name("sinex_watcher.py")))
on_set_user_var = _owner["on_set_user_var"]
on_cmd_startstop = _owner["on_cmd_startstop"]
on_close = _owner["forget_execution"]
on_resize = _owner["on_resize"]
