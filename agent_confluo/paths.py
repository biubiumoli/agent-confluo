import os
from pathlib import Path


def default_cache_dir() -> Path:
    env_dir = os.environ.get("AGENT_CONFLUO_CACHE_DIR")
    if env_dir:
        return Path(env_dir).expanduser()
    if os.name == "nt":
        local_app = os.environ.get("LOCALAPPDATA")
        if local_app:
            return Path(local_app) / "agent-confluo" / "cache"
    else:
        xdg = os.environ.get("XDG_CACHE_HOME")
        if xdg and os.path.isabs(xdg):
            return Path(xdg) / "agent-confluo"
    return Path.home() / ".cache" / "agent-confluo"
