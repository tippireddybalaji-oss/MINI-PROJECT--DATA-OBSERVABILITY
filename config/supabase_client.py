"""
config/supabase_client.py
Smart DB client — tries Supabase first, auto-falls back to local SQLite.

This means the system runs fully offline when Supabase is paused or
unreachable (e.g. free-tier project suspension). All data is then stored
in local_data.db in the project root.
"""
import socket
from urllib.parse import urlparse
from config.settings import SUPABASE_URL, SUPABASE_SERVICE_ROLE_KEY


def _supabase_reachable() -> bool:
    """Quick DNS + TCP probe to see if Supabase host is reachable."""
    if not SUPABASE_URL:
        return False
    try:
        host = urlparse(SUPABASE_URL).hostname
        socket.setdefaulttimeout(3)
        socket.getaddrinfo(host, 443)
        return True
    except Exception:
        return False


_client = None
_using_local = False


def get_client():
    """
    Return the active DB client.
    Prefers Supabase; falls back to local SQLite automatically.
    """
    global _client, _using_local

    if _client is not None:
        return _client

    if _supabase_reachable():
        try:
            from supabase import create_client
            _client = create_client(SUPABASE_URL, SUPABASE_SERVICE_ROLE_KEY)
            _using_local = False
            print("[DB] Connected to Supabase ✅")
            return _client
        except Exception as e:
            print(f"[DB] Supabase connect failed ({e}), switching to local SQLite.")

    # Fallback: local SQLite
    from config.local_db import get_local_client
    _client = get_local_client()
    _using_local = True
    print("[DB] Using local SQLite database (local_data.db) 📦")
    return _client


def is_using_local() -> bool:
    """Returns True when running against local SQLite instead of Supabase."""
    return _using_local

