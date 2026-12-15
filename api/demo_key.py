"""Short-lived key handoff from the demo operator's own Windows session."""
import ctypes
import os
from pathlib import Path
import re
import time

KEY_FILE = Path(__file__).resolve().parents[1] / "reports/integration/llm/groq.dpapi"


class Blob(ctypes.Structure):
    _fields_ = [("size", ctypes.c_uint32), ("data", ctypes.c_void_p)]


def demo_key():
    if os.name != "nt" or not KEY_FILE.is_file():
        return None
    try:
        raw = KEY_FILE.read_bytes()
        buf = ctypes.create_string_buffer(raw)
        src = Blob(len(raw), ctypes.addressof(buf))
        out = Blob()
        if not ctypes.windll.crypt32.CryptUnprotectData(ctypes.byref(src), None, None, None, None, 1,
                                                      ctypes.byref(out)):
            return None
        try:
            expiry, key = ctypes.string_at(out.data, out.size).decode().split("|", 1)
            if time.time() < int(expiry) and re.fullmatch(r"gsk_[A-Za-z0-9_-]{30,200}", key):
                return key
        finally:
            ctypes.memset(out.data, 0, out.size)
            ctypes.windll.kernel32.LocalFree(ctypes.c_void_p(out.data))
    except (ValueError, OSError):
        pass
    return None
