"""Call verify inside trusted phase.run before each dispatch."""

import ctypes
from ctypes import wintypes
import json
from pathlib import Path
import tomllib
from urllib import request
from urllib.parse import urlsplit


class _NoRedirect(request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def _status_pid():
    opener = request.build_opener(request.ProxyHandler({}), _NoRedirect())
    with opener.open('http://127.0.0.1:4771/api/status', timeout=3) as response:
        if response.status != 200:
            raise ValueError('Unexpected status response')
        pid = json.load(response)['pid']
    if type(pid) is not int or not 0 < pid <= 0xFFFFFFFF:
        raise ValueError('Invalid process ID')
    return pid


def _check_image(pid, binary):
    kernel = ctypes.WinDLL('kernel32', use_last_error=True)
    open_process = kernel.OpenProcess
    open_process.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
    open_process.restype = wintypes.HANDLE
    query = kernel.QueryFullProcessImageNameW
    query.argtypes = (wintypes.HANDLE, wintypes.DWORD, wintypes.LPWSTR,
                      ctypes.POINTER(wintypes.DWORD))
    query.restype = wintypes.BOOL
    close = kernel.CloseHandle
    close.argtypes = (wintypes.HANDLE,)
    close.restype = wintypes.BOOL

    wait = kernel.WaitForSingleObject
    wait.argtypes = (wintypes.HANDLE, wintypes.DWORD)
    wait.restype = wintypes.DWORD
    # SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION
    handle = open_process(0x00100000 | 0x1000, False, pid)
    if not handle:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        buf = ctypes.create_unicode_buffer(32768)
        size = wintypes.DWORD(len(buf))
        if not query(handle, 0, buf, ctypes.byref(size)):
            raise ctypes.WinError(ctypes.get_last_error())
        image = Path(buf.value)
        if not image.is_absolute() or not image.samefile(binary):
            raise ValueError('Unexpected process image')
        if wait(handle, 0) != 0x102:  # Only WAIT_TIMEOUT indicates a live process.
            raise ValueError('Process exited or liveness check failed')
    finally:
        if not close(handle):
            raise ctypes.WinError(ctypes.get_last_error())


def _matches(item, model):
    allowed = item.get('allowed_models', [])
    if not isinstance(allowed, list) or not all(isinstance(m, str) for m in allowed):
        raise ValueError('Invalid allowed_models')
    if 'model' in item and not isinstance(item['model'], str):
        raise ValueError('Invalid primary model')
    return item.get('model') == model or model in allowed


def verify(binary: Path, model: str) -> None:
    if not isinstance(model, str) or not model.strip():
        raise ValueError('Invalid model')
    _check_image(_status_pid(), binary)
    with (Path.home() / '.axon-rs' / 'pool.toml').open('rb') as stream:
        pool = tomllib.load(stream)

    accounts = pool.get('cli_accounts', [])
    if not isinstance(accounts, list) or any(_matches(a, model) for a in accounts):
        raise ValueError('Invalid or conflicting CLI accounts')

    matches = []
    for endpoint in pool['endpoints']:
        enabled = endpoint.get('enabled', True)
        if type(enabled) is not bool:
            raise ValueError('Invalid enabled flag')
        if enabled and endpoint.get('cost_tier') == 'free_pool' and _matches(endpoint, model):
            matches.append(endpoint)
    if len(matches) != 1 or matches[0].get('model') != model:
        raise ValueError('Expected one matching free-pool primary')

    base = matches[0]['base_url']
    if not isinstance(base, str) or any(ord(c) <= 32 or ord(c) == 127 for c in base):
        raise ValueError('Invalid base URL')
    url = urlsplit(base)
    if url.scheme != 'http' or (url.netloc, model) not in (('127.0.0.1:58332', 'gpt-6.3-astra'), ('localhost:58332', 'gpt-6.3-astra'), ('127.0.0.1:8326', 'workbuddy/deepseek-v4.1-flash'), ('localhost:8326', 'workbuddy/deepseek-v4.1-flash')):
        raise ValueError('Unexpected endpoint origin')
