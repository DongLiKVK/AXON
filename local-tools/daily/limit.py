"""Windows resource limits for guard.py and its future children."""

import ctypes as ct
from ctypes.wintypes import BOOL, DWORD, HANDLE, LPCWSTR, LPVOID

JobObjectBasicLimitInformation = 2
JobObjectCpuRateControlInformation = 15
JOB_OBJECT_LIMIT_PRIORITY_CLASS = 0x20
BELOW_NORMAL_PRIORITY_CLASS = 0x4000
JOB_OBJECT_CPU_RATE_CONTROL_ENABLE = 0x1
JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP = 0x4


class _BasicLimits(ct.Structure):
    _fields_ = [
        ('PerProcessUserTimeLimit', ct.c_int64),
        ('PerJobUserTimeLimit', ct.c_int64),
        ('LimitFlags', DWORD),
        ('MinimumWorkingSetSize', ct.c_size_t),
        ('MaximumWorkingSetSize', ct.c_size_t),
        ('ActiveProcessLimit', DWORD),
        ('Affinity', ct.c_size_t),
        ('PriorityClass', DWORD),
        ('SchedulingClass', DWORD),
    ]


class _CpuLimits(ct.Structure):
    # Hard-cap mode uses the CpuRate member of the DWORD-sized union.
    _fields_ = [('ControlFlags', DWORD), ('CpuRate', DWORD)]


_kernel = ct.WinDLL('kernel32', use_last_error=True)


def _bind(name, result, *args):
    fn = getattr(_kernel, name)
    fn.restype = result
    fn.argtypes = args
    return fn


_create = _bind('CreateJobObjectW', HANDLE, LPVOID, LPCWSTR)
_set = _bind('SetInformationJobObject', BOOL, HANDLE, ct.c_int, LPVOID, DWORD)
_current = _bind('GetCurrentProcess', HANDLE)
_assign = _bind('AssignProcessToJobObject', BOOL, HANDLE, HANDLE)
_close = _bind('CloseHandle', BOOL, HANDLE)
_job = None


def _check(result):
    if not result:
        raise ct.WinError(ct.get_last_error())
    return result


def attach():
    """Call once in the guard before spawning cargo; propagate any failure."""
    global _job
    basic = _BasicLimits(LimitFlags=JOB_OBJECT_LIMIT_PRIORITY_CLASS,
                         PriorityClass=BELOW_NORMAL_PRIORITY_CLASS)
    cpu = _CpuLimits(JOB_OBJECT_CPU_RATE_CONTROL_ENABLE |
                     JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP, 2500)
    job = _check(_create(None, None))
    try:
        _check(_set(job, JobObjectBasicLimitInformation,
                    ct.byref(basic), ct.sizeof(basic)))
        _check(_set(job, JobObjectCpuRateControlInformation,
                    ct.byref(cpu), ct.sizeof(cpu)))
        _check(_assign(job, _current()))
    except BaseException:
        _check(_close(job))
        raise
    _job = job  # Keep the handle until process exit.
