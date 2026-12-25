"""Run a local Python importer in a Windows job with a hard aggregate memory limit."""
import ctypes as c
import os
from pathlib import Path
import runpy
import sys

def checked(value):
    if not value:
        raise c.WinError(c.get_last_error())
    return value

def cap(mib):
    if sys.platform!="win32" or c.sizeof(c.c_void_p)!=8:
        raise RuntimeError("Requires 64-bit Windows")
    api=c.WinDLL("kernel32",use_last_error=True)
    api.CreateJobObjectW.restype=c.c_void_p
    job=c.c_void_p(checked(api.CreateJobObjectW(None,None)))
    # x64 JOBOBJECT_EXTENDED_LIMIT_INFORMATION. Aggregate commit, including children.
    limits=c.create_string_buffer(144)
    c.c_uint32.from_buffer(limits,16).value=0x200
    c.c_uint64.from_buffer(limits,120).value=mib<<20
    checked(api.SetInformationJobObject(job,9,limits,144))
    checked(api.AssignProcessToJobObject(job,c.c_void_p(-1)))
    def stats():
        checked(api.QueryInformationJobObject(job,9,limits,144,None))
        if not (c.c_uint32.from_buffer(limits,16).value&0x200) or c.c_uint64.from_buffer(limits,120).value!=mib<<20:
            raise RuntimeError("Job memory limit not active")
        return c.c_uint64.from_buffer(limits,136).value>>20
    print("Windows job limit",mib,"MiB, current peak",stats(),"MiB",flush=True)
    return stats

if __name__=="__main__":
    if "MDB_LOG" in os.environ:
        sys.stdout=sys.stderr=open(os.environ["MDB_LOG"],"a",buffering=1)
    stats=cap(int(sys.argv[1]))
    for key in ("OPENBLAS_NUM_THREADS","OMP_NUM_THREADS","MKL_NUM_THREADS","ARROW_NUM_THREADS"):
        os.environ[key]="1"
    os.environ["ARROW_DEFAULT_MEMORY_POOL"]="system"
    sys.argv=sys.argv[2:]
    try:
        runpy.run_path(str(Path(__file__).parent/sys.argv[0]),run_name="__main__")
    finally:
        print("Job peak",stats(),"MiB",flush=True)
