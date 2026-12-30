#!/usr/bin/env python
"""Build or update virtual Icechunk stores for the ECCOFS `qck` (quick-save) product.

Source: s3://noaa-nos-eccofs-pds/qck/, classic NetCDF (CDF-2), uncompressed, 3-hourly snapshots.
A run starts at 00:00 on its date and has 65 records, lead 0..192 h, in one of two file layouts:

    eccofs_qck_<run>.nc                 all 65 records (runs 2026-06-08 .. 2026-07-25)
    eccofs_qck_<run>_0001.nc .. _0008   9 records, then 8 per file (runs from 2026-07-27)

`eccofs_qck_<run>_fwd.nc` (2026-06-08 .. 06-14) repeats leads 72..192 h of the same run and is skipped.

Two stores, laid out like eccofs-avg-fmrc and eccofs-avg-best:

    eccofs-qck-fmrc   (time, step, ...)  time = run reference time, step = lead 0..192 h
    eccofs-qck-best   (time, ...)        time = valid time. Each time comes from the newest run whose lead is
                                         more than 24 h, so past times have lead 27..48 h (the middle day of
                                         the 3-day analysis, the same rule as `avg`) and the latest run
                                         supplies the rest. `reference_time` and `step` record the choice.

The files are uncompressed and row-major, so any block of whole rows is one byte range. A chunk is one
time, one depth and ROWS full rows. The references are byte ranges computed from each file's own header.

    python scripts/build_qck.py --local /tmp/qck --max-runs 3   # small test in a local folder
    python scripts/build_qck.py --create                        # first build on Source Cooperative
    python scripts/build_qck.py --expire-days 7                 # what the daily workflow runs
"""
import argparse
import os
import re
import struct
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import dask.array as da
import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from obstore.store import S3Store
from zarr.codecs import BytesCodec

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from build_avg import expire_old, log, store_storage  # noqa: E402

BUCKET = "noaa-nos-eccofs-pds"
SRC = f"s3://{BUCKET}/"
NREC, DT_H = 65, 3
ROWS = 39                     # 1443 = 37 x 39
FILE_RE = re.compile(r"eccofs_qck_(\d{8})(?:_(\d{4}))?\.nc$")
STATIC = ["h", "f", "pm", "pn", "angle", "mask_rho", "lon_rho", "lat_rho"]
SCALARS = ["Vtransform", "Vstretching", "theta_s", "theta_b", "Tcline", "hc", "rho0", "spherical"]
CF = {"lon_rho": {"standard_name": "longitude", "units": "degrees_east"},
      "lat_rho": {"standard_name": "latitude", "units": "degrees_north"},
      "z_slice": {"units": "meter", "positive": "up", "axis": "Z"}}
# the other global attributes describe a single run or a single source file
KEEP_ATTRS = ["title", "type"]
NCTYPE = {1: "i1", 2: "S1", 3: ">i2", 4: ">i4", 5: ">f4", 6: ">f8"}
STORE = S3Store(BUCKET, region="us-east-1", skip_signature=True)


def read(key, start, length, tries=4):
    for i in range(tries):
        try:
            return bytes(STORE.get_range(key, start=start, length=length))
        except Exception:
            if i == tries - 1:
                raise
            time.sleep(2 ** i)


def parse_header(b):
    """Header of a CDF-1/CDF-2 file: record count, global attributes, variables with their byte offsets."""
    if b[:3] != b"CDF" or b[3] not in (1, 2):
        raise ValueError("not a CDF-1/CDF-2 file")
    pos = 4

    def num(fmt=">i"):
        nonlocal pos
        x = struct.unpack_from(fmt, b, pos)[0]
        pos += struct.calcsize(fmt)
        return x

    def raw(n):
        nonlocal pos
        s = b[pos:pos + n]
        pos += (n + 3) // 4 * 4
        return s

    def atts():
        num()
        out = {}
        for _ in range(num()):
            name, dt = raw(num()).decode(), NCTYPE[num()]
            n = num()
            v = raw(n * np.dtype(dt).itemsize)
            if dt == "S1":
                out[name] = v.decode("utf-8", "replace").rstrip("\0")
            else:
                v = np.frombuffer(v, dt)
                out[name] = v[0].item() if n == 1 else v.tolist()
        return out

    nrec = num()
    num()
    dims = [(raw(num()).decode(), num()) for _ in range(num())]
    gattrs = atts()
    num()
    out = {}
    for _ in range(num()):
        name = raw(num()).decode()
        ids = [num() for _ in range(num())]
        a, dt = atts(), NCTYPE[num()]
        num()
        begin = num(">i" if b[3] == 1 else ">q")
        out[name] = dict(dims=[dims[i][0] for i in ids], shape=[dims[i][1] for i in ids], attrs=a,
                         dtype=dt, begin=begin, rec=bool(ids) and dims[ids[0]][1] == 0)
    return nrec, gattrs, out


def nbytes(v):
    return int(np.prod(v["shape"][1:] if v["rec"] else v["shape"])) * np.dtype(v["dtype"]).itemsize


def layout(vars_):
    """What must match between files for one store to hold them all."""
    return {n: (v["dtype"], v["dims"], v["shape"], v["attrs"].get("units"), v["attrs"].get("_FillValue"))
            for n, v in vars_.items() if v["rec"] or n in STATIC + ["z_slice"]}


def list_runs():
    files = {}
    for batch in STORE.list("qck/"):
        for o in batch:
            m = FILE_RE.search(o["path"])
            if m:
                files.setdefault(m[1], {})[int(m[2] or 0)] = (o["path"], o["size"])
    good = {r: [f[i] for i in sorted(f)] for r, f in sorted(files.items()) if set(f) in ({0}, set(range(1, 9)))}
    return good, sorted(set(files) - set(good))


def scan_file(item):
    """Header of one file, with checks that the size and every record time are what the layout implies."""
    run, key, size = item
    nrec, gattrs, V = parse_header(read(key, 0, 65536))
    recsize = sum((nbytes(v) + 3) // 4 * 4 for v in V.values() if v["rec"])
    first = V["ocean_time"]["begin"]
    if first + nrec * recsize != size:
        raise ValueError(f"{key}: size {size} does not match its header")
    t = [np.frombuffer(read(key, first + i * recsize, 8), ">f8")[0] for i in range(nrec)]
    epoch = pd.Timestamp(V["ocean_time"]["attrs"]["units"].removeprefix("seconds since "))
    lead = [(epoch + pd.Timedelta(seconds=round(x)) - pd.Timestamp(run)) / pd.Timedelta(hours=1) for x in t]
    return dict(run=run, key=key, nrec=nrec, recsize=recsize, vars=V, gattrs=gattrs, lead=lead)


def scan(runs, workers):
    """{run: [(file info, record number) for each of the 65 leads]}"""
    items = [(r, k, s) for r, fs in runs.items() for k, s in fs]
    with ThreadPoolExecutor(workers) as ex:
        infos = list(ex.map(scan_file, items))
    ref = layout(infos[0]["vars"])
    out = {r: [] for r in runs}
    for f in infos:
        if layout(f["vars"]) != ref:
            raise ValueError(f"{f['key']}: layout differs from {infos[0]['key']}")
        out[f["run"]] += [(f, i, lead) for i, lead in enumerate(f["lead"])]
    for r, recs in out.items():
        if [x[2] for x in recs] != [DT_H * i for i in range(NREC)]:
            raise ValueError(f"run {r}: leads are not 0..192 h every 3 h")
        out[r] = [(f, i) for f, i, _ in recs]
    return out


def best_series(runs):
    """[(valid time, run, step index)]: the newest run with a lead of more than 24 h, for every valid time."""
    pick = {}
    for r in sorted(runs):
        for i in range(24 // DT_H + 1, NREC):
            pick[pd.Timestamp(r) + pd.Timedelta(hours=DT_H * i)] = (r, i)
    return [(t, *pick[t]) for t in sorted(pick)]


def template(info, lead_dims, coords):
    """Lazy dataset with the final shapes, attributes and encodings; its data chunks are never written."""
    V, enc, dv, cv = info["vars"], {}, {}, dict(coords)
    big = {"serializer": BytesCodec(endian="big"), "compressors": None, "filters": None}
    for n, v in V.items():
        if n == "ocean_time" or not (v["rec"] or n in STATIC):
            continue
        a = {k: x for k, x in v["attrs"].items() if k not in ("time", "coordinates", "_FillValue", "grid")}
        a |= CF.get(n, {})
        dims = (list(lead_dims) if v["rec"] else []) + [d for d in v["dims"] if d != "ocean_time"]
        shape = ([len(coords[d][1]) for d in lead_dims] if v["rec"] else []) + [s for s in v["shape"] if s]
        chunks = [1] * (len(shape) - 2) + [ROWS if v["rec"] else shape[-2], shape[-1]]
        arr = xr.Variable(dims, da.zeros(shape, chunks=shape, dtype="f4"), a)
        (cv if n in ("lon_rho", "lat_rho") else dv)[n] = arr
        enc[n] = {"chunks": tuple(chunks), "_FillValue": v["attrs"].get("_FillValue"), **big}
    for n in SCALARS:
        v = V[n]
        x = np.frombuffer(read(info["key"], v["begin"], nbytes(v)), v["dtype"])[0]
        dv[n] = ((), x.astype(x.dtype.newbyteorder("=")), v["attrs"])
    z = V["z_slice"]
    cv["z_slice"] = ("z_slice", np.frombuffer(read(info["key"], z["begin"], nbytes(z)), z["dtype"]).astype("f4"),
                     {k: x for k, x in z["attrs"].items() if k != "_FillValue"} | CF["z_slice"])
    enc["z_slice"] = {"_FillValue": None}
    for n, c in coords.items():
        enc[n] = {"dtype": "int64", "chunks": (4096,), "units": "hours" if n == "step" else "hours since 2026-06-08"}
    ds = xr.Dataset(dv, cv)
    ds.attrs = {k: info["gattrs"][k] for k in KEEP_ATTRS if k in info["gattrs"]}
    ds.attrs |= {"Conventions": "CF-1.8", "source": f"{SRC}qck/ (virtual references, bytes stay in NOAA's bucket)"}
    return ds, enc


def write_refs(store, name, v, recs, offset):
    """References for `recs` = [(file info, record)], laid out as consecutive (…, depth, row block) chunks."""
    nz = v["shape"][1] if len(v["shape"]) == 4 else 1
    ny, nx = v["shape"][-2:]
    nb, length = ny // ROWS, ROWS * nx * 4
    base = np.array([f["vars"][name]["begin"] + i * f["recsize"] for f, i in recs], dtype="u8")
    off = (base[:, None] + np.arange(nz * nb, dtype="u8")[None] * np.uint64(length)).ravel()
    loc = [SRC + f["key"] for f, _ in recs for _ in range(nz * nb)]
    grid = (nz, nb, 1) if len(v["shape"]) == 4 else (nb, 1)
    bad = store.set_virtual_refs_arr(name, (*offset[1], *grid), loc, off, np.full(off.size, length, "u8"),
                                     arr_offset=(*offset[0], *[0] * len(grid)))
    if bad:
        raise ValueError(f"{name}: {len(bad)} references rejected")


def write_static(store, info):
    for n in STATIC:
        v = info["vars"][n]
        store.set_virtual_ref(f"{n}/c/0/0", SRC + info["key"], offset=v["begin"], length=nbytes(v))


def open_repo(storage, create):
    cfg = icechunk.RepositoryConfig.default()
    cfg.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(SRC, icechunk.s3_store(region="us-east-1", anonymous=True)))
    # split manifests along time, so a read or a daily update touches only some of the references
    cfg.manifest = icechunk.ManifestConfig(splitting=icechunk.ManifestSplittingConfig.from_dict(
        {icechunk.ManifestSplitCondition.AnyArray(): {icechunk.ManifestSplitDimCondition.DimensionName("time"): 32}}))
    auth = icechunk.containers_credentials({SRC: icechunk.s3_anonymous_credentials()})
    if icechunk.Repository.exists(storage):
        return icechunk.Repository.open(storage, cfg, authorize_virtual_chunk_access=auth)
    if not create:
        raise SystemExit("no repository there; pass --create to build it from scratch")
    repo = icechunk.Repository.create(storage, cfg, authorize_virtual_chunk_access=auth)
    repo.save_config()
    return repo


def stored(repo):
    try:
        return xr.open_zarr(repo.readonly_session("main").store, consolidated=False, chunks=None)
    except (zarr.errors.GroupNotFoundError, FileNotFoundError):
        return None


def set_time_axis(store, n, coords):
    """Resize every array with a `time` dimension to n and rewrite the 1-D time coordinates."""
    root = zarr.open_group(store, mode="r+")
    for _, arr in root.arrays():
        d = arr.metadata.dimension_names or ()
        if "time" in d:
            arr.resize(tuple(n if x == "time" else s for x, s in zip(d, arr.shape)))
    for name, hours in coords.items():
        root[name][:] = hours


def hours(ts):
    return ((pd.DatetimeIndex(ts) - pd.Timestamp("2026-06-08")) / pd.Timedelta(hours=1)).to_numpy().astype("i8")


def build_fmrc(repo, recs_of, all_runs):
    old = stored(repo)
    have = [] if old is None else list(pd.to_datetime(old.time.values).strftime("%Y%m%d"))
    new = [r for r in all_runs if r not in have]
    if not new:
        return log("fmrc: up to date")
    if have and new[0] < have[-1]:
        raise SystemExit(f"run {new[0]} is older than the newest stored run {have[-1]}: rebuild the store")
    recs = recs_of(new)
    info = recs[new[0]][0][0]
    times = pd.DatetimeIndex(have + new)
    s = repo.writable_session("main")
    if have:
        set_time_axis(s.store, len(times), {"time": hours(times)})
    else:
        ds, enc = template(info, ("time", "step"), {
            "time": ("time", times, {"standard_name": "forecast_reference_time"}),
            "step": ("step", pd.to_timedelta(np.arange(NREC) * DT_H, "h"), {"standard_name": "forecast_period"})})
        ds.to_zarr(s.store, mode="w", encoding=enc, compute=False, consolidated=False, zarr_format=3)
        write_static(s.store, info)
    flat = [x for r in new for x in recs[r]]
    for n, v in info["vars"].items():
        if v["rec"] and n != "ocean_time":
            write_refs(s.store, n, v, flat, ((len(have), 0), (len(new), NREC)))
    log(f"fmrc: +{len(new)} runs, {len(times)} total, {s.commit(f'qck runs {new[0]}..{new[-1]} ({len(new)})')}")


def build_best(repo, recs_of, all_runs):
    series = best_series(all_runs)
    old, keep = stored(repo), 0
    if old is not None:
        was = list(zip(pd.to_datetime(old.time.values), pd.to_datetime(old.reference_time.values).strftime("%Y%m%d"),
                       (old.step.values / np.timedelta64(DT_H, "h")).astype(int)))
        while keep < min(len(was), len(series)) and was[keep] == series[keep]:
            keep += 1
        if keep == len(was) == len(series):
            return log("best: up to date")
    todo = series[keep:]
    recs = recs_of(sorted({r for _, r, _ in todo}))
    flat = [recs[r][i] for _, r, i in todo]
    info = flat[0][0]
    times, refs = [x[0] for x in series], [pd.Timestamp(x[1]) for x in series]
    s = repo.writable_session("main")
    if old is not None:
        # cut back first: this drops the references of the old forecast tail
        set_time_axis(s.store, keep, {})
        set_time_axis(s.store, len(series), {"time": hours(times), "reference_time": hours(refs),
                                             "step": np.array([x[2] * DT_H for x in series])})
    else:
        ds, enc = template(info, ("time",), {
            "time": ("time", pd.DatetimeIndex(times), {"standard_name": "time", "axis": "T"}),
            "reference_time": ("time", pd.DatetimeIndex(refs), {"standard_name": "forecast_reference_time",
                                                                "long_name": "start of the run this time comes from"}),
            "step": ("time", pd.to_timedelta([x[2] * DT_H for x in series], "h"),
                     {"standard_name": "forecast_period", "long_name": "lead time in the run this time comes from"})})
        ds.to_zarr(s.store, mode="w", encoding=enc, compute=False, consolidated=False, zarr_format=3)
        write_static(s.store, info)
    for n, v in info["vars"].items():
        if v["rec"] and n != "ocean_time":
            write_refs(s.store, n, v, flat, ((keep,), (len(todo),)))
    zarr.open_group(s.store, mode="r+").attrs["latest_run"] = series[-1][1]
    log(f"best: kept {keep}, wrote {len(todo)}, {len(series)} times {times[0]} .. {times[-1]}, "
        f"{s.commit(f'qck best estimate {times[0]} .. {times[-1]}')}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bucket", default="ocean-icechunks")
    ap.add_argument("--prefix", default="noaa-eccofs", help="folder of the two stores in the bucket")
    ap.add_argument("--endpoint", default="https://data.source.coop")
    ap.add_argument("--profile", help="AWS profile to read credentials from when AWS_ACCESS_KEY_ID is not set")
    ap.add_argument("--local", help="write to this local folder instead (for testing); creates the stores if needed")
    ap.add_argument("--create", action="store_true", help="create the repositories if they do not exist (otherwise an error)")
    ap.add_argument("--expire-days", type=int, help="after writing, expire snapshots older than this many days and garbage-collect")
    ap.add_argument("--max-runs", type=int, help="use only the first N runs (for testing)")
    ap.add_argument("--workers", type=int, default=48)
    args = ap.parse_args()
    runs, bad = list_runs()
    if args.max_runs:
        runs = dict(list(runs.items())[:args.max_runs])
    log(f"{len(runs)} complete runs {min(runs)}..{max(runs)}; incomplete, skipped: {bad}")
    cache = {}

    def recs_of(names):
        need = {r: runs[r] for r in names if r not in cache}
        if need:
            cache.update(scan(need, args.workers))
            log(f"read headers and times of {sum(map(len, need.values()))} files")
        return cache

    for name, build in (("eccofs-qck-fmrc", build_fmrc), ("eccofs-qck-best", build_best)):
        storage = (icechunk.local_filesystem_storage(f"{args.local}/{name}") if args.local
                   else store_storage(args, f"{args.prefix}/{name}"))
        repo = open_repo(storage, args.create or bool(args.local))
        build(repo, recs_of, list(runs))
        if args.expire_days:
            expire_old(repo, args.expire_days)


if __name__ == "__main__":
    main()
