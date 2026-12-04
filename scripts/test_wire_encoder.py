"""Local test (no Databricks needed): checks the dependency-free wire encoder in notebooks/_common.py against the real protobuf parser,
and which corrupt payloads a real parser rejects. Usage: pip install grpcio-tools protobuf; python scripts/test_wire_encoder.py .  (from the bundle root)
"""
import importlib.util, re, subprocess, sys, tempfile, os, random, types, struct, time, uuid, zlib, json

ROOT = os.path.abspath(sys.argv[1])
tmp = tempfile.mkdtemp()
# compile protos to python modules (each has the same names, so compile into separate dirs)
mods = {}
for v in ["v1", "v2", "v3_breaking"]:
    out = os.path.join(tmp, v); os.makedirs(out)
    subprocess.check_call([sys.executable, "-m", "grpc_tools.protoc", f"-I{ROOT}/proto", f"--python_out={out}", f"{ROOT}/proto/order_event_{v}.proto"])
    sys.path.insert(0, out)
    spec = importlib.util.spec_from_file_location(f"pb_{v}", f"{out}/order_event_{v}_pb2.py")
    # separate pools: load each in its own process to avoid duplicate symbol clashes
    mods[v] = f"{out}/order_event_{v}_pb2.py"

# extract the pure-python encoder portion of _common.py (between the markers) and exec it
src = open(f"{ROOT}/notebooks/_common.py").read()
start = src.index("EVENT_TYPES = {")
end = src.index("CORRUPT_KINDS = [")
end = src.index("\n", end)
ns = {"struct": struct, "time": time, "uuid": uuid, "random": random}
exec(src[start:end], ns)
encode_order, make_event, corrupt, CORRUPT_KINDS = ns["encode_order"], ns["make_event"], ns["corrupt"], ns["CORRUPT_KINDS"]

def load(v):
    code = f"""
import sys
sys.path.insert(0, {os.path.dirname(mods[v])!r})
import order_event_{v}_pb2 as m
print(m.OrderEvent.__name__)
"""
    return code

# run the real parsing checks in one subprocess per schema version (avoids protobuf symbol-pool clashes)
check = r'''
import sys, json, random
sys.path.insert(0, sys.argv[1]); mod = __import__(sys.argv[2]); payloads = json.load(open(sys.argv[3]))
M = mod.OrderEvent
res = []
for p in payloads:
    b = bytes.fromhex(p["hex"]); m = M()
    try:
        m.ParseFromString(b); res.append({"ok": True, "msg": {f.name: (getattr(m, f.name) if f.message_type is None else None) for f in M.DESCRIPTOR.fields}, "merchant": (m.merchant.merchant_id, m.merchant.country) if "merchant" in M.DESCRIPTOR.fields_by_name else None})
    except Exception as e:
        res.append({"ok": False, "err": type(e).__name__})
print(json.dumps(res))
'''
open(os.path.join(tmp, "check.py"), "w").write(check)

def run_check(v, items):
    pf = os.path.join(tmp, f"in_{v}.json"); json.dump(items, open(pf, "w"))
    out = subprocess.check_output([sys.executable, os.path.join(tmp, "check.py"), os.path.dirname(mods[v]), f"order_event_{v}_pb2", pf])
    return json.loads(out)

random.seed(7)
events = [make_event() for _ in range(300)]
failures = 0

# 1) v1 and v2 round trip
for v in ["v1", "v2"]:
    items = [{"hex": encode_order(e, v).hex()} for e in events]
    res = run_check(v, items)
    for e, r in zip(events, res):
        assert r["ok"], (v, r)
        m = r["msg"]
        assert m["order_id"] == e["order_id"] and m["customer_id"] == e["customer_id"]
        assert m["amount_minor"] == e["amount_minor"] and m["currency"] == e["currency"]
        assert m["event_ts_ms"] == e["event_ts_ms"]
        assert m["event_type"] == ns["EVENT_TYPES"][e["event_type"]]
        if v == "v2":
            assert m["payment_method"] == e["payment_method"] and abs(m["risk_score"] - e["risk_score"]) < 1e-12
            assert tuple(r["merchant"]) == (e["merchant"]["merchant_id"], e["merchant"]["country"])
    print(f"{v}: {len(events)} messages round-trip OK with real protobuf parser")

# 2) corrupt payloads: which ones does a real parser reject?
for v in ["v1", "v2"]:
    for kind in CORRUPT_KINDS:
        items = [{"hex": corrupt(encode_order(e, v), kind).hex()} for e in events[:100]]
        res = run_check(v, items)
        rejected = sum(1 for r in res if not r["ok"])
        # empty parses to an empty message (all fields default) -> caught by the order_id IS NULL rule
        empties = sum(1 for r in res if r["ok"] and not r["msg"]["order_id"])
        print(f"{v} corrupt={kind:9s}: parser rejected {rejected}/100, parsed-as-empty {empties}/100")
        assert rejected + empties == 100, (v, kind, rejected, empties)

# 3) v1/v2 bytes read with the BREAKING v3 descriptor: amount (field 3, varint) must not populate amount_text
items = [{"hex": encode_order(e, "v2").hex()} for e in events[:100]]
res = run_check("v3_breaking", items)
nulls = sum(1 for r in res if r["ok"] and not r["msg"]["amount_text"])
print(f"v3_breaking reading v2 bytes: amount_text empty in {nulls}/100, parsed ok {sum(r['ok'] for r in res)}/100")
assert nulls == 100
print("ALL LOCAL CHECKS PASSED")
