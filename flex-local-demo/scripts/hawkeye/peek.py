#!/usr/bin/env python3
"""Show the newest record on each HawkEye topic, decoded (SIMULATION).

    make hawkeye-peek

Decodes the Confluent-framed Avro with the Schema Registry's schema (the same
decoder as score.py). Standard library only; runs rpk inside the Redpanda container.
"""
import json
import subprocess
import sys

from score import DEMO, Registry, env


def newest(topic, registry):
    out = subprocess.run(
        ["docker", "compose", "exec", "-T", "redpanda", "rpk", "topic", "consume", topic,
         "-o", "@-5s:end", "-n", "1", "-f", "%v{hex}\\n"],
        cwd=DEMO, capture_output=True, timeout=30,
    ).stdout.decode().split()
    return registry.decode(bytes.fromhex(out[0])) if out else None


def tidy(rec):
    """Round floats for reading: coordinates to 6 places, everything else to 2."""
    r = lambda k, v: round(v, 6 if k in ("lat", "lon") else 2) if isinstance(v, float) else v
    return {k: [r(k, x) for x in v] if isinstance(v, list) else r(k, v) for k, v in rec.items()}


def main():
    registry = Registry(f"http://localhost:{env('HOST_SR_PORT', '18081')}")
    for name, default in [("HAWKEYE_TOPIC_TELEMETRY", "hawkeye.drone.telemetry"),
                          ("HAWKEYE_TOPIC_READINGS", "hawkeye.thermal.readings"),
                          ("HAWKEYE_TOPIC_TRUTH", "hawkeye.truth.targets"),
                          ("HAWKEYE_TOPIC_FIXES", "hawkeye.thermal.fixes")]:
        topic = env(name, default)
        try:
            rec = newest(topic, registry)
        except subprocess.TimeoutExpired:
            rec = None
        print(f"── {topic}")
        print("   " + (json.dumps(tidy(rec)) if rec else "(nothing in the last 5 s — is HawkEye running? make hawkeye)"))


if __name__ == "__main__":
    sys.exit(main())
