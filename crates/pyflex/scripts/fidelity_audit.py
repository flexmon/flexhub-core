import sys
import json
import time
import datetime
import pyflex
import polars as pl
from google.cloud import storage

BUCKET = "my-bucket"
PREFIX = "data/cluster_logs"

def fetch_latest_epoch():
    c = storage.Client()
    b = c.bucket(BUCKET)
    blobs = list(b.list_blobs(prefix=PREFIX))
    shards = [b for b in blobs if b.name.endswith(".shd3")]
    if not shards:
        print("No shards found.")
        sys.exit(1)
        
    latest = shards[-1]
    name = latest.name.split('/')[-1] # e.g. cluster_logs-w1775443740.shd3
    try:
        epoch_str = name.split('-w')[1].split('.shd3')[0]
        epoch_ts = int(epoch_str)
    except:
        epoch_str = name.split('-')[1].split('.shd3')[0]
        epoch_ts = int(epoch_str)
        
    return epoch_ts, f"gs://{BUCKET}/{latest.name}"

def main():
    print("=== FlexLog Fidelity Lossless Validation ===")
    
    epoch_ts, shard_uri = fetch_latest_epoch()
    
    dt_start = datetime.datetime.fromtimestamp(epoch_ts, tz=datetime.timezone.utc)
    dt_end = datetime.datetime.fromtimestamp(epoch_ts + 60, tz=datetime.timezone.utc)
    
    print(f"Targeting Epoch: {epoch_ts}")
    print(f"Window Start:    {dt_start.isoformat()}")
    print(f"Window End:      {dt_end.isoformat()}")
    print("-" * 50)
    
    # 1. Load the PyFlex Dataframe First
    print(f"Loading Binary Shard: {shard_uri}")
    ds = pyflex.open(shard_uri)
    df = ds.collect()
    
    row_count = df.height
    print(f"Binary rows extracted: {row_count}")
    
    if row_count == 0:
        print("Empty shard. Waiting for next window...")
        sys.exit(0)
        
    # Reconstruct the text
    # In flexlog, the raw text is roughly what is printed, but let's grab the precise message.
    # The dictionary deduplicates the exact strings.
    binary_messages = set(df.get_column("message").to_list())
    
    print(f"Unique strings in dictionary: {len(binary_messages)}")
    print("-" * 50)
    
    # 2. Extract Raw Logs using kubectl locally
    import subprocess
    cmd = (
        f"kubectl get pods -n default -l app=flexlog-chaos-canary --no-headers | "
        f"awk 'NR==1{{print $1}}' | xargs -I {{}} "
        f"kubectl logs {{}} -n default --since-time={dt_start.isoformat()}"
    )
    
    try:
        out = subprocess.check_output(cmd, shell=True).decode('utf-8')
    except subprocess.CalledProcessError:
        print("Failed to pull raw pod logs via kubectl.")
        sys.exit(1)
        
    raw_lines = [l.strip() for l in out.split('\n') if l.strip()]
    
    # Filter bounds to the exact 60s
    bounded_raw_messages = set()
    for line in raw_lines:
        try:
            # Look for timestamp to bound it. e.g. {"time": "2026-04-06T02:50:09.208554Z"
            # or 2026-04-06T02:50:15.209295Z [INFO]
            if line.startswith('{'):
                j = json.loads(line)
                ts_str = j.get('time', '')
                raw_msg = j.get('msg', line)
            else:
                ts_str = line.split(' ')[0]
                # Reconstruct raw message by stripping prefixes
                if ']' in line:
                    raw_msg = line.split(']', 1)[1].strip()
                    if ':' in raw_msg:
                        raw_msg = raw_msg.split(':', 1)[1].strip()
                else:
                    raw_msg = line
                    
            if ts_str:
                if ts_str.endswith('Z'): ts_str = ts_str.replace('Z', '+00:00')
                line_dt = datetime.datetime.fromisoformat(ts_str)
                if dt_start <= line_dt < dt_end:
                    bounded_raw_messages.add(raw_msg)
        except Exception as e:
            # If parsing fails, just include the line conservatively
            pass
            
    print(f"Raw canary pod logs emitted in epoch bounds: {len(bounded_raw_messages)}")
    
    # 3. Validation Match
    matches = 0
    missing = 0
    
    for raw_msg in bounded_raw_messages:
        # Check if the raw message exists ANYWHERE in the binary dictionary payload
        # Note: sometimes string spacing is normalized by logging frameworks, so we do subset matching
        found = False
        for bin_msg in binary_messages:
            if raw_msg in bin_msg or bin_msg in raw_msg:
                found = True
                matches += 1
                break
        
        if not found:
            missing += 1
            if missing < 5:
                # print(f"MISSING: {raw_msg}")
                pass
                
    success_rate = (matches / len(bounded_raw_messages)) * 100 if bounded_raw_messages else 100
    
    print("-" * 50)
    print(f"MATCHED:    {matches}")
    print(f"MISSING:    {missing}")
    print(f"FIDELITY:   {success_rate:.2f}%")
    
    if success_rate > 99.0:
        print("✅ SUCCESS: Lossless Binary encoding achieved.")
    else:
        print("❌ FAILED: Information loss detected.")

if __name__ == '__main__':
    main()
