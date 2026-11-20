import requests
import time
import json
import sys

URL = "http://localhost:8090/query"

def run_query(sql, label):
    print(f"\n--- {label} ---")
    print(f"SQL: {sql}")
    payload = {"sql": sql, "format": "json"}
    
    try:
        start = time.time()
        resp = requests.post(URL, json=payload, timeout=30)
        elapsed_total = (time.time() - start) * 1000
        
        if resp.status_code != 200:
            print(f"Error {resp.status_code}: {resp.text}")
            return None
            
        data = resp.json()
        print(f"Total Latency: {elapsed_total:.1f}ms (Server Execution: {data['elapsed_ms']:.1f}ms)")
        print(f"Rows Returned: {data['row_count']}")
        print(f"Rows Scanned: {data['rows_scanned']}")
        print(f"Bytes Scanned: {data['bytes_scanned'] / 1024:.1f} KB")
        
        return data
    except Exception as e:
        print(f"Request failed: {e}")
        return None

def main():
    # 0. Warm-up
    print("Performing warm-up query...")
    run_query("SELECT count(*) FROM aircraft_tracks WHERE _epoch = 0", "Warm-up")
    
    time.sleep(1)

    # 1. Full scan (Select *)
    # Should fetch all temporal columns + geometry from shard
    full = run_query("SELECT * FROM aircraft_tracks WHERE _epoch = 0 LIMIT 10", "Full Scan (SELECT *)")

    # 2. Selective scan (demand_mbps ONLY)
    # Should ONLY fetch demand_mbps (temporal) and skip geometry
    # Note: macaddress/airline/tail_number are static in this dataset, loaded once from base.
    selective = run_query("SELECT tail_number, demand_mbps FROM aircraft_tracks WHERE _epoch = 0 LIMIT 10", "Selective Scan (tail_number, demand_mbps)")

    if full and selective:
        b_full = full['bytes_scanned']
        b_sel = selective['bytes_scanned']
        
        if b_full > 0:
            ratio = b_sel / b_full
            reduction = (1.0 - ratio) * 100
            print(f"\nResource Utilization Summary:")
            print(f"  Full Scan Bytes: {b_full / 1024:.1f} KB")
            print(f"  Selective Scan Bytes: {b_sel / 1024:.1f} KB")
            print(f"  I/O Reduction: {reduction:.1f}%")
            
            if reduction > 20:
                print("\n✅ SUCCESS: Selective fetching is working! I/O significantly reduced.")
            else:
                print("\n⚠️  WARNING: Reduction is less than 20%. Geometry might be large or only few temporal columns exist.")
        else:
            print("\n❌ ERROR: Bytes scanned reported as zero. Check metrics instrumentation.")
    else:
        print("\n❌ ERROR: Queries failed.")

if __name__ == "__main__":
    main()
