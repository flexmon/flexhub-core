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
        print(f"Bytes Scanned: {data['bytes_scanned'] / 1024 / 1024:.2f} MB")
        
        return data
    except Exception as e:
        print(f"Request failed: {e}")
        return None

def main():
    # 0. Warm-up (Ensure catalog is loaded and metadata is cached)
    print("Performing warm-up query...")
    run_query("SELECT count(*) FROM \"level1-ndr-flight-tracks\"", "Warm-up")
    
    # Wait a bit for background registrations if any
    time.sleep(1)

    # 1. Full scan (Select *)
    # This should trigger full fetching of all columns in the manifest
    full = run_query("SELECT * FROM \"level1-ndr-flight-tracks\" LIMIT 10", "Full Scan (SELECT *)")

    # 2. Selective scan (Targeted columns)
    # This should ONLY fetch the requested columns + geometry
    selective = run_query("SELECT macaddress, fl_sinr FROM \"level1-ndr-flight-tracks\" LIMIT 10", "Selective Scan (macaddress, fl_sinr)")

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
            
            if reduction > 30:
                print("\n✅ SUCCESS: Selective fetching is working! Bytes scanned significantly reduced.")
            else:
                print("\n⚠️  WARNING: Reduction is less than 30%. Check if many columns are small or if geometry dominates.")
        else:
            print("\n❌ ERROR: Bytes scanned reported as zero. Check metrics instrumentation.")
    else:
        print("\n❌ ERROR: Queries failed.")

if __name__ == "__main__":
    main()
