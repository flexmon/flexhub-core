import requests
import sys

URL = "http://localhost:8090/query"

def run_query(sql, label):
    print(f"\n--- {label} ---")
    print(f"SQL: {sql}")
    payload = {"sql": sql, "format": "json"}
    
    try:
        resp = requests.post(URL, json=payload, timeout=30)
        
        if resp.status_code != 200:
            print(f"❌ Error {resp.status_code}: {resp.text}")
            return None
            
        data = resp.json()
        print(f"✅ Success! (Rows Returned: {data.get('row_count', 0)}, Scanned: {data.get('rows_scanned', 0)})")
        return data
    except Exception as e:
        print(f"❌ Request failed: {e}")
        return None

def verify_table(table_name, expected_fields):
    print(f"\n=========================================")
    print(f" Verifying Table: {table_name}")
    print(f"=========================================")

    # 1. Fetch schema via information_schema
    res = run_query(f"SELECT column_name, data_type FROM information_schema.columns WHERE table_name = '{table_name}'", f"Detecting Schema for {table_name}")
    if not res or not res.get("rows"):
        print(f"❌ {table_name}: Failed to fetch schema from information_schema.")
        return False
        
    print(f"\n  [Schema Found]")
    found_cols = {row[0]: row[1] for row in res["rows"]}
    
    for name, typ in found_cols.items():
        print(f"    - {name}: {typ}")
        
    # 2. Verify expected fields exist
    has_error = False
    for req_field in expected_fields:
        if req_field not in found_cols:
            print(f"❌ {table_name} missing expected field: {req_field}")
            has_error = True
            
    # Always check for time metadata fields!
    for time_field in ["_epoch", "_epoch_start", "_epoch_end"]:
        if time_field not in found_cols:
            print(f"❌ {table_name} missing critical time metadata field: {time_field}")
            has_error = True
            
    if has_error:
        return False

    # 3. Verify querying by _epoch works (time navigation)
    # Grab the max epoch from the dataset
    agg_res = run_query(f"SELECT min(_epoch) as p_min, max(_epoch) as p_max FROM {table_name}", f"Checking Epoch Bounds for {table_name}")
    if agg_res and agg_res.get("data"):
        row = agg_res["data"]["p_min"][0]
        max_epoch = agg_res["data"]["p_max"][0]
        min_epoch = agg_res["data"]["p_min"][0]
        
        print(f"  [Epoch Bounds] Min: {min_epoch}, Max: {max_epoch}")
        
        # Test navigation: Query specifically for max_epoch
        nav_res = run_query(f"SELECT count(*) as c FROM {table_name} WHERE _epoch = {max_epoch}", f"Time Navigation Test (epoch={max_epoch})")
        if nav_res and nav_res.get("data"):
            count = nav_res["data"]["c"][0]
            print(f"  ✅ Successfully navigated to epoch {max_epoch} (Active instances: {count})")
        else:
            print("❌ Failed epoch navigation.")
            return False
            
    return True

def main():
    print("Testing Mobility-Sim Data in Isolation against Local FlexDB...")

    success = True
    
    # 1. GFB: aircraft_tracks
    # Expected: dict strings + spatial (longitude, latitude, altitude)
    success &= verify_table("aircraft_tracks", ["airline", "tail_number", "longitude", "latitude"])
    
    # 2. H3F: demand_metrics
    # Expected: H3 index strings + metrics + time bounds
    success &= verify_table("demand_metrics", ["h3_cell_id", "region_name", "demand_mbps", "sinr"])
    
    # 3. MFB: airline_revenue
    # Expected: entity + monetary metrics + time bounds
    success &= verify_table("airline_revenue", ["airline", "tail_id", "revenue_usd"])

    if success:
        print("\n\n🎉 ALL FORMATS COMPILED AND QUERIED SUCCESSFULLY!")
        sys.exit(0)
    else:
        print("\n\n💥 ONE OR MORE TESTS FAILED!")
        sys.exit(1)

if __name__ == "__main__":
    main()
