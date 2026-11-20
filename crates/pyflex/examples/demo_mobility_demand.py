#!/usr/bin/env python3
"""
PyFlex Out-of-the-box Demo: Mobility Demand Sim
Demonstrates:
 - Time-based queries and _epoch virtual columns
 - Embedded DataFusion SQL aggregations via zero-copy Arrow IPC
 - Polars-native GroupBy and Transformations
 - Encoding the final transformed data back into native Flex Binary Format (MFB)
"""

import pyflex
import polars as pl
import pyarrow as pa
import sys

# Connect PyFlex to the local out-of-the-box FlexDB instance exposing our catalog
pyflex.set_flexdb_endpoint("http://localhost:8091") 

def run_demo():
    print("======================================================")
    print("      PyFlex Mobility Demand Sim Demonstration        ")
    print("======================================================\n")
    
    # --- 1. Basic Query & Epoch Virtual Columns via FlexDB ---
    print("1. Fetching airline revenue streams across epochs 0 to 10...")
    try:
        # FlexDB handles the complex shard + base file dictionary assembly transparently
        # and streams the Arrow arrays directly back.
        ds = pyflex.flexdb('''
            SELECT _epoch, airline, revenue_usd
            FROM airline_revenue
            WHERE _epoch BETWEEN 0 AND 10 AND revenue_usd > 0
        ''')
    except Exception as e:
        print(f"Error querying data. Ensure FlexDB is running with mobility_sim_catalog.yaml: {e}")
        sys.exit(1)
        
    print(f"Successfully loaded {len(ds)} rows directly into Zero-Copy Polars DataFrame.")
    print(ds.head(5))
    
    # --- 2. Polars GroupBy & Transformations ---
    print("\n2. Performing Polars-native GroupBy and Transformations...")
    transformed_df = (
        ds.group_by("airline")
        .agg(
            pl.col("revenue_usd").sum().alias("total_revenue"),
            pl.col("revenue_usd").mean().alias("avg_revenue_per_epoch"),
            pl.col("_epoch").n_unique().alias("epochs_active")
        )
        .sort("total_revenue", descending=True)
    )
    
    print("\nAggregated Airline Revenue metrics (Human Readable):")
    print(transformed_df)
    
    # --- 3. Time-based Spatial Queries & Embedded SQL ---
    print("\n3. Executing spatial tracking query using FlexDB Embedded SQL...")
    # Query aircraft tracks isolating high altitudes
    tracks_df = pyflex.flexdb('''
        SELECT airline, tail_number, _entity_id, altitude, demand_mbps, _epoch_start
        FROM aircraft_tracks
        WHERE altitude > 30000 AND airline != '' AND tail_number != ''
        ORDER BY demand_mbps DESC
        LIMIT 5
    ''')
    print("\nHigh-altitude assigned aircraft with largest bandwidth demand:")
    print(tracks_df)

    # --- 4. Encoding Output Back into Flex Format (.mfb) ---
    print("\n4. Encoding transformed Polars results back into MetricFlex Binary (MFB)...")
    
    # MFB encoding enforces strict positional types (col_0, col_1, etc.)
    # We will map our aggregated dataset to the MFB schema
    # col_0 (Int32) : Usually timestamp or ID, let's use epochs_active
    # col_1 (Float32) : Metric, let's use avg_revenue_per_epoch
    # col_2 (Utf8/String) : Dictionary Entity, let's use airline
    
    export_df = transformed_df.select([
        pl.col("epochs_active").cast(pl.Int32).alias("col_0"), 
        pl.col("avg_revenue_per_epoch").cast(pl.Float32).alias("col_1"),
        pl.col("airline").alias("col_2")
    ])
    
    # Cast Polars LargeUtf8 to PyArrow Utf8 to bypass the strict MFB encoder schema validation
    table = export_df.to_arrow()
    new_fields = []
    for field in table.schema:
        if pa.types.is_large_string(field.type):
            new_fields.append(pa.field(field.name, pa.string()))
        else:
            new_fields.append(field)
    table = table.cast(pa.schema(new_fields))
    
    # Encode to binary directly in-memory via C FFI
    mfb_bytes = pyflex.encode_mfb(table)
    
    # Save to disk
    out_path = "/tmp/airline_aggregated_metrics.mfb"
    with open(out_path, "wb") as f:
        f.write(mfb_bytes)
    
    print(f"Successfully encoded {len(transformed_df)} records natively to {out_path} ({len(mfb_bytes)} bytes).")
    print("These bytes are fully portable, zero-copy native Flex Formats!")

    print("\n======================================================")
    print("                    Demo Complete                     ")
    print("======================================================")

if __name__ == "__main__":
    run_demo()
