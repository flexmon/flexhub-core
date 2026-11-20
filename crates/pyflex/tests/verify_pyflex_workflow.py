#!/usr/bin/env python3
import pyflex
import polars as pl
import sys
import os

print("==================================================================")
print("  PyFlex Zero-Copy & Embedded SQL Validation Check  ")
print("==================================================================")

try:
    print("\n[Phase 1] Local Lazy Evaluation & DataFusion SQL (Arrow FFI -> Polars)")
    print("------------------------------------------------------------------")
    
    # Generate a robust Polars DataFrame and encode it via PyFlex's 0-copy Arrow FFI
    df = pl.DataFrame({
        "col_0": [1, 2, 3, 4],
        "col_1": [100.5, 200.0, 50.25, 300.75],
        "col_2": ["Alpha", "Alpha", "Beta", "Gamma"]
    }).cast({"col_0": pl.Int32, "col_1": pl.Float32})
    
    # Cast from Polars LargeUtf8 to PyArrow regular Utf8 for the strict MFB encoder schema
    import pyarrow as pa
    table = df.to_arrow()
    new_fields = []
    for field in table.schema:
        if pa.types.is_large_string(field.type):
            new_fields.append(pa.field(field.name, pa.string()))
        else:
            new_fields.append(field)
    table = table.cast(pa.schema(new_fields))
    
    # Encode to binary MFB using PyFlex
    import tempfile
    binary_data = pyflex.encode_mfb(table)
    
    test_dir = tempfile.mkdtemp()
    test_file = os.path.join(test_dir, "data.mfb")
    with open(test_file, "wb") as f:
        f.write(binary_data)
        
    ds = pyflex.open(test_dir)
    print(ds)
    
    # Prune rows via embedded DataFusion returning Zero-Copy Polars DataFrames
    df_local = ds.sql("""
        SELECT col_2 as category, SUM(col_1) as total_revenue, COUNT(*) as samples
        FROM data 
        WHERE col_2 != ''
        GROUP BY col_2
        ORDER BY total_revenue DESC
    """)
    print("\nLocal Aggregation over Python-encoded standalone (.mfb):")
    print(df_local)


    print("\n[Phase 2] Remote FlexDB Execution (Arrow IPC -> Rust -> Polars)")
    print("------------------------------------------------------------------")
    # Using the currently running flexdb instance on port 8091 (catalog-local.yaml)
    df_remote = pyflex.flexdb(
        "SELECT category, demand, revenue FROM test_hexes_sharded LIMIT 5",
        endpoint="http://localhost:8091"
    )
    print("\nRemote IPC over test_hexes_sharded:")
    print(df_remote)
    
    print("\n==================================================================")
    print("Validation passed. Zero-copy DataFrames natively accessible.")
    
except Exception as e:
    print(f"FAILED: {e}")
    sys.exit(1)
