#!/usr/bin/env python3
"""Inspect SHD3 shard files.

SHD3 supports both scalar columns and list / array columns (`list_int64`,
`list_float32`, `list_string`, ...) plus an `unknown` fallback for
forward-compatible types.
"""
import sys
import struct
import json


def dump_shard(filepath):
    try:
        with open(filepath, 'rb') as f:
            magic = f.read(4)
            if magic == b'SHD3':
                kind = 'SHD3'
            else:
                print(f"Error: {filepath} is not a SHD3 file (found {magic!r})")
                sys.exit(1)

            json_len_bytes = f.read(4)
            json_len = struct.unpack('<I', json_len_bytes)[0]

            json_bytes = f.read(json_len)
            schema = json.loads(json_bytes.decode('utf-8'))

            print("=" * 60)
            print(f" {kind} File Details: {filepath}")
            print("=" * 60)
            print(f"Epoch Count  : {schema['epoch_count']}")
            print(f"Entity Count : {schema['entity_count']}")
            print(f"Total Rows   : {schema['epoch_count'] * schema['entity_count']}")
            print(f"Column Count : {len(schema['columns'])}")
            if schema.get('bloom_filter'):
                print(f"Bloom Filter : yes  (fp_rate={schema.get('bloom_fp_rate')})")
            print("-" * 60)

            print(f"{'IDX':<4} | {'NAME':<32} | {'TYPE':<18} | {'NULL':<5} | {'COMP':<10} | {'RAW':<10}")
            print("-" * 96)

            for i, col in enumerate(schema['columns']):
                marker = ''
                if col['data_type'].startswith('list_'):
                    marker = '  [list]'
                elif col['data_type'] == 'unknown':
                    marker = '  [unknown — forward-compat]'
                print(
                    f"{i:<4} | {col['name']:<32} | {col['data_type']:<18} | "
                    f"{str(col['nullable']):<5} | {col['compressed_len']:<10} | "
                    f"{col['decompressed_len']:<10}{marker}"
                )

            print("=" * 60)

    except Exception as e:
        print(f"Failed to dump shard file: {e}")
        sys.exit(1)


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python dump_shd3.py <path_to_shard>")
        sys.exit(1)
    dump_shard(sys.argv[1])
