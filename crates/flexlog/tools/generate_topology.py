import argparse
import json
import os
import yaml
from pathlib import Path

from collections import defaultdict

def generate_realistic_topology(source_dir: str, output_file: str):
    unique_hosts = set()
    
    # Iterate all json chunks
    source_path = Path(source_dir)
    for json_file in source_path.rglob("*.json"):
        with open(json_file, 'r') as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    record = json.loads(line)
                    host = record.get("host")
                    if host and host not in ("unknown", "unknown-agent"):
                        unique_hosts.add(host)
                except json.JSONDecodeError:
                    pass
                    
    print(f"Found {len(unique_hosts)} unique hosts in {source_dir}")
    
    regions = defaultdict(list)
    for host in unique_hosts:
        parts = host.split('.')
        if len(parts) > 1:
            region = parts[1]
            regions[region].append(host)
        else:
            regions["unknown"].append(host)
            
    nodes = {}
    
    # 1. Create spine, egress, ingress per region
    for region in regions:
        nodes[f"spine-{region}"] = {
            "type": "Network", "layer": "DataPlane", "zone": region,
            "neighbors": []
        }
        nodes[f"egress-{region}"] = {
            "type": "Network", "layer": "DataPlane", "zone": region,
            "neighbors": []
        }
        nodes[f"ingress-{region}"] = {
            "type": "Network", "layer": "DataPlane", "zone": region,
            "neighbors": []
        }
    
    # 2. Build local connectivity
    for region, rh in regions.items():
        spine = f"spine-{region}"
        egress = f"egress-{region}"
        ingress = f"ingress-{region}"
        
        # hosts <-> spine
        for host in rh:
            nodes[host] = {
                "type": "Network", "layer": "DataPlane", "zone": region,
                "neighbors": [spine]
            }
            nodes[spine]["neighbors"].append(host)
            
        # spine <-> egress
        nodes[spine]["neighbors"].append(egress)
        nodes[egress]["neighbors"].append(spine)
        
        # spine <-> ingress
        nodes[spine]["neighbors"].append(ingress)
        nodes[ingress]["neighbors"].append(spine)
        
    # 3. Build cross-region (egress-A -> ingress-B)
    for r1 in regions:
        for r2 in regions:
            if r1 != r2:
                nodes[f"egress-{r1}"]["neighbors"].append(f"ingress-{r2}")
                nodes[f"ingress-{r2}"]["neighbors"].append(f"egress-{r1}")
                
    doc = {"nodes": nodes}
    
    with open(output_file, 'w') as f:
        yaml.dump(doc, f, default_flow_style=False, sort_keys=False)
        
    print(f"Topology saved to {output_file}")
    print(f"Run RCA backfill with: --topology file://{os.path.abspath(output_file)}")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate a Realistic Multi-Region Topology for RCA Backfill")
    parser.add_argument("--source", required=True, help="Directory containing extracted .json logs")
    parser.add_argument("--output", required=True, help="Path to write topology.yaml")
    
    args = parser.parse_args()
    generate_realistic_topology(args.source, args.output)
