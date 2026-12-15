import argparse
import json
from pathlib import Path

p = argparse.ArgumentParser()
p.add_argument("--aois", type=Path)
p.add_argument("--source", type=json.loads)
p.add_argument("--out", type=Path)
p.add_argument("--images", type=Path)
a = p.parse_args()
if a.images:
    a.images.mkdir()
a.out.write_text(json.dumps({"source": a.source["adapter"], "aois_bytes": len(a.aois.read_bytes())}))
