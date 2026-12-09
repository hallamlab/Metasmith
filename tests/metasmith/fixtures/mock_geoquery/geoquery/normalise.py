import argparse
from pathlib import Path

p = argparse.ArgumentParser()
p.add_argument("--in", dest="src", type=Path)
p.add_argument("--out", type=Path)
a = p.parse_args()
a.out.write_bytes(a.src.read_bytes())
