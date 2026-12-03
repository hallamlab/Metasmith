#!/usr/bin/env python3
# Every source is its own fetch lane, generated from the adapter package's sources.tsv
# by transforms/geoquery/_generate.py. The aggregate and the publish step take the
# lanes the target names as its set, which is every type the generator wrote:
# regenerate, then rebuild the template, when an adapter joins or leaves.
import sys

import yaml

import _authoring as A
from metasmith.python_api import DEFERRED, Spec, Template

NAME = "geoquery_from_aoi_table"
DESCRIPTION = """
Geospatial features for a table of areas of interest (KML or GeoJSON polygons)
from 73 public open-data sources: one table per source, the integrated long and
wide tables, an AOI by source coverage matrix, and every gap with its reason.
"""


def source_set() -> dict:
    types = yaml.safe_load((A.TYPES / "geoquery.yml").read_text())["types"]
    members = [f"geoquery::{n}" for n, t in types.items() if "source_table" in (t.get("extends") or [])]
    return {"type": "geoquery::source_table", "members": members}


def targets() -> list:
    return [
        "geoquery::aois",
        {"type": "geoquery::observations_long", "set": source_set()},
        "geoquery::features_wide",
        "geoquery::coverage",
        "geoquery::gaps",
        {"type": "geoquery::dataset", "set": source_set()},  # its own copy, or the spec writes a YAML alias
    ]


def build_template(rebuild: bool = False) -> Template:
    def inputs(lib):
        lib.AddTypeLibrary(A.TYPES / "geoquery.yml")
        lib.AddItem(DEFERRED, "geoquery::aoi_table")

    return Template(
        name=NAME, description=DESCRIPTION.strip(),
        cases=[Spec(
            input_library=A.deferred_inputs(NAME, inputs, rebuild=rebuild),
            sample_type="geoquery::aoi_table",
            target_types=targets(),
        )],
        transform_libraries=A.transforms("geoquery"),
        resource_libraries=[A.envs()],
    )


if __name__ == "__main__":
    A.cli(sys.modules[__name__])
