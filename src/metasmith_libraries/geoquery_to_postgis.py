#!/usr/bin/env python3
# geoquery_from_aoi_table, then a load of its dataset into PostGIS. The run label and
# the connection file are given beside each AOI table, so changing either plans a new
# run whose fetch lanes hit the cache. The load itself runs on every launch, and
# loading the same dataset under the same label again adds nothing.
import sys

import _authoring as A
import geoquery_from_aoi_table as base
from metasmith.python_api import DEFERRED, Spec, Template

NAME = "geoquery_to_postgis"
DESCRIPTION = """
The geoquery dataset for a table of areas of interest, loaded into a PostGIS
database under a run label: the AOI shapes, every metric value and the images
behind five of the sources, with a receipt of the row counts. Needs the geoquery tables in the database.
"""


def build_template(rebuild: bool = False) -> Template:
    def inputs(lib):
        lib.AddTypeLibrary(A.TYPES / "geoquery.yml")
        aoi = lib.AddItem(DEFERRED, "geoquery::aoi_table")
        # Parented to the AOI table, or the sample mask hides them: each table names its run.
        lib.AddItem(DEFERRED, "geoquery::postgis_connection", parents={aoi})
        lib.AddItem(DEFERRED, "geoquery::run_label", parents={aoi})

    return Template(
        name=NAME, description=DESCRIPTION.strip(),
        cases=[Spec(
            input_library=A.deferred_inputs(NAME, inputs, rebuild=rebuild),
            sample_type="geoquery::aoi_table",
            target_types=[*base.targets(), "geoquery::dataset_with_images", "geoquery::load_receipt"],
        )],
        transform_libraries=A.transforms("geoquery"),
        resource_libraries=[A.envs()],
    )


if __name__ == "__main__":
    A.cli(sys.modules[__name__])
