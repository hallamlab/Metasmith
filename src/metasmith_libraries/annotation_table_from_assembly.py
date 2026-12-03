#!/usr/bin/env python3
import sys

import _authoring as A
from metasmith.python_api import DEFERRED, Spec, Template

NAME = "annotation_table_from_assembly"
DESCRIPTION = """
Run every annotation lane against an existing assembly and collect their calls into one
long annotation::annotation_table, one row per lane, ORF or contig feature, and term. Also
cuts the GPR evidence table over every reaction-mapping lane from it
(annotation::gpr_table_all). The PSORTm lane's contig taxonomy is LCA* from the UniRef50
ORF LCAs and the rRNA calls, without Metabuli.

Every lane includes MetaCyc, which is licensed: give the Pathway Tools installer
(licensed::pathway_tools_package), from which the MetaCyc 27.0 references are built.
"""


LANES = ("kofam", "clean", "uniref50", "uniref90", "swissprot", "metacyc", "pbert", "deepec",
         "eggnog", "interproscan_pfam", "interproscan_families", "interproscan_motifs",
         "interproscan_structure", "interproscan_panther", "mobileog", "megares", "bacmet",
         "vfdb", "bigg", "dbcan", "merops", "vogdb", "refseq_viral", "rgi", "amrfinderplus",
         "pathofact_hmm", "pathofact_ml", "deeparg", "psortm", "bakta_nc", "antismash")


def build_template(rebuild: bool = False) -> Template:
    def inputs(lib):
        lib.AddTypeLibrary(A.TYPES / "sequences.yml")
        lib.AddTypeLibrary(A.TYPES / "ref.yml")
        lib.AddTypeLibrary(A.TYPES / "annotation.yml")
        lib.AddTypeLibrary(A.TYPES / "licensed.yml")
        lib.AddItem(DEFERRED, "sequences::assembly")
        # Consumed and produced by nothing, so they have to be given.
        lib.AddItem(DEFERRED, "ref::mnxr_lookup")
        lib.AddItem(DEFERRED, "ref::label_transfer_landmarks")
        lib.AddItem(DEFERRED, "ref::lane_calibration")
        lib.AddValue("eggnog_source.marker", "trigger", "annotation::eggnog_source")
        lib.AddItem(DEFERRED, "licensed::pathway_tools_package")

    return Template(
        name=NAME, description=DESCRIPTION.strip(),
        cases=[Spec(
            input_library=A.deferred_inputs(NAME, inputs, rebuild=rebuild),
            sample_type=None,
            # The psortm lane reads either LCA* form; naming the one without Metabuli spares
            # its 192 GB database.
            target_types=["taxonomy::contig_lcastar_no_metabuli",
                          {"type": "annotation::annotation_table", "parents": [0],
                           "set": {"type": "annotation::annotation_lane_table",
                                   "members": [f"annotation::{lane}_lane_table" for lane in LANES]}},
                          "annotation::gpr_table_all"],
        )],
        transform_libraries=A.transforms(
            "metagenomics", "logistics", "functionalAnnotation", "fabfos"),
        resource_libraries=[A.envs(), A.MLIB / "resources" / "lib"],
    )


if __name__ == "__main__":
    A.cli(sys.modules[__name__])
