from __future__ import annotations

from metasmith.models.workflow import Case

import pytest

from metasmith.models.solver import Transform
from metasmith.models.workflow import WorkflowPlan



def test_e1_empty_input_plan_hint(tmp_path):
    target = Transform()
    target.AddRequirement(properties={"assembly"})
    with pytest.raises(AssertionError, match="nothing given"):
        WorkflowPlan.Generate(
            cases=Case.ByShape([], target=target, target_names=["assembly"]),
            transforms=[],
        )
