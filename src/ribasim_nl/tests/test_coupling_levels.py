from pathlib import Path

import numpy as np
import pytest
from ribasim import Node
from ribasim.nodes import pump
from ribasim_nl.coupling_levels import run_coupling_level_check
from ribasim_nl.validation import _coupled_supply_threshold_issues
from shapely.geometry import Point

from ribasim_nl import Model


def check_coupled_inlet(model: Model, tmp_path: Path) -> Model:
    """Run the coupling-level check on the inlet, with its own authority not among those it applies to."""
    # the check reads the static tables of both Outlets and Pumps
    model.pump.add(Node(5, Point(1000, -100)), [pump.Static(flow_rate=[0.0])])
    model.link.add(model.basin[3], model.pump[5])
    model.link.add(model.pump[5], model.basin[1])
    model.node.df.loc[5, "meta_waterbeheerder"] = "B"
    model.node.df["meta_code_waterbeheerder"] = model.node.df.index.astype(str)
    toml_file = tmp_path / "model.toml"
    model.write(toml_file)
    run_coupling_level_check(
        toml_file,
        upstream_supply_offset=-0.04,
        rws_profile_offset=0.1,
        apply_rws_inlet_min_upstream=True,
        apply_max_downstream_level=True,
        apply_direct_min_upstream_level=True,
        apply_authorities={"C"},
    )
    return Model.read(toml_file)


@pytest.mark.parametrize("afvoer_flow_rate", [0.0, 5.0], ids=["inlaat", "doorlaat named inlaat"])
def test_supply_stops_at_target_of_neighbour(coupled_inlet_model, tmp_path, afvoer_flow_rate):
    """An inlet into a Basin of another authority stops at its target level, also outside `apply_authorities`."""
    static = coupled_inlet_model.outlet.static.df
    static.loc[static["control_state"] == "afvoer", ["flow_rate", "max_flow_rate"]] = afvoer_flow_rate
    model = check_coupled_inlet(coupled_inlet_model, tmp_path)

    static = model.outlet.static.df.set_index("control_state")
    assert static.at["aanvoer", "max_downstream_level"] == pytest.approx(-0.61)
    # the min_upstream_level is only corrected for `apply_authorities`
    assert static.at["aanvoer", "min_upstream_level"] == pytest.approx(-0.46)
    condition = model.discrete_control.condition.df
    np.testing.assert_allclose(condition[["threshold_low", "threshold_high"]].to_numpy(), [[-0.635, -0.585]])
    assert _coupled_supply_threshold_issues(model) == []
