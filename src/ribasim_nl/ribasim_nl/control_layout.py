"""Shared DiscreteControl layouts used by full-control setup and level syncs."""

DEFAULT_CONTROL_THRESHOLD_OFFSET = 0.02
DEFAULT_LEVEL_THRESHOLD_RANGE = 0.05
DEFAULT_FLOW_RATE_THRESHOLD_FRACTION = 0.1
DEFAULT_FLOW_RATE_THRESHOLD_MARGIN = 0.001
# Pumps stop pumping into a Basin whose level exceeds its target level by this offset (maalstop).
# It must be well above the hysteresis band, so it only acts when a Basin cannot drain its inflow.
MAALSTOP_LEVEL_OFFSET = 0.2
assert MAALSTOP_LEVEL_OFFSET > 2 * DEFAULT_LEVEL_THRESHOLD_RANGE
ControlLayout = tuple[dict[int, int], dict[int, int], set[tuple[str, str]]]

SINGLE_BASIN_LOGIC = (("F", "aanvoer"), ("T", "afvoer"))
# The truth states of a flow_control node are those of three conditions: the level upstream is above its target level,
# the level upstream is high, and the level downstream is below its target level. A high level upstream is drained
# whatever the level downstream. With the default band condition 2 is only true with condition 1. In the seasons the
# band of condition 1 follows the bounds of the target level, see `ribasim_nl.seasonal_levels`, which can reach above
# condition 2. A level within these bounds is not drained, else the node switches with the band of condition 2.
FLOW_CONTROL_LOGIC = (
    ("FFF", "aanvoer"),
    ("FFT", "aanvoer"),
    ("FTF", "aanvoer"),
    ("FTT", "aanvoer"),
    ("TFF", "afvoer"),
    ("TFT", "aanvoer"),
    ("TTF", "afvoer"),
    ("TTT", "afvoer"),
)
FLOW_DEMAND_LOGIC = (
    ("FF", "afvoer"),
    ("FT", "aanvoer"),
    ("TF", "afvoer"),
    ("TT", "afvoer"),
)


def level_threshold_pair(
    threshold_high: float,
    threshold_low: float | None = None,
    threshold_range: float = DEFAULT_LEVEL_THRESHOLD_RANGE,
) -> tuple[float, float]:
    """Return low and high thresholds, preserving an explicitly provided pair."""
    threshold_high = float(threshold_high)
    if threshold_low is not None:
        threshold_low = float(threshold_low)
        if threshold_low > threshold_high:
            raise ValueError("threshold_low must not exceed threshold_high")
        return threshold_low, threshold_high
    if threshold_range < 0:
        raise ValueError("threshold_range must be non-negative")
    half_range = float(threshold_range) / 2
    return threshold_high - half_range, threshold_high + half_range


def flow_rate_threshold_pair(
    threshold: float,
    threshold_fraction: float = DEFAULT_FLOW_RATE_THRESHOLD_FRACTION,
    minimum_margin: float = DEFAULT_FLOW_RATE_THRESHOLD_MARGIN,
) -> tuple[float, float]:
    """Return thresholds using the larger of a relative or absolute margin."""
    threshold = float(threshold)
    if threshold_fraction < 0 or minimum_margin < 0:
        raise ValueError("Flow-rate threshold margins must be non-negative")
    margin = max(abs(threshold) * float(threshold_fraction), float(minimum_margin))
    return threshold - margin, threshold + margin


def control_layout_key(function: str, flow_demand_controlled: bool = False, control_name: str | None = None) -> str:
    """Return the control layout that should be used for a controlled node."""
    if flow_demand_controlled:
        return "flow_demand"

    if control_name is not None and ":" in control_name:
        control_name_function = control_name.split(":", 1)[0].strip().lower()
        if control_name_function in {"inlaat", "uitlaat", "doorlaat"}:
            return control_name_function

    return str(function).lower()


def control_logic(layout_key: str) -> tuple[tuple[str, str], ...]:
    """Return the truth-state to control-state mapping for a control.py layout."""
    if layout_key in {"inlaat", "uitlaat"}:
        return SINGLE_BASIN_LOGIC
    if layout_key == "doorlaat":
        return FLOW_CONTROL_LOGIC
    if layout_key == "flow_demand":
        return FLOW_DEMAND_LOGIC
    return ()


def flow_control_threshold_ranges(level_difference_threshold: float) -> list[float]:
    """Return the band of each condition of a flow_control node, in the order of `control_condition_thresholds`.

    The band of the low level downstream is the ramp of `max_downstream_level`, the others have the default band.
    """
    assert 0 < level_difference_threshold < DEFAULT_LEVEL_THRESHOLD_RANGE
    return [DEFAULT_LEVEL_THRESHOLD_RANGE, DEFAULT_LEVEL_THRESHOLD_RANGE, float(level_difference_threshold)]


def control_layouts() -> dict[str, ControlLayout]:
    """Return expected variable, condition and logic counts per control.py layout."""
    single_basin_logic = set(SINGLE_BASIN_LOGIC)
    return {
        "inlaat": ({1: 1}, {1: 1}, single_basin_logic),
        "uitlaat": ({1: 1}, {1: 1}, single_basin_logic),
        "doorlaat": ({1: 1, 2: 1}, {1: 2, 2: 1}, set(FLOW_CONTROL_LOGIC)),
        "flow_demand": ({1: 1, 2: 1}, {1: 1, 2: 1}, set(FLOW_DEMAND_LOGIC)),
    }


def control_condition_thresholds(
    *,
    layout_key: str,
    compound_variable_id: int,
    variable_name: str,
    level_value: float,
    weight: float,
    level_difference_threshold: float = DEFAULT_CONTROL_THRESHOLD_OFFSET,
) -> list[float]:
    """Return threshold values for a level or flow-rate update in a control.py layout."""
    layout_key = str(layout_key).lower()
    variable_name = str(variable_name).lower()
    compound_variable_id = int(compound_variable_id)
    weight = float(weight)

    if layout_key == "doorlaat":
        if compound_variable_id == 1:
            if variable_name != "level" or weight != 1.0:
                raise ValueError("Doorlaat compound_variable_id=1 moet level met weight=1 zijn volgens control.py.")
            # A high level upstream is above the ramp of the `min_upstream_level` of `afvoer`, which lets the flow
            # increase from the target level to `level_difference_threshold` above it. The drains of a Basin hold its
            # level within this ramp, so the band of the high level lies wholly above it, to turn false again, see #1187
            high_level = float(level_value) + float(level_difference_threshold) + DEFAULT_LEVEL_THRESHOLD_RANGE / 2
            return [float(level_value), high_level]
        if compound_variable_id == 2:
            if variable_name != "level" or weight != -1.0:
                raise ValueError("Doorlaat compound_variable_id=2 moet level met weight=-1 zijn volgens control.py.")
            # A low level downstream is below the ramp of the `max_downstream_level` of `aanvoer`, which lets the flow
            # decrease from `level_difference_threshold` below the target level to none at it. Supply holds the level
            # within this ramp, and the drains of the Basin above it, so the band of the low level is this ramp, see
            # `flow_control_threshold_ranges`. It turns false in a wet spell, and true where the supply onward, which
            # stops 4 cm below the target level, draws the level down, see #1187
            low_level = float(level_value) - float(level_difference_threshold) / 2
            return [-low_level]

    if layout_key in {"inlaat", "uitlaat"} and compound_variable_id == 1:
        if variable_name != "level" or weight != 1.0:
            raise ValueError(f"{layout_key.capitalize()} compound_variable_id=1 moet level met weight=1 zijn.")
        return [float(level_value)]

    if layout_key == "flow_demand":
        if compound_variable_id == 1:
            if variable_name != "level" or weight != 1.0:
                raise ValueError("FlowDemand compound_variable_id=1 moet level met weight=1 zijn volgens control.py.")
            return [float(level_value)]
        if compound_variable_id == 2:
            if variable_name != "flow_rate" or weight != -1.0:
                raise ValueError(
                    "FlowDemand compound_variable_id=2 moet flow_rate met weight=-1 zijn volgens control.py."
                )
            return [-float(level_value)]

    return [float(level_value) * weight]
