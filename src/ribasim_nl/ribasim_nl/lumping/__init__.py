"""Lump a detailed HyDAMO or D-HYDRO network into a Ribasim model.

This makes the input models `<authority>_2024_6_3` of the 11 gravity controlled water authorities, which their
`01_fix_model.py` scripts start from. It is a port of the HyDAMO and D-HYDRO parts of `ribasim_lumping` by Sweco
(Harm Nomden and Tessa Andringa), the version of July 2024 that made these models. The port keeps the order of the
operations, emulating the library versions of then, see `docs/dev/reproducing-models.qmd`, which reproduced the node and
link IDs of 2024. The input models now number their nodes in the order of their keys instead, see
`ribasim_nl.reset_index.number_by_key`.

1. `ribasim_nl.lumping.hydamo.apply_hydamo_changes` applies the manual changes to the HyDAMO data.
2. `ribasim_nl.lumping.hydamo.read_hydamo_network` or `ribasim_nl.lumping.dhydro.read_dhydro_network` reads the network.
3. `ribasim_nl.lumping.network.lump_network` splits it at the split nodes into basins.
4. `ribasim_nl.lumping.model.lumped_model` converts the lumped network into a Ribasim model, giving every area to a
   basin.

The HyDAMO data of 2023 and 2024 was prepared by hand and with scripts of then. `ribasim_nl.lumping.gkw_hydamo` prepares
that of the national GKW-HyDAMO package instead, see `docs/dev/gkw-hydamo.qmd`.
"""
