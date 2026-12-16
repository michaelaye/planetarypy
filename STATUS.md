# PDS archive reachability

Last checked: 2026-12-16 08:51 UTC

| host | indexes | status |
| --- | --- | --- |
| HiRISE (LPL) | 3 | up |
| PDS Geosciences (WUSTL) | 22 | **22 failing** |
| PDS Rings (SETI) | 42 | **1 failing** |
| LROC (ASU) | 1 | up |
| PDS Imaging (JPL) | 8 | **8 failing** |
| SBN (PSI) | 1 | up |

## Failing indexes

| index key | status | url |
| --- | --- | --- |
| `cassini.vims.occ_profile_index` | **503** | https://pds-rings.seti.org/holdings/metadata/COVIMS_8xxx/COVIMS_8001/COVIMS_8001_profile_index.lbl |
| `lro.diviner.edr1` | **ConnectTimeout** | https://pds-geosciences.wustl.edu/lro/lro-l-dlre-2-edr-v1/lrodlr_0001/index/index.lbl |
| `lro.diviner.edr2` | **ConnectTimeout** | https://pds-geosciences.wustl.edu/lro/lro-l-dlre-2-edr-v1/lrodlr_0002/index/index.lbl |
| `lro.diviner.rdr1` | **ConnectTimeout** | https://pds-geosciences.wustl.edu/lro/lro-l-dlre-4-rdr-v1/lrodlr_1001/index/rdrindex.lbl |
| `lro.diviner.rdr2` | **ConnectTimeout** | https://pds-geosciences.wustl.edu/lro/lro-l-dlre-4-rdr-v1/lrodlr_1002/index/rdrindex.lbl |
| `lro.lamp.edr` | **403** | https://planetarydata.jpl.nasa.gov/img/data/lro/lamp/edr/LROLAM_0062/INDEX/CUMINDEX.LBL |
| `lro.lamp.rdr` | **403** | https://planetarydata.jpl.nasa.gov/img/data/lro/lamp/rdr/LROLAM_1062/INDEX/CUMINDEX.LBL |
| `lro.lola.edr` | **ConnectTimeout** | http://pds-geosciences.wustl.edu/lro/lro-l-lola-2-edr-v1/lrolol_0xxx/index/edrindex.lbl |
| `lro.lola.rdr` | **ConnectTimeout** | http://pds-geosciences.wustl.edu/lro/lro-l-lola-3-rdr-v1/lrolol_1xxx/index/rdrindex.lbl |
| `mer_opportunity.pancam.rdr` | **ConnectTimeout** | https://pds-geosciences.wustl.edu/mer/mer1-m-pancam-3-radcal-sci-v2/mer1pc_1002/index/index.lbl |
| `mer_spirit.pancam.rdr` | **ConnectTimeout** | https://pds-geosciences.wustl.edu/mer/mer2-m-pancam-3-radcal-sci-v2/mer2pc_1002/index/index.lbl |
| `messenger.mdis.cdr` | **403** | https://planetarydata.jpl.nasa.gov/img/data/messenger/MSGRMDS_2001/INDEX/CUMINDEX.LBL |
| `messenger.mdis.edr` | **403** | https://planetarydata.jpl.nasa.gov/img/data/messenger/MSGRMDS_1001/INDEX/CUMINDEX.LBL |
| `mgs.moc.edr` | **403** | https://planetarydata.jpl.nasa.gov/img/data/mgs/moc/mgsc_1578/index/cumindex.lbl |
| `mgs.moc.rdr` | **403** | https://planetarydata.jpl.nasa.gov/img/data/mgs/moc/rdr/mgscim_1578/index/cumindex.lbl |
| `mro.crism.mtrdr` | **ConnectTimeout** | https://pds-geosciences.wustl.edu/mro/mro-m-crism-5-rdr-mptargeted-v1/mrocr_4001/index/mtrdr0705_index.lbl |
| `mro.ctx.edr` | **403** | https://planetarydata.jpl.nasa.gov/img/data/mro/ctx/mrox_5010/index/cumindex.lbl |
| `msl.apxs.edr` | **ConnectTimeout** | https://pds-geosciences.wustl.edu/msl/msl-m-apxs-2-edr-v1/mslapx_0xxx/index/index.lbl |
| `msl.apxs.rdr` | **ConnectTimeout** | https://pds-geosciences.wustl.edu/msl/msl-m-apxs-4_5-rdr-v1/mslapx_1xxx/index/index.lbl |
| `msl.ccam.edr` | **ConnectTimeout** | https://pds-geosciences.wustl.edu/msl/msl-m-chemcam-libs-2-edr-v1/mslccm_0xxx/index/index.lbl |
| `msl.ccam.libs_rdr` | **ConnectTimeout** | https://pds-geosciences.wustl.edu/msl/msl-m-chemcam-libs-4_5-rdr-v1/mslccm_1xxx/index/libsindex.lbl |
| `msl.ccam.rmi_rdr` | **ConnectTimeout** | https://pds-geosciences.wustl.edu/msl/msl-m-chemcam-libs-4_5-rdr-v1/mslccm_1xxx/index/rmiindex.lbl |
| `msl.cmn.edr` | **ConnectTimeout** | https://pds-geosciences.wustl.edu/msl/msl-m-chemin-2-edr-v1/mslcmn_0xxx/index/index.lbl |
| `msl.cmn.rdr` | **ConnectTimeout** | https://pds-geosciences.wustl.edu/msl/msl-m-chemin-4-rdr-v1/mslcmn_1xxx/index/index.lbl |
| `msl.sam.l0` | **ConnectTimeout** | https://pds-geosciences.wustl.edu/msl/msl-m-sam-2-rdr-l0-v1/mslsam_1xxx/index/l0_index.lbl |
| `msl.sam.l1a` | **ConnectTimeout** | https://pds-geosciences.wustl.edu/msl/msl-m-sam-2-rdr-l0-v1/mslsam_1xxx/index/l1a_index.lbl |
| `msl.sam.l1b` | **ConnectTimeout** | https://pds-geosciences.wustl.edu/msl/msl-m-sam-2-rdr-l0-v1/mslsam_1xxx/index/l1b_index.lbl |
| `msl.sam.l2` | **ConnectTimeout** | https://pds-geosciences.wustl.edu/msl/msl-m-sam-2-rdr-l0-v1/mslsam_1xxx/index/l2_index.lbl |
| `phoenix.meca.edr` | **ConnectTimeout** | https://pds-geosciences.wustl.edu/phx/phx-m-meca-2-niedr-v1/phxmec_0xxx/index/index.lbl |
| `phoenix.meca.rdr` | **ConnectTimeout** | https://pds-geosciences.wustl.edu/phx/phx-m-meca-4-nirdr-v1/phxmec_1xxx/index/index.lbl |
| `viking.vis.edr` | **403** | https://planetarydata.jpl.nasa.gov/img/data/viking/viking_orbiter/vo_1064/index/cumindex.lbl |

46/77 index URLs reachable across 6 hosts.
