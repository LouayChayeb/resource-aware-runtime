//! Running jobs as separate processes, with limits the kernel enforces:
//! rlimits and a wall-clock timeout in `process`, cgroups in `cgroup`.

pub mod cgroup;
pub mod process;
