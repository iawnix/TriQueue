use crate::model::{NodeInfo, Task, TaskId};

pub(super) fn node_supports_owner(node: &NodeInfo, owner: Option<&str>) -> bool {
    let Some(owner) = owner else {
        return true;
    };
    let has_user_policy = node.capabilities.iter().any(|cap| {
        cap.starts_with("task_user:")
            || cap.starts_with("allow_user:")
            || cap.starts_with("allow_group:")
            || cap.starts_with("allow_group_resolved:")
    });
    if !has_user_policy {
        return true;
    }
    let task_user_cap = format!("task_user:{owner}");
    let allow_user_cap = format!("allow_user:{owner}");
    if node
        .capabilities
        .iter()
        .any(|cap| cap == &task_user_cap || cap == &allow_user_cap)
    {
        return true;
    }
    // If the node advertised `allow_group:<name>` without `allow_group_resolved:<name>`,
    // group membership could not be pre-resolved (e.g. external LDAP/NSS), so fall back
    // to node-side verification. When `allow_group_resolved:<name>` is present, the
    // expanded `allow_user:*` list is authoritative.
    node.capabilities.iter().any(|cap| {
        if let Some(group) = cap.strip_prefix("allow_group:") {
            let resolved_marker = format!("allow_group_resolved:{group}");
            !node.capabilities.iter().any(|c| c == &resolved_marker)
        } else {
            false
        }
    })
}

/// One reservation snapshot powers both admission and node display.
#[derive(Default)]
pub(super) struct NodeAllocation {
    pub(super) cpus: std::collections::BTreeSet<u32>,
    pub(super) gpus: std::collections::BTreeSet<u32>,
    pub(super) memory: u64,
    pub(super) tasks: Vec<TaskId>,
}

impl NodeAllocation {
    pub(super) fn from_tasks(tasks: &[Task], node_name: &str) -> Self {
        let mut result = Self::default();
        for task in tasks
            .iter()
            .filter(|task| task.node.as_deref() == Some(node_name) && task.reserves_resources())
        {
            if let Some(cpus) = task.assigned_cpus.as_deref()
                && let Ok(parsed) = crate::resources::parse_set(cpus)
            {
                result.cpus.extend(parsed);
            }
            if let Some(gpus) = task.assigned_gpus.as_deref()
                && let Ok(parsed) = crate::resources::parse_set(gpus)
            {
                result.gpus.extend(parsed);
            }
            result.memory = result.memory.saturating_add(task.spec.requested_mem_bytes);
            result.tasks.push(task.id);
        }
        result
    }
}

pub(super) fn first_free_range(
    total: u32,
    requested: u32,
    occupied: &std::collections::BTreeSet<u32>,
) -> Option<String> {
    if requested == 0 {
        return Some(String::new());
    }
    let last_start = total.checked_sub(requested)?;
    for start in 0..=last_start {
        let end = start + requested - 1;
        if (start..=end).all(|index| !occupied.contains(&index)) {
            return Some(format!("{start}-{end}"));
        }
    }
    let free: Vec<_> = (0..total)
        .filter(|index| !occupied.contains(index))
        .take(requested as usize)
        .map(|index| index.to_string())
        .collect();
    (free.len() == requested as usize).then(|| free.join(","))
}

/// Scheduling knobs read from the server environment.
#[derive(Debug, Clone)]
pub struct SchedulerPolicy {
    /// `TRI_USER_MAX_CPUS`: CPUs one user may hold at once (unset = unlimited).
    pub user_max_cpus: Option<u32>,
    /// `TRI_USER_MAX_GPUS`: GPUs one user may hold at once (unset = unlimited).
    pub user_max_gpus: Option<u32>,
    /// `TRI_RESERVE_AFTER_SECONDS`: after this wait, the oldest ready task stops smaller
    /// tasks from backfilling the nodes it fits on (0 disables; default 600).
    pub reserve_after_seconds: Option<u64>,
}

impl Default for SchedulerPolicy {
    fn default() -> Self {
        Self {
            user_max_cpus: None,
            user_max_gpus: None,
            reserve_after_seconds: Some(600),
        }
    }
}

impl SchedulerPolicy {
    pub fn from_env() -> anyhow::Result<Self> {
        fn read<T: std::str::FromStr>(name: &str) -> anyhow::Result<Option<T>> {
            match std::env::var(name) {
                Ok(raw) if !raw.trim().is_empty() => raw
                    .trim()
                    .parse()
                    .map(Some)
                    .map_err(|_| anyhow::anyhow!("{name} must be a non-negative integer")),
                _ => Ok(None),
            }
        }
        let defaults = Self::default();
        let positive = |v: Option<u32>| v.filter(|v| *v > 0);
        Ok(Self {
            user_max_cpus: positive(read("TRI_USER_MAX_CPUS")?),
            user_max_gpus: positive(read("TRI_USER_MAX_GPUS")?),
            reserve_after_seconds: match read::<u64>("TRI_RESERVE_AFTER_SECONDS")? {
                Some(0) => None,
                Some(seconds) => Some(seconds),
                None => defaults.reserve_after_seconds,
            },
        })
    }
}

/// Resources currently reserved by each owner across the cluster.
#[derive(Default)]
pub(super) struct OwnerUsage {
    by_owner: std::collections::HashMap<Option<String>, (u32, u32)>,
}

impl OwnerUsage {
    pub(super) fn from_tasks(tasks: &[Task]) -> Self {
        let mut usage = Self::default();
        for task in tasks.iter().filter(|task| task.reserves_resources()) {
            let entry = usage.by_owner.entry(task.owner.clone()).or_default();
            entry.0 = entry.0.saturating_add(task.spec.requested_cpu);
            entry.1 = entry.1.saturating_add(task.spec.requested_gpus);
        }
        usage
    }

    fn get(&self, owner: Option<&str>) -> (u32, u32) {
        self.by_owner
            .get(&owner.map(str::to_owned))
            .copied()
            .unwrap_or_default()
    }

    /// Sort key: on GPU nodes owners holding fewer GPUs then fewer CPUs go first;
    /// on CPU-only nodes owners holding fewer CPUs go first.
    pub(super) fn rank_for_node(&self, owner: Option<&str>, gpu_node: bool) -> (u32, u32) {
        let (cpus, gpus) = self.get(owner);
        if gpu_node { (gpus, cpus) } else { (cpus, gpus) }
    }

    pub(super) fn within_caps(&self, policy: &SchedulerPolicy, task: &Task) -> bool {
        let (cpus, gpus) = self.get(task.owner.as_deref());
        policy
            .user_max_cpus
            .is_none_or(|max| cpus.saturating_add(task.spec.requested_cpu) <= max)
            && policy
                .user_max_gpus
                .is_none_or(|max| gpus.saturating_add(task.spec.requested_gpus) <= max)
    }
}

/// A task that can never fit this node must not reserve it or be considered here.
pub(super) fn fits_node_total(node: &NodeInfo, task: &Task) -> bool {
    task.spec.requested_cpu <= node.cpu_total
        && task.spec.requested_mem_bytes <= node.memory_bytes
        && task.spec.requested_gpus <= node.gpu_total
}

/// Deterministically select a single online, non-quarantined target node to drain for
/// a starving task so one waiting task does not stall backfilling across the whole cluster.
pub(super) fn reservation_target_node<'a>(
    task: &Task,
    online_nodes: &'a [NodeInfo],
    active_tasks: &[Task],
) -> Option<&'a str> {
    let mut best: Option<((u8, u32, &str), &'a str)> = None;
    for candidate in online_nodes {
        if let Some(requested) = task.spec.requested_node.as_deref()
            && requested != candidate.name
        {
            continue;
        }
        if !node_supports_owner(candidate, task.owner.as_deref()) {
            continue;
        }
        if !fits_node_total(candidate, task) {
            continue;
        }
        if active_tasks
            .iter()
            .any(|t| t.node.as_deref() == Some(candidate.name.as_str()) && t.recovery_pending)
        {
            continue;
        }
        let alloc = NodeAllocation::from_tasks(active_tasks, &candidate.name);
        let free_cpus = candidate.cpu_total.saturating_sub(alloc.cpus.len() as u32);
        let cpu_deficit = task.spec.requested_cpu.saturating_sub(free_cpus);
        // Prefer CPU-only nodes for CPU-only jobs so they don't drain GPU nodes unnecessarily.
        let gpu_penalty = u8::from(task.spec.requested_gpus == 0 && candidate.gpu_total > 0);
        let key = (gpu_penalty, cpu_deficit, candidate.name.as_str());
        if best.is_none_or(|(best_key, _)| key < best_key) {
            best = Some((key, candidate.name.as_str()));
        }
    }
    best.map(|(_, name)| name)
}
