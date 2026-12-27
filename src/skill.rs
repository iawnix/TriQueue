use anyhow::{Context, Result, bail};
use serde::Serialize;
use std::collections::HashSet;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

pub const SKILL_NAME: &str = "triqueue";
pub const SKILL_VERSION: &str = env!("CARGO_PKG_VERSION");

struct BundledFile {
    relative_path: &'static str,
    contents: &'static str,
    executable: bool,
}

const BUNDLED_FILES: &[BundledFile] = &[
    BundledFile {
        relative_path: "SKILL.md",
        contents: include_str!("../skills/triqueue/SKILL.md"),
        executable: false,
    },
    BundledFile {
        relative_path: "references/cli-and-json.md",
        contents: include_str!("../skills/triqueue/references/cli-and-json.md"),
        executable: false,
    },
    BundledFile {
        relative_path: "references/recipes.md",
        contents: include_str!("../skills/triqueue/references/recipes.md"),
        executable: false,
    },
    BundledFile {
        relative_path: "scripts/cluster-status.sh",
        contents: include_str!("../skills/triqueue/scripts/cluster-status.sh"),
        executable: true,
    },
];

pub fn skill_markdown() -> &'static str {
    BUNDLED_FILES[0].contents
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkillTarget {
    /// Default cross-platform set: ~/.agents/skills (Codex, Pi, DeepSeek Harness)
    /// plus ~/.gemini/config/skills (Antigravity). In --project mode, installs to
    /// .agents/skills which all four platforms discover natively.
    Auto,
    /// All supported targets (shared plus platform-specific directories).
    All,
    /// Shared cross-agent standard (~/.agents/skills or .agents/skills).
    Agents,
    /// Antigravity (~/.gemini/config/skills or .agents/skills).
    Antigravity,
    /// OpenAI Codex platform-specific directory ($CODEX_HOME/skills or ~/.codex/skills).
    Codex,
    /// Pi coding agent platform-specific directory ($PI_CODING_AGENT_DIR/skills, ~/.pi/agent/skills, or .pi/skills).
    Pi,
    /// DeepSeek Harness platform-specific directory ($DSH_HOME/skills or ~/.dsh/skills).
    Dsh,
}

impl SkillTarget {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::All => "all",
            Self::Agents => "agents",
            Self::Antigravity => "antigravity",
            Self::Codex => "codex",
            Self::Pi => "pi",
            Self::Dsh => "dsh",
        }
    }

    pub fn platforms(&self, project: bool) -> Vec<&'static str> {
        if project
            && matches!(
                self,
                Self::Auto | Self::All | Self::Agents | Self::Antigravity
            )
        {
            return vec!["codex", "antigravity", "pi", "deepseek-harness"];
        }
        match self {
            Self::Auto | Self::All => vec!["codex", "antigravity", "pi", "deepseek-harness"],
            Self::Agents => vec!["codex", "pi", "deepseek-harness"],
            Self::Antigravity => vec!["antigravity"],
            Self::Codex => vec!["codex"],
            Self::Pi => vec!["pi"],
            Self::Dsh => vec!["deepseek-harness"],
        }
    }
}

impl std::str::FromStr for SkillTarget {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "auto" | "default" => Ok(Self::Auto),
            "all" => Ok(Self::All),
            "agents" | "shared" => Ok(Self::Agents),
            "antigravity" | "agy" => Ok(Self::Antigravity),
            "codex" => Ok(Self::Codex),
            "pi" => Ok(Self::Pi),
            "dsh" | "deepseek" | "deepseek-harness" => Ok(Self::Dsh),
            other => bail!(
                "invalid skill target {other:?}; expected auto, all, agents, antigravity, codex, pi, or dsh"
            ),
        }
    }
}

#[derive(Debug, Clone)]
pub struct SkillEnv {
    pub home: PathBuf,
    pub codex_home: Option<PathBuf>,
    pub pi_agent_dir: Option<PathBuf>,
    pub dsh_home: Option<PathBuf>,
}

impl SkillEnv {
    pub fn from_env() -> Result<Self> {
        let home = std::env::var_os("HOME")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .context("HOME environment variable is not set")?;
        let codex_home = std::env::var_os("CODEX_HOME")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);
        let pi_agent_dir = std::env::var_os("PI_CODING_AGENT_DIR")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);
        let dsh_home = std::env::var_os("DSH_HOME")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);
        Ok(Self {
            home,
            codex_home,
            pi_agent_dir,
            dsh_home,
        })
    }

    pub fn for_scope(scope: &SkillScope) -> Result<Self> {
        match scope {
            SkillScope::User => Self::from_env(),
            SkillScope::Project(_) => Ok(Self {
                home: PathBuf::new(),
                codex_home: None,
                pi_agent_dir: None,
                dsh_home: None,
            }),
        }
    }
}

#[derive(Debug, Clone)]
pub enum SkillScope {
    User,
    Project(PathBuf),
}

impl SkillScope {
    fn is_project(&self) -> bool {
        matches!(self, Self::Project(_))
    }
}

#[derive(Debug, Clone)]
struct ResolvedTarget {
    target: SkillTarget,
    dir: PathBuf,
    platforms: Vec<&'static str>,
}

fn expand_targets(targets: &[SkillTarget], project: bool) -> Vec<SkillTarget> {
    let input = if targets.is_empty() {
        &[SkillTarget::Auto][..]
    } else {
        targets
    };
    let mut expanded = Vec::new();
    for &target in input {
        match target {
            SkillTarget::Auto => {
                expanded.push(SkillTarget::Agents);
                if !project {
                    expanded.push(SkillTarget::Antigravity);
                }
            }
            SkillTarget::All => {
                expanded.push(SkillTarget::Agents);
                if !project {
                    expanded.push(SkillTarget::Antigravity);
                }
                expanded.push(SkillTarget::Codex);
                expanded.push(SkillTarget::Pi);
                expanded.push(SkillTarget::Dsh);
            }
            other => expanded.push(other),
        }
    }
    expanded
}

fn target_skill_dir(env: &SkillEnv, scope: &SkillScope, target: SkillTarget) -> PathBuf {
    match scope {
        SkillScope::User => match target {
            SkillTarget::Auto | SkillTarget::All | SkillTarget::Agents => {
                env.home.join(".agents").join("skills").join(SKILL_NAME)
            }
            SkillTarget::Antigravity => env
                .home
                .join(".gemini")
                .join("config")
                .join("skills")
                .join(SKILL_NAME),
            SkillTarget::Codex => env
                .codex_home
                .clone()
                .unwrap_or_else(|| env.home.join(".codex"))
                .join("skills")
                .join(SKILL_NAME),
            SkillTarget::Pi => env
                .pi_agent_dir
                .clone()
                .unwrap_or_else(|| env.home.join(".pi").join("agent"))
                .join("skills")
                .join(SKILL_NAME),
            SkillTarget::Dsh => env
                .dsh_home
                .clone()
                .unwrap_or_else(|| env.home.join(".dsh"))
                .join("skills")
                .join(SKILL_NAME),
        },
        SkillScope::Project(root) => match target {
            SkillTarget::Auto
            | SkillTarget::All
            | SkillTarget::Agents
            | SkillTarget::Antigravity => root.join(".agents").join("skills").join(SKILL_NAME),
            SkillTarget::Codex => root.join(".codex").join("skills").join(SKILL_NAME),
            SkillTarget::Pi => root.join(".pi").join("skills").join(SKILL_NAME),
            SkillTarget::Dsh => root.join(".dsh").join("skills").join(SKILL_NAME),
        },
    }
}

fn path_exists_or_symlink(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok()
}

fn resolve_targets(
    env: &SkillEnv,
    scope: &SkillScope,
    targets: &[SkillTarget],
) -> Vec<ResolvedTarget> {
    let project = scope.is_project();
    let mut seen = HashSet::new();
    let mut resolved = Vec::new();
    for target in expand_targets(targets, project) {
        let dir = target_skill_dir(env, scope, target);
        if seen.insert(dir.clone()) {
            resolved.push(ResolvedTarget {
                target,
                dir,
                platforms: target.platforms(project),
            });
        }
    }
    resolved
}

fn resolve_uninstall_targets(
    env: &SkillEnv,
    scope: &SkillScope,
    targets: &[SkillTarget],
) -> Vec<ResolvedTarget> {
    if !targets.is_empty() {
        return resolve_targets(env, scope, targets);
    }
    let project = scope.is_project();
    let mut resolved = resolve_targets(env, scope, &[SkillTarget::Auto]);
    let mut seen: HashSet<PathBuf> = resolved.iter().map(|entry| entry.dir.clone()).collect();
    for target in [SkillTarget::Codex, SkillTarget::Pi, SkillTarget::Dsh] {
        let dir = target_skill_dir(env, scope, target);
        if path_exists_or_symlink(&dir) && seen.insert(dir.clone()) {
            resolved.push(ResolvedTarget {
                target,
                dir,
                platforms: target.platforms(project),
            });
        }
    }
    resolved
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct InstallEntry {
    pub target: String,
    pub path: String,
    pub platforms: Vec<String>,
    pub state: String,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct StatusEntry {
    pub target: String,
    pub path: String,
    pub platforms: Vec<String>,
    pub state: String,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct UninstallEntry {
    pub target: String,
    pub path: String,
    pub removed: bool,
}

fn check_intermediate_subdirs_are_real_dirs(skill_dir: &Path, relative_path: &str) -> bool {
    let Some(parent) = Path::new(relative_path).parent() else {
        return true;
    };
    let mut cur = skill_dir.to_path_buf();
    for component in parent.components() {
        cur.push(component);
        match fs::symlink_metadata(&cur) {
            Ok(meta) if !meta.file_type().is_symlink() && meta.is_dir() => {}
            _ => return false,
        }
    }
    true
}

fn ensure_safe_intermediate_subdirs(skill_dir: &Path, relative_path: &str) -> Result<()> {
    let Some(parent) = Path::new(relative_path).parent() else {
        return Ok(());
    };
    let mut cur = skill_dir.to_path_buf();
    for component in parent.components() {
        cur.push(component);
        match fs::symlink_metadata(&cur) {
            Ok(meta) if meta.file_type().is_symlink() => {
                bail!(
                    "refusing to follow symlink directory {}; remove it first",
                    cur.display()
                );
            }
            Ok(meta) if !meta.is_dir() => {
                bail!("refusing to overwrite non-directory path {}", cur.display());
            }
            Ok(_) => {}
            Err(err) if err.kind() == ErrorKind::NotFound => {
                fs::create_dir(&cur)
                    .with_context(|| format!("creating directory {}", cur.display()))?;
            }
            Err(err) => {
                return Err(anyhow::Error::new(err)
                    .context(format!("inspecting directory {}", cur.display())));
            }
        }
    }
    Ok(())
}

fn bundle_state(skill_dir: &Path) -> &'static str {
    let meta = match fs::symlink_metadata(skill_dir) {
        Ok(meta) => meta,
        Err(err) if err.kind() == ErrorKind::NotFound => return "missing",
        Err(_) => return "outdated",
    };
    if meta.file_type().is_symlink() {
        return "symlink";
    }
    if !meta.is_dir() {
        return "invalid";
    }
    for file in BUNDLED_FILES {
        if !check_intermediate_subdirs_are_real_dirs(skill_dir, file.relative_path) {
            return "outdated";
        }
        let path = skill_dir.join(file.relative_path);
        let file_meta = match fs::symlink_metadata(&path) {
            Ok(meta) if meta.file_type().is_file() => meta,
            _ => return "outdated",
        };
        #[cfg(unix)]
        if file.executable {
            use std::os::unix::fs::PermissionsExt;
            if file_meta.permissions().mode() & 0o111 == 0 {
                return "outdated";
            }
        }
        match fs::read_to_string(&path) {
            Ok(existing) if existing == file.contents => {}
            _ => return "outdated",
        }
    }
    "up_to_date"
}

fn write_bundle(skill_dir: &Path) -> Result<&'static str> {
    match fs::symlink_metadata(skill_dir) {
        Ok(meta) if meta.file_type().is_symlink() => {
            bail!(
                "refusing to overwrite symlink {}; remove or uninstall it first",
                skill_dir.display()
            );
        }
        Ok(meta) if !meta.is_dir() => {
            bail!(
                "refusing to overwrite non-directory path {}",
                skill_dir.display()
            );
        }
        Ok(_) => {}
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => {
            return Err(
                anyhow::Error::new(err).context(format!("inspecting {}", skill_dir.display()))
            );
        }
    }

    let previous = bundle_state(skill_dir);
    if previous == "up_to_date" {
        return Ok("unchanged");
    }

    fs::create_dir_all(skill_dir)
        .with_context(|| format!("creating directory {}", skill_dir.display()))?;

    for file in BUNDLED_FILES {
        ensure_safe_intermediate_subdirs(skill_dir, file.relative_path)?;
        let dest = skill_dir.join(file.relative_path);
        if let Ok(meta) = fs::symlink_metadata(&dest) {
            if meta.file_type().is_symlink() {
                bail!(
                    "refusing to overwrite symlink {}; remove it first",
                    dest.display()
                );
            }
            if !meta.file_type().is_file() {
                bail!("refusing to overwrite non-file path {}", dest.display());
            }
        }
        fs::write(&dest, file.contents)
            .with_context(|| format!("writing skill file {}", dest.display()))?;
        #[cfg(unix)]
        if file.executable {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&dest, fs::Permissions::from_mode(0o755))
                .with_context(|| format!("setting executable bit on {}", dest.display()))?;
        }
    }
    Ok(match previous {
        "missing" => "installed",
        _ => "updated",
    })
}

pub fn install(
    env: &SkillEnv,
    scope: &SkillScope,
    targets: &[SkillTarget],
) -> Result<Vec<InstallEntry>> {
    let mut entries = Vec::new();
    for resolved in resolve_targets(env, scope, targets) {
        let state = write_bundle(&resolved.dir)?;
        entries.push(InstallEntry {
            target: resolved.target.as_str().to_owned(),
            path: resolved.dir.to_string_lossy().into_owned(),
            platforms: resolved.platforms.into_iter().map(str::to_owned).collect(),
            state: state.to_owned(),
        });
    }
    Ok(entries)
}

pub fn status(env: &SkillEnv, scope: &SkillScope) -> Vec<StatusEntry> {
    let project = scope.is_project();
    let canonical = if project {
        vec![SkillTarget::Agents]
    } else {
        vec![SkillTarget::Agents, SkillTarget::Antigravity]
    };
    let optional = [SkillTarget::Codex, SkillTarget::Pi, SkillTarget::Dsh];
    let mut seen = HashSet::new();
    let mut entries = Vec::new();
    for target in canonical {
        let dir = target_skill_dir(env, scope, target);
        if seen.insert(dir.clone()) {
            entries.push(StatusEntry {
                target: target.as_str().to_owned(),
                path: dir.to_string_lossy().into_owned(),
                platforms: target
                    .platforms(project)
                    .into_iter()
                    .map(str::to_owned)
                    .collect(),
                state: bundle_state(&dir).to_owned(),
            });
        }
    }
    for target in optional {
        let dir = target_skill_dir(env, scope, target);
        if path_exists_or_symlink(&dir) && seen.insert(dir.clone()) {
            entries.push(StatusEntry {
                target: target.as_str().to_owned(),
                path: dir.to_string_lossy().into_owned(),
                platforms: target
                    .platforms(project)
                    .into_iter()
                    .map(str::to_owned)
                    .collect(),
                state: bundle_state(&dir).to_owned(),
            });
        }
    }
    entries
}

pub fn uninstall(
    env: &SkillEnv,
    scope: &SkillScope,
    targets: &[SkillTarget],
) -> Result<Vec<UninstallEntry>> {
    let mut entries = Vec::new();
    for resolved in resolve_uninstall_targets(env, scope, targets) {
        let removed = match fs::symlink_metadata(&resolved.dir) {
            Err(err) if err.kind() == ErrorKind::NotFound => false,
            Err(err) => {
                return Err(anyhow::Error::new(err)
                    .context(format!("inspecting {}", resolved.dir.display())));
            }
            Ok(meta) if meta.file_type().is_symlink() => {
                fs::remove_file(&resolved.dir)
                    .with_context(|| format!("removing symlink {}", resolved.dir.display()))?;
                true
            }
            Ok(meta) if meta.is_dir() => {
                anyhow::ensure!(
                    resolved.dir.join("SKILL.md").is_file(),
                    "refusing to remove {} because it does not look like a TriQueue skill directory",
                    resolved.dir.display()
                );
                fs::remove_dir_all(&resolved.dir)
                    .with_context(|| format!("removing {}", resolved.dir.display()))?;
                true
            }
            Ok(_) => {
                bail!(
                    "refusing to remove {} because it is neither a skill directory nor a symlink",
                    resolved.dir.display()
                );
            }
        };
        entries.push(UninstallEntry {
            target: resolved.target.as_str().to_owned(),
            path: resolved.dir.to_string_lossy().into_owned(),
            removed,
        });
    }
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_env(label: &str) -> (PathBuf, SkillEnv) {
        let root = std::env::temp_dir().join(format!(
            "tri-skill-{label}-{}-{}",
            std::process::id(),
            crate::random_token_hex(4).unwrap()
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let env = SkillEnv {
            home: root.join("home"),
            codex_home: None,
            pi_agent_dir: None,
            dsh_home: None,
        };
        fs::create_dir_all(&env.home).unwrap();
        (root, env)
    }

    #[test]
    fn user_auto_install_covers_all_four_platforms_without_duplicates() {
        let (root, env) = temp_env("user-auto");
        let installed = install(&env, &SkillScope::User, &[SkillTarget::Auto]).unwrap();
        assert_eq!(installed.len(), 2);
        assert_eq!(installed[0].target, "agents");
        assert_eq!(installed[0].state, "installed");
        assert_eq!(installed[1].target, "antigravity");
        assert_eq!(installed[1].state, "installed");

        // All bundled files exist and scripts/cluster-status.sh is executable.
        let agents_dir = env.home.join(".agents/skills/triqueue");
        let agy_dir = env.home.join(".gemini/config/skills/triqueue");
        for dir in [&agents_dir, &agy_dir] {
            assert!(dir.join("SKILL.md").is_file());
            assert!(dir.join("references/cli-and-json.md").is_file());
            assert!(dir.join("references/recipes.md").is_file());
            assert!(dir.join("scripts/cluster-status.sh").is_file());
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = fs::metadata(dir.join("scripts/cluster-status.sh"))
                    .unwrap()
                    .permissions()
                    .mode();
                assert_ne!(mode & 0o111, 0, "helper script must be executable");
            }
        }

        // Re-installing reports unchanged.
        let second = install(&env, &SkillScope::User, &[]).unwrap();
        assert!(second.iter().all(|e| e.state == "unchanged"));

        // Modifying a file causes status to report outdated, then reinstall updates it.
        fs::write(agents_dir.join("SKILL.md"), "stale").unwrap();
        let st = status(&env, &SkillScope::User);
        assert_eq!(st[0].state, "outdated");
        assert_eq!(st[1].state, "up_to_date");

        let refreshed = install(&env, &SkillScope::User, &[SkillTarget::Agents]).unwrap();
        assert_eq!(refreshed[0].state, "updated");

        // Stripping the executable bit also marks the bundle outdated and reinstall repairs it.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let script = agents_dir.join("scripts/cluster-status.sh");
            fs::set_permissions(&script, fs::Permissions::from_mode(0o644)).unwrap();
            let st = status(&env, &SkillScope::User);
            assert_eq!(st[0].state, "outdated");
            let repaired = install(&env, &SkillScope::User, &[SkillTarget::Agents]).unwrap();
            assert_eq!(repaired[0].state, "updated");
            let mode = fs::metadata(&script).unwrap().permissions().mode();
            assert_ne!(mode & 0o111, 0);
        }

        // Uninstall removes cleanly and status reports missing.
        let removed = uninstall(&env, &SkillScope::User, &[SkillTarget::Auto]).unwrap();
        assert!(removed.iter().all(|e| e.removed));
        assert!(
            status(&env, &SkillScope::User)
                .iter()
                .all(|e| e.state == "missing")
        );

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn project_install_and_platform_specific_targets_work() {
        let (root, mut env) = temp_env("project-and-specific");
        let project = root.join("workspace");
        fs::create_dir_all(&project).unwrap();

        let project_env = SkillEnv::for_scope(&SkillScope::Project(project.clone())).unwrap();
        let installed = install(&project_env, &SkillScope::Project(project.clone()), &[]).unwrap();
        assert_eq!(installed.len(), 1);
        assert_eq!(
            PathBuf::from(&installed[0].path),
            project.join(".agents/skills/triqueue")
        );
        assert_eq!(
            installed[0].platforms,
            vec!["codex", "antigravity", "pi", "deepseek-harness"]
        );

        // Platform-specific user targets honor CODEX_HOME, PI_CODING_AGENT_DIR, and DSH_HOME.
        env.codex_home = Some(root.join("custom-codex"));
        env.pi_agent_dir = Some(root.join("custom-pi"));
        env.dsh_home = Some(root.join("custom-dsh"));
        let specific = install(
            &env,
            &SkillScope::User,
            &[SkillTarget::Codex, SkillTarget::Pi, SkillTarget::Dsh],
        )
        .unwrap();
        assert_eq!(specific.len(), 3);
        assert_eq!(
            PathBuf::from(&specific[0].path),
            root.join("custom-codex/skills/triqueue")
        );
        assert_eq!(
            PathBuf::from(&specific[1].path),
            root.join("custom-pi/skills/triqueue")
        );
        assert_eq!(
            PathBuf::from(&specific[2].path),
            root.join("custom-dsh/skills/triqueue")
        );

        // Status surfaces installed platform-specific dirs as well.
        let st = status(&env, &SkillScope::User);
        assert_eq!(st.len(), 5);
        assert!(
            st.iter()
                .any(|e| e.target == "codex" && e.state == "up_to_date")
        );
        assert!(
            st.iter()
                .any(|e| e.target == "pi" && e.state == "up_to_date")
        );
        assert!(
            st.iter()
                .any(|e| e.target == "dsh" && e.state == "up_to_date")
        );

        // Default uninstall (empty targets) removes detected optional platform targets as well.
        let removed = uninstall(&env, &SkillScope::User, &[]).unwrap();
        assert!(removed.iter().any(|e| e.target == "codex" && e.removed));
        assert!(removed.iter().any(|e| e.target == "pi" && e.removed));
        assert!(removed.iter().any(|e| e.target == "dsh" && e.removed));
        assert_eq!(status(&env, &SkillScope::User).len(), 2);

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn all_target_installs_and_uninstalls_every_supported_location() {
        let (root, env) = temp_env("target-all");
        let installed = install(&env, &SkillScope::User, &[SkillTarget::All]).unwrap();
        assert_eq!(installed.len(), 5);
        assert_eq!(
            installed
                .iter()
                .map(|e| e.target.as_str())
                .collect::<Vec<_>>(),
            vec!["agents", "antigravity", "codex", "pi", "dsh"]
        );

        let removed = uninstall(&env, &SkillScope::User, &[SkillTarget::All]).unwrap();
        assert_eq!(removed.len(), 5);
        assert!(removed.iter().all(|e| e.removed));

        // Project scope deduplicates agents and antigravity into .agents/skills/triqueue.
        let project = root.join("workspace");
        fs::create_dir_all(&project).unwrap();
        let proj_installed = install(
            &env,
            &SkillScope::Project(project.clone()),
            &[SkillTarget::All],
        )
        .unwrap();
        assert_eq!(proj_installed.len(), 4);
        assert_eq!(
            proj_installed
                .iter()
                .map(|e| e.target.as_str())
                .collect::<Vec<_>>(),
            vec!["agents", "codex", "pi", "dsh"]
        );

        let _ = fs::remove_dir_all(root);
    }

    #[cfg(unix)]
    #[test]
    fn symlinks_are_not_overwritten_on_install_and_only_unlinked_on_uninstall() {
        use std::os::unix::fs::symlink;

        let (root, env) = temp_env("symlinks");
        let source_repo = root.join("repo-skill");
        fs::create_dir_all(&source_repo).unwrap();
        fs::write(source_repo.join("SKILL.md"), "local-dev-copy").unwrap();

        // Valid symlink to a developer's source tree.
        let agents_link = env.home.join(".agents/skills/triqueue");
        fs::create_dir_all(agents_link.parent().unwrap()).unwrap();
        symlink(&source_repo, &agents_link).unwrap();

        // Broken symlink in Antigravity target.
        let agy_link = env.home.join(".gemini/config/skills/triqueue");
        fs::create_dir_all(agy_link.parent().unwrap()).unwrap();
        symlink(root.join("nonexistent-target"), &agy_link).unwrap();

        let st = status(&env, &SkillScope::User);
        assert_eq!(st[0].state, "symlink");
        assert_eq!(st[1].state, "symlink");

        // Install refuses to overwrite symlinks and leaves the source tree untouched.
        assert!(install(&env, &SkillScope::User, &[SkillTarget::Agents]).is_err());
        assert!(install(&env, &SkillScope::User, &[SkillTarget::Antigravity]).is_err());
        assert_eq!(
            fs::read_to_string(source_repo.join("SKILL.md")).unwrap(),
            "local-dev-copy"
        );

        // Uninstall removes only the symlinks themselves, preserving the target directory.
        let removed = uninstall(&env, &SkillScope::User, &[SkillTarget::Auto]).unwrap();
        assert!(removed.iter().all(|e| e.removed));
        assert!(fs::symlink_metadata(&agents_link).is_err());
        assert!(fs::symlink_metadata(&agy_link).is_err());
        assert_eq!(
            fs::read_to_string(source_repo.join("SKILL.md")).unwrap(),
            "local-dev-copy"
        );

        let _ = fs::remove_dir_all(root);
    }

    #[cfg(unix)]
    #[test]
    fn intermediate_symlink_subdir_is_rejected_without_writing_outside() {
        use std::os::unix::fs::symlink;

        let (root, env) = temp_env("intermediate-symlink");
        let external_dir = root.join("external-target");
        fs::create_dir_all(&external_dir).unwrap();

        let skill_dir = env.home.join(".agents/skills/triqueue");
        fs::create_dir_all(&skill_dir).unwrap();
        symlink(&external_dir, skill_dir.join("scripts")).unwrap();

        let err = install(&env, &SkillScope::User, &[SkillTarget::Agents]).unwrap_err();
        assert!(
            err.to_string().contains("symlink directory"),
            "unexpected error: {err:#}"
        );
        assert!(
            !external_dir.join("cluster-status.sh").exists(),
            "must not write through symlinked subdirectory"
        );

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn embedded_skill_frontmatter_matches_cross_platform_standard() {
        let md = skill_markdown();
        assert!(md.starts_with("---\nname: triqueue\ndescription:"));
    }
}
