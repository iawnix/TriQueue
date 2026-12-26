use anyhow::{Context, Result, bail};
use serde::Serialize;
use std::collections::HashSet;
use std::fs;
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
    /// Shared cross-agent standard (~/.agents/skills or .agents/skills).
    Agents,
    /// Antigravity (~/.gemini/config/skills or .agents/skills).
    Antigravity,
    /// OpenAI Codex platform-specific directory ($CODEX_HOME/skills or ~/.codex/skills).
    Codex,
    /// Pi coding agent platform-specific directory (~/.pi/agent/skills or .pi/skills).
    Pi,
    /// DeepSeek Harness platform-specific directory ($DSH_HOME/skills or ~/.dsh/skills).
    Dsh,
}

impl SkillTarget {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Agents => "agents",
            Self::Antigravity => "antigravity",
            Self::Codex => "codex",
            Self::Pi => "pi",
            Self::Dsh => "dsh",
        }
    }

    pub fn platforms(&self, project: bool) -> Vec<&'static str> {
        if project && matches!(self, Self::Auto | Self::Agents | Self::Antigravity) {
            return vec!["codex", "antigravity", "pi", "deepseek-harness"];
        }
        match self {
            Self::Auto => vec!["codex", "antigravity", "pi", "deepseek-harness"],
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
            "auto" | "default" | "all" => Ok(Self::Auto),
            "agents" | "shared" => Ok(Self::Agents),
            "antigravity" | "agy" => Ok(Self::Antigravity),
            "codex" => Ok(Self::Codex),
            "pi" => Ok(Self::Pi),
            "dsh" | "deepseek" | "deepseek-harness" => Ok(Self::Dsh),
            other => bail!(
                "invalid skill target {other:?}; expected auto, agents, antigravity, codex, pi, or dsh"
            ),
        }
    }
}

#[derive(Debug, Clone)]
pub struct SkillEnv {
    pub home: PathBuf,
    pub codex_home: Option<PathBuf>,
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
        let dsh_home = std::env::var_os("DSH_HOME")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);
        Ok(Self {
            home,
            codex_home,
            dsh_home,
        })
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
            other => expanded.push(other),
        }
    }
    expanded
}

fn target_skill_dir(env: &SkillEnv, scope: &SkillScope, target: SkillTarget) -> PathBuf {
    match scope {
        SkillScope::User => match target {
            SkillTarget::Auto | SkillTarget::Agents => {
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
                .home
                .join(".pi")
                .join("agent")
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
            SkillTarget::Auto | SkillTarget::Agents | SkillTarget::Antigravity => {
                root.join(".agents").join("skills").join(SKILL_NAME)
            }
            SkillTarget::Codex => root.join(".codex").join("skills").join(SKILL_NAME),
            SkillTarget::Pi => root.join(".pi").join("skills").join(SKILL_NAME),
            SkillTarget::Dsh => root.join(".dsh").join("skills").join(SKILL_NAME),
        },
    }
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

fn bundle_state(skill_dir: &Path) -> &'static str {
    if !skill_dir.exists() {
        return "missing";
    }
    for file in BUNDLED_FILES {
        let path = skill_dir.join(file.relative_path);
        match fs::read_to_string(&path) {
            Ok(existing) if existing == file.contents => {}
            _ => return "outdated",
        }
    }
    "up_to_date"
}

fn write_bundle(skill_dir: &Path) -> Result<&'static str> {
    let previous = bundle_state(skill_dir);
    for file in BUNDLED_FILES {
        let dest = skill_dir.join(file.relative_path);
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("creating directory {}", parent.display()))?;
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
        "up_to_date" => "unchanged",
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
        if dir.exists() && seen.insert(dir.clone()) {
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
    for resolved in resolve_targets(env, scope, targets) {
        let removed = if resolved.dir.exists() {
            anyhow::ensure!(
                resolved.dir.join("SKILL.md").is_file(),
                "refusing to remove {} because it does not look like a TriQueue skill directory",
                resolved.dir.display()
            );
            fs::remove_dir_all(&resolved.dir)
                .with_context(|| format!("removing {}", resolved.dir.display()))?;
            true
        } else {
            false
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

        let installed = install(&env, &SkillScope::Project(project.clone()), &[]).unwrap();
        assert_eq!(installed.len(), 1);
        assert_eq!(
            PathBuf::from(&installed[0].path),
            project.join(".agents/skills/triqueue")
        );
        assert_eq!(
            installed[0].platforms,
            vec!["codex", "antigravity", "pi", "deepseek-harness"]
        );

        // Platform-specific user targets honor CODEX_HOME and DSH_HOME.
        env.codex_home = Some(root.join("custom-codex"));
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
            env.home.join(".pi/agent/skills/triqueue")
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

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn embedded_skill_frontmatter_matches_cross_platform_standard() {
        let md = skill_markdown();
        assert!(md.starts_with("---\nname: triqueue\ndescription:"));
    }
}
