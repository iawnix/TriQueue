pub mod client;
pub mod mailer;
pub mod model;
pub mod output;
pub mod protocol;
pub mod resources;
pub mod server;
pub mod skill;
pub mod store;
pub mod tls;
pub mod tui;

use anyhow::{Context, Result};
use std::path::PathBuf;

pub fn socket_path() -> PathBuf {
    std::env::var_os("TRI_SOCKET")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("XDG_RUNTIME_DIR")
                .filter(|v| !v.is_empty())
                .map(PathBuf::from)
                .map(|runtime| runtime.join("tri/server.sock"))
        })
        // Never fall back to a predictable path in a world-writable directory such as
        // /tmp, where another local user could pre-create the socket and impersonate
        // the server. /run/user/<uid> is private to the account.
        .unwrap_or_else(|| {
            let uid = unsafe { libc::geteuid() };
            PathBuf::from(format!("/run/user/{uid}/tri/server.sock"))
        })
}

pub fn tcp_addr() -> String {
    std::env::var("TRI_SERVER_ADDR").unwrap_or_else(|_| "127.0.0.1:7400".into())
}

pub fn data_dir() -> PathBuf {
    std::env::var_os("TRI_DATA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("./data"))
}

pub fn db_path() -> PathBuf {
    std::env::var_os("TRI_DB")
        .map(PathBuf::from)
        .unwrap_or_else(|| data_dir().join("tri.db"))
}

pub fn init_logging() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(std::env::var("RUST_LOG").unwrap_or_else(|_| "tri=info".to_string()))
        .try_init();
}

pub fn required_command(command: &[String]) -> Result<()> {
    anyhow::ensure!(!command.is_empty(), "a command is required after --");
    Ok(())
}

pub fn command_to_string(command: &[String]) -> String {
    command
        .iter()
        .map(|s| shell_escape(s))
        .collect::<Vec<_>>()
        .join(" ")
}

fn shell_escape(value: &str) -> String {
    if !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-._/:=@+".contains(&b))
    {
        value.to_owned()
    } else {
        format!("'{}'", value.replace('\'', "'\\''"))
    }
}

pub fn ensure_parent(path: &std::path::Path) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("creating {}", parent.display()))?;
    }
    Ok(())
}

pub fn now_string() -> String {
    now_seconds().to_string()
}

pub fn now_seconds() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0)
}

/// Generate a cryptographically random lowercase hex token with `num_bytes` bytes of entropy.
pub fn random_token_hex(num_bytes: usize) -> Result<String> {
    let mut buf = vec![0u8; num_bytes];
    let mut filled = 0usize;
    while filled < buf.len() {
        let rc = unsafe {
            libc::getrandom(
                buf[filled..].as_mut_ptr() as *mut libc::c_void,
                buf.len() - filled,
                0,
            )
        };
        if rc < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err).context("getrandom failed");
        }
        if rc == 0 {
            anyhow::bail!("getrandom returned 0 bytes");
        }
        filled += rc as usize;
    }
    let mut hex = String::with_capacity(num_bytes * 2);
    for byte in buf {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    Ok(hex)
}

pub fn resolve_uid_username(uid: u32) -> Result<String> {
    let mut buf_len = 1024usize;
    loop {
        let mut pwd = std::mem::MaybeUninit::<libc::passwd>::uninit();
        let mut buf = vec![0u8; buf_len];
        let mut result: *mut libc::passwd = std::ptr::null_mut();
        let rc = unsafe {
            libc::getpwuid_r(
                uid,
                pwd.as_mut_ptr(),
                buf.as_mut_ptr() as *mut libc::c_char,
                buf.len(),
                &mut result,
            )
        };
        if rc == libc::ERANGE && buf_len < 65_536 {
            buf_len *= 2;
            continue;
        }
        anyhow::ensure!(rc == 0, "getpwuid_r({uid}) failed with errno {rc}");
        anyhow::ensure!(!result.is_null(), "unknown system uid {uid}");
        let pwd = unsafe { pwd.assume_init() };
        let cstr = unsafe { std::ffi::CStr::from_ptr(pwd.pw_name) };
        return Ok(cstr.to_string_lossy().into_owned());
    }
}

pub fn lookup_user_ids(username: &str) -> Result<(u32, u32)> {
    let c_name = std::ffi::CString::new(username)
        .with_context(|| format!("invalid username {username:?}"))?;
    let mut buf_len = 1024usize;
    loop {
        let mut pwd = std::mem::MaybeUninit::<libc::passwd>::uninit();
        let mut buf = vec![0u8; buf_len];
        let mut result: *mut libc::passwd = std::ptr::null_mut();
        let rc = unsafe {
            libc::getpwnam_r(
                c_name.as_ptr(),
                pwd.as_mut_ptr(),
                buf.as_mut_ptr() as *mut libc::c_char,
                buf.len(),
                &mut result,
            )
        };
        if rc == libc::ERANGE && buf_len < 65_536 {
            buf_len *= 2;
            continue;
        }
        anyhow::ensure!(rc == 0, "getpwnam_r({username:?}) failed with errno {rc}");
        anyhow::ensure!(!result.is_null(), "unknown system account {username:?}");
        let pwd = unsafe { pwd.assume_init() };
        return Ok((pwd.pw_uid, pwd.pw_gid));
    }
}

/// Resolve all non-root local users belonging to `group_name` (both supplementary members
/// from `getgrnam_r` and users whose primary GID matches the group).
pub fn group_members(group_name: &str) -> Result<Vec<String>> {
    use std::collections::BTreeSet;
    let c_group = std::ffi::CString::new(group_name)
        .with_context(|| format!("invalid group name {group_name:?}"))?;
    let mut buf_len = 4096usize;
    let (gid, mut members) = loop {
        let mut grp = std::mem::MaybeUninit::<libc::group>::uninit();
        let mut buf = vec![0u8; buf_len];
        let mut result: *mut libc::group = std::ptr::null_mut();
        let rc = unsafe {
            libc::getgrnam_r(
                c_group.as_ptr(),
                grp.as_mut_ptr(),
                buf.as_mut_ptr() as *mut libc::c_char,
                buf.len(),
                &mut result,
            )
        };
        if rc == libc::ERANGE && buf_len < 1_048_576 {
            buf_len *= 2;
            continue;
        }
        anyhow::ensure!(rc == 0, "getgrnam_r({group_name:?}) failed with errno {rc}");
        anyhow::ensure!(!result.is_null(), "unknown system group {group_name:?}");
        let grp = unsafe { grp.assume_init() };
        let mut set = BTreeSet::new();
        if !grp.gr_mem.is_null() {
            let mut ptr = grp.gr_mem;
            unsafe {
                while !(*ptr).is_null() {
                    let name = std::ffi::CStr::from_ptr(*ptr)
                        .to_string_lossy()
                        .into_owned();
                    if name != "root" && !name.is_empty() {
                        set.insert(name);
                    }
                    ptr = ptr.add(1);
                }
            }
        }
        break (grp.gr_gid, set);
    };

    // Also include users whose primary GID equals this group (read /etc/passwd cleanly).
    if let Ok(passwd) = std::fs::read_to_string("/etc/passwd") {
        for line in passwd.lines() {
            let mut parts = line.split(':');
            let Some(user) = parts.next() else { continue };
            let _pw = parts.next();
            let Some(uid_str) = parts.next() else {
                continue;
            };
            let Some(gid_str) = parts.next() else {
                continue;
            };
            if let (Ok(uid), Ok(primary_gid)) = (uid_str.parse::<u32>(), gid_str.parse::<u32>())
                && uid != 0
                && primary_gid == gid
                && !user.is_empty()
            {
                members.insert(user.to_owned());
            }
        }
    }
    Ok(members.into_iter().collect())
}

/// Format a Unix-second timestamp string as UTC `YYYY-MM-DD HH:MM:SS` (or `--` if missing).
pub fn format_timestamp(raw: Option<&str>) -> String {
    let Some(secs) = raw.and_then(|value| value.parse::<i64>().ok()) else {
        return "--".into();
    };
    let days = secs.div_euclid(86_400);
    let secs_of_day = secs.rem_euclid(86_400);
    let hour = secs_of_day / 3_600;
    let minute = (secs_of_day % 3_600) / 60;
    let second = secs_of_day % 60;
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { y + 1 } else { y };
    format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}Z")
}

/// Format elapsed task runtime from Unix-second timestamps.
pub fn format_elapsed(start: Option<&str>, end: Option<&str>) -> String {
    let Some(start) = start.and_then(|value| value.parse::<u64>().ok()) else {
        return "--".into();
    };
    let end = end
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or_else(|| {
            use std::time::{SystemTime, UNIX_EPOCH};
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|duration| duration.as_secs())
                .unwrap_or(start)
        });
    let seconds = end.saturating_sub(start);
    let days = seconds / 86_400;
    let hours = (seconds % 86_400) / 3_600;
    let minutes = (seconds % 3_600) / 60;
    let seconds = seconds % 60;
    if days > 0 {
        format!("{days}-{hours:02}:{minutes:02}:{seconds:02}")
    } else {
        format!("{hours:02}:{minutes:02}:{seconds:02}")
    }
}

pub fn parse_bytes(value: &str) -> Result<u64> {
    let value = value.trim();
    let split_at = value
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(value.len());
    let (number, suffix) = value.split_at(split_at);
    let number: u64 = number.parse().context("invalid byte count")?;
    let multiplier = match suffix.trim().to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "kb" | "kib" => 1024,
        "m" | "mb" | "mib" => 1024 * 1024,
        "g" | "gb" | "gib" => 1024 * 1024 * 1024,
        "t" | "tb" | "tib" => 1024 * 1024 * 1024 * 1024,
        other => anyhow::bail!("unknown size suffix: {other}"),
    };
    Ok(number.saturating_mul(multiplier))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_human_sizes() {
        assert_eq!(parse_bytes("8G").unwrap(), 8 * 1024 * 1024 * 1024);
        assert_eq!(parse_bytes("512M").unwrap(), 512 * 1024 * 1024);
        assert_eq!(parse_bytes("42").unwrap(), 42);
    }

    #[test]
    fn quotes_shell_arguments_when_needed() {
        assert_eq!(
            command_to_string(&["echo".into(), "hello world".into()]),
            "echo 'hello world'"
        );
        assert_eq!(
            command_to_string(&["python".into(), "script.py".into()]),
            "python script.py"
        );
    }

    #[test]
    fn formats_elapsed_runtime() {
        assert_eq!(format_elapsed(Some("100"), Some("3723")), "01:00:23");
        assert_eq!(format_elapsed(Some("0"), Some("90061")), "1-01:01:01");
        assert_eq!(format_elapsed(None, None), "--");
        assert_eq!(format_timestamp(Some("0")), "1970-01-01 00:00:00Z");
        assert_eq!(format_timestamp(Some("1704067200")), "2024-01-01 00:00:00Z");
        assert_eq!(format_timestamp(None), "--");
    }
}
