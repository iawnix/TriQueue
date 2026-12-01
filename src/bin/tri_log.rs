use anyhow::Result;
use clap::Parser;
use std::io::{Read, Seek, SeekFrom, Write};
use tokio::time::{Duration, sleep};
use tri::client;
use tri::protocol::{Request, Response};

#[derive(Debug, Parser)]
#[command(name = "tri_log", about = "show a task's output")]
struct Args {
    id: i64,
    #[arg(long, default_value_t = false)]
    stderr: bool,
    #[arg(long, default_value_t = false)]
    follow: bool,
}

fn drain_log(path: &str, offset: &mut u64, ignore_missing: bool) -> Result<()> {
    match std::fs::File::open(path) {
        Ok(mut file) => {
            file.seek(SeekFrom::Start(*offset))?;
            let mut buf = Vec::new();
            file.read_to_end(&mut buf)?;
            if !buf.is_empty() {
                *offset += buf.len() as u64;
                let mut out = std::io::stdout().lock();
                out.write_all(&buf)?;
                out.flush()?;
            }
            Ok(())
        }
        Err(error) if ignore_missing && error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let initial = match client::local(&Request::Get { id: args.id }).await? {
        Response::Task(task) => task,
        other => anyhow::bail!("unexpected response: {other:?}"),
    };
    let path = if args.stderr {
        initial.stderr_path
    } else {
        initial.stdout_path
    };
    let mut offset = 0u64;
    loop {
        drain_log(&path, &mut offset, args.follow)?;
        if !args.follow {
            break;
        }
        let task = match client::local(&Request::Get { id: args.id }).await? {
            Response::Task(task) => task,
            other => anyhow::bail!("unexpected response: {other:?}"),
        };
        if task.finished_at.is_some()
            && matches!(
                task.state,
                tri::model::TaskState::Done
                    | tri::model::TaskState::Fail
                    | tri::model::TaskState::Cancel
                    | tri::model::TaskState::Lost
                    | tri::model::TaskState::Blocked
                    | tri::model::TaskState::TimedOut
            )
        {
            // Drain any bytes written between the previous read and task completion.
            drain_log(&path, &mut offset, true)?;
            break;
        }
        sleep(Duration::from_millis(500)).await;
    }
    Ok(())
}
