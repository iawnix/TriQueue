use super::*;
use crate::model::{NodeRegistration, TaskResult, TaskSpec};
use crate::protocol::ErrorCode;
use crate::protocol::{Request, Response};
use std::path::PathBuf;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

fn spec(name: &str, cpu: u32) -> TaskSpec {
    TaskSpec {
        name: name.into(),
        command: vec!["true".into()],
        external_id: None,
        timeout_seconds: None,
        requested_cpu: cpu,
        requested_mem_bytes: 0,
        requested_gpus: 0,
        scratch_cwd: false,
        requested_node: Some("fed1".into()),
        cwd: None,
        env: Vec::new(),
        output_path: None,
        error_path: None,
        depends_on: Vec::new(),
        max_attempts: 1,
        mail_events: None,
    }
}

#[test]
fn reuses_the_actual_free_cpu_range() {
    let root = std::env::temp_dir().join(format!("tri-server-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let store = Store::open(&root.join("tri.db"), &root.join("data")).unwrap();
    let server = Server::new(store);
    server
        .handle(Request::Register {
            node: NodeRegistration {
                name: "fed1".into(),
                address: "local".into(),
                cpu_total: 4,
                memory_bytes: 4 << 30,
                gpu_total: 0,
                scratch: PathBuf::from("/tmp").to_string_lossy().into_owned(),
                gpu_devices: Vec::new(),
                capabilities: Vec::new(),
            },
        })
        .unwrap();
    let ids = ["a", "b", "c"]
        .into_iter()
        .map(|name| {
            match server
                .handle(Request::Submit {
                    request_id: None,
                    spec: spec(name, 2),
                })
                .unwrap()
            {
                Response::Submitted { task, .. } => task.id,
                response => panic!("unexpected response: {response:?}"),
            }
        })
        .collect::<Vec<_>>();
    let first = match server
        .handle(Request::Poll {
            node: "fed1".into(),
        })
        .unwrap()
    {
        Response::Assignment(Some(assignment)) => assignment,
        response => panic!("unexpected response: {response:?}"),
    };
    let second = match server
        .handle(Request::Poll {
            node: "fed1".into(),
        })
        .unwrap()
    {
        Response::Assignment(Some(assignment)) => assignment,
        response => panic!("unexpected response: {response:?}"),
    };
    assert_eq!(first.cpus, "0-1");
    assert_eq!(second.cpus, "2-3");
    server
        .handle(Request::Complete {
            result: TaskResult {
                id: ids[0],
                node: Some("fed1".into()),
                state: TaskState::Done,
                exit_code: Some(0),
                error: None,
                attempt: 1,
                lease_id: first.task.lease_id.clone(),
            },
        })
        .unwrap();
    let third = match server
        .handle(Request::Poll {
            node: "fed1".into(),
        })
        .unwrap()
    {
        Response::Assignment(Some(assignment)) => assignment,
        response => panic!("unexpected response: {response:?}"),
    };
    assert_eq!(third.cpus, "0-1");
    let _ = std::fs::remove_dir_all(root);
}

fn test_server(name: &str) -> (Server, std::path::PathBuf) {
    let root = std::env::temp_dir().join(format!("tri-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let server = Server::new(Store::open(&root.join("tri.db"), &root.join("data")).unwrap());
    server
        .handle(Request::Register {
            node: NodeRegistration {
                name: "fed1".into(),
                address: "local".into(),
                cpu_total: 24,
                memory_bytes: 31 << 30,
                gpu_total: 2,
                scratch: root.to_string_lossy().into(),
                gpu_devices: vec![],
                capabilities: vec![],
            },
        })
        .unwrap();
    (server, root)
}

fn submit_resources(server: &Server, name: &str, cpu: u32, memory: u64, gpus: u32) -> Task {
    let mut spec = spec(name, cpu);
    spec.requested_mem_bytes = memory;
    spec.requested_gpus = gpus;
    match server
        .handle(Request::Submit {
            request_id: None,
            spec,
        })
        .unwrap()
    {
        Response::Submitted { task, .. } => task,
        other => panic!("unexpected response: {other:?}"),
    }
}

fn poll_assignment(server: &Server) -> Option<crate::model::TaskAssignment> {
    match server
        .handle(Request::Poll {
            node: "fed1".into(),
        })
        .unwrap()
    {
        Response::Assignment(task) => task,
        other => panic!("unexpected response: {other:?}"),
    }
}

fn node_view(server: &Server) -> NodeInfo {
    match server.handle(Request::Nodes).unwrap() {
        Response::Nodes(mut nodes) => nodes.remove(0),
        other => panic!("unexpected response: {other:?}"),
    }
}

#[test]
fn fragmented_cpus_are_allocated_without_overlap() {
    let (server, root) = test_server("fragmented");
    server
        .nodes
        .lock()
        .unwrap()
        .get_mut("fed1")
        .unwrap()
        .cpu_total = 6;
    for cpu in [1, 3, 5] {
        let task = submit_resources(&server, "occupied", 1, 1024, 0);
        server
            .store
            .claim(task.id, "fed1", &cpu.to_string(), "")
            .unwrap()
            .unwrap();
    }
    let task = submit_resources(&server, "fragmented", 3, 1024, 0);
    let assignment = poll_assignment(&server).unwrap();
    assert_eq!(assignment.task.id, task.id);
    assert_eq!(assignment.cpus, "0,2,4");
    assert_eq!(
        crate::resources::parse_set(&assignment.cpus).unwrap().len(),
        3
    );
    assert_eq!(node_view(&server).cpu_used, 6);
    submit_resources(&server, "full", 1, 1024, 0);
    assert!(poll_assignment(&server).is_none());
    assert_eq!(first_free_range(6, 2, &[1, 3].into()), Some("4-5".into()));
    assert!(first_free_range(6, 4, &[1, 3, 5].into()).is_none());
    std::fs::remove_dir_all(root).unwrap();
}

fn heartbeat_for(task: &Task, node: &str) -> NodeHeartbeat {
    NodeHeartbeat {
        name: node.into(),
        running_tasks: vec![crate::model::RunningTask {
            id: task.id,
            lease_id: task.lease_id.clone(),
        }],
    }
}

#[test]
fn quarantine_survives_restart_and_registration_then_recovers_same_attempt() {
    let (server, root) = test_server("quarantine-restart");
    let first = submit_resources(&server, "uncertain", 2, 1024, 1);
    let claimed = poll_assignment(&server).unwrap().task;
    let mut dependency = spec("dependent", 1);
    dependency.depends_on = vec![first.id];
    let dependent = server.store.submit(dependency).unwrap();
    let mut independent = spec("independent", 1);
    independent.requested_node = None;
    let next = server.store.submit(independent).unwrap();
    server
        .store
        .reap_expired(crate::now_seconds() + 100)
        .unwrap();
    assert!(
        poll_assignment(&server).is_none(),
        "quarantine blocks even spare capacity"
    );
    assert_eq!(
        server.store.dependency_status(&dependent).unwrap(),
        DependencyStatus::Waiting
    );
    assert_eq!(server.store.clean(None).unwrap(), 0);
    drop(server);
    let server = Server::new(Store::open(&root.join("tri.db"), &root.join("data")).unwrap());
    for name in ["fed1", "fed2"] {
        server
            .register(NodeRegistration {
                name: name.into(),
                address: "local".into(),
                cpu_total: 24,
                memory_bytes: 31 << 30,
                gpu_total: 2,
                scratch: root.to_string_lossy().into(),
                gpu_devices: vec![],
                capabilities: vec![],
            })
            .unwrap();
    }
    assert!(poll_assignment(&server).is_none());
    let Response::Nodes(nodes) = server.handle(Request::Nodes).unwrap() else {
        panic!()
    };
    let node = nodes.iter().find(|n| n.name == "fed1").unwrap();
    assert!(node.online && node.quarantined);
    assert_eq!(
        (node.cpu_used, node.memory_used, node.gpu_used),
        (2, 1024, 1)
    );
    assert_eq!(server.poll("fed2").unwrap().unwrap().task.id, next.id);
    server.heartbeat(heartbeat_for(&claimed, "fed2")).unwrap();
    assert!(
        server
            .store
            .get(first.id)
            .unwrap()
            .unwrap()
            .recovery_pending
    );
    assert!(server.reconcile("fed1", &[]).unwrap().0.is_empty());
    assert!(
        server
            .store
            .get(first.id)
            .unwrap()
            .unwrap()
            .reserves_resources()
    );
    let (adopt, stop) = server
        .reconcile(
            "fed1",
            &[crate::model::ObservedUnit {
                unit: format!("tri-task-{}-1", first.id),
                task_id: first.id,
                attempt: 1,
            }],
        )
        .unwrap();
    assert_eq!(adopt.len(), 1);
    assert!(stop.is_empty());
    server.heartbeat(heartbeat_for(&claimed, "fed1")).unwrap();
    let recovered = server.store.get(first.id).unwrap().unwrap();
    assert_eq!(recovered.state, TaskState::Run);
    assert_eq!(recovered.lease_id, claimed.lease_id);
    assert!(!recovered.recovery_pending);
    let third = submit_resources(&server, "after-recovery", 1, 1024, 0);
    assert_eq!(poll_assignment(&server).unwrap().task.id, third.id);
    assert_eq!(
        server.store.get(dependent.id).unwrap().unwrap().state,
        TaskState::Wait
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn cancellation_survives_expiry_and_recovery_without_retry() {
    let (server, root) = test_server("cancel-recovery");
    let task = submit_resources(&server, "cancel", 2, 1024, 1);
    let claimed = poll_assignment(&server).unwrap().task;
    server
        .store
        .reap_expired(crate::now_seconds() + 100)
        .unwrap();
    let cancelled = server.store.cancel(task.id).unwrap().unwrap();
    assert_eq!(cancelled.state, TaskState::Cancel);
    assert!(cancelled.recovery_pending);
    assert!(
        server
            .store
            .confirm_stopped(task.id, 1, "fenced", true)
            .is_err()
    );
    assert_eq!(
        server.heartbeat(heartbeat_for(&claimed, "fed1")).unwrap(),
        vec![task.id]
    );
    assert!(
        server
            .store
            .get(task.id)
            .unwrap()
            .unwrap()
            .reserves_resources()
    );
    assert!(!server.store.get(task.id).unwrap().unwrap().cancel_confirmed);
    assert_eq!(server.store.clean(None).unwrap(), 0);
    server
        .store
        .reap_expired(crate::now_seconds() + 100)
        .unwrap();
    let Response::Task(resolved) = server
        .handle(Request::ConfirmStopped {
            id: task.id,
            attempt: 1,
            reason: "node powered off; pending launches disabled".into(),
            retry: false,
        })
        .unwrap()
    else {
        panic!()
    };
    assert!(resolved.cancel_confirmed);
    assert!(!resolved.reserves_resources());
    assert!(!node_view(&server).quarantined);
    let Response::History(history) = server.handle(Request::History { id: task.id }).unwrap()
    else {
        panic!()
    };
    assert_eq!(history.attempts.len(), 1);
    assert_eq!(history.attempts[0].state, TaskState::Cancel);
    assert_eq!(history.events.last().unwrap().kind, "confirmed_stopped");
    assert_eq!(server.store.clean(None).unwrap(), 1);
    let conn = rusqlite::Connection::open(root.join("tri.db")).unwrap();
    for table in ["task_attempts", "task_events"] {
        assert_eq!(
            conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            0
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn default_memory_is_reserved_before_scheduling_another_task() {
    let (server, root) = test_server("default-memory-reservation");
    server
        .nodes
        .lock()
        .unwrap()
        .get_mut("fed1")
        .unwrap()
        .memory_bytes = crate::resources::DEFAULT_MEMORY_BYTES;
    let first = submit_resources(&server, "first", 1, 0, 0);
    submit_resources(&server, "second", 1, 0, 0);
    assert_eq!(
        first.spec.requested_mem_bytes,
        crate::resources::DEFAULT_MEMORY_BYTES
    );
    assert_eq!(poll_assignment(&server).unwrap().task.id, first.id);
    assert_eq!(
        node_view(&server).memory_used,
        crate::resources::DEFAULT_MEMORY_BYTES
    );
    assert!(
        poll_assignment(&server).is_none(),
        "default memory must prevent overcommit"
    );
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn cancel_confirmation_releases_cpu_memory_and_gpu_on_next_poll() {
    let (server, root) = test_server("cancel-release");
    let first = submit_resources(&server, "cancel", 12, 13 << 30, 1);
    let claimed = poll_assignment(&server).unwrap();
    server.handle(Request::Cancel { id: first.id }).unwrap();
    // Even an empty heartbeat must not erase an unacknowledged reservation.
    server
        .handle(Request::Heartbeat {
            heartbeat: NodeHeartbeat {
                name: "fed1".into(),
                running_tasks: vec![],
            },
        })
        .unwrap();
    let node = node_view(&server);
    assert_eq!(
        (node.cpu_used, node.memory_used, node.gpu_used),
        (12, 13 << 30, 1)
    );
    assert_eq!(node.running_tasks, vec![first.id]);
    submit_resources(&server, "next-a", 12, 13 << 30, 1);
    submit_resources(&server, "next-b", 12, 13 << 30, 1);
    let second = poll_assignment(&server).unwrap();
    assert_eq!(second.cpus, "12-23");
    assert!(poll_assignment(&server).is_none());
    let mut result = TaskResult {
        id: first.id,
        node: Some("fed1".into()),
        state: TaskState::Cancel,
        exit_code: None,
        error: Some("cancel confirmed by node".into()),
        attempt: claimed.task.attempt,
        lease_id: Some("stale-lease".into()),
    };
    server
        .handle(Request::Complete {
            result: result.clone(),
        })
        .unwrap();
    assert!(poll_assignment(&server).is_none());
    result.lease_id = claimed.task.lease_id;
    server
        .handle(Request::Complete {
            result: result.clone(),
        })
        .unwrap();
    let node = node_view(&server);
    assert_eq!(
        (node.cpu_used, node.memory_used, node.gpu_used),
        (12, 13 << 30, 1)
    );
    assert_eq!(node.running_tasks, vec![second.task.id]);
    let third = poll_assignment(&server).unwrap();
    assert_eq!(third.cpus, "0-11");
    assert_eq!(third.gpus, "0-0");
    // Duplicate completion and stale telemetry cannot subtract a new allocation.
    server.handle(Request::Complete { result }).unwrap();
    server
        .handle(Request::Heartbeat {
            heartbeat: NodeHeartbeat {
                name: "fed1".into(),
                running_tasks: vec![],
            },
        })
        .unwrap();
    let node = node_view(&server);
    assert_eq!(
        (node.cpu_used, node.memory_used, node.gpu_used),
        (24, 26 << 30, 2)
    );
    assert_eq!(node.running_tasks, vec![second.task.id, third.task.id]);
    let finished = server.store.get(first.id).unwrap().unwrap();
    assert!(finished.cancel_confirmed);
    assert_eq!(
        finished.completion_reason.as_deref(),
        Some("node_completion")
    );
    assert!(!finished.reserves_resources());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn each_resource_blocks_admission_until_cancel_is_confirmed() {
    // Independently make CPU, memory, and GPU the limiting resource.
    for (index, (cpu, memory, gpu)) in [(24, 0, 0), (1, 31 << 30, 0), (1, 0, 2)]
        .into_iter()
        .enumerate()
    {
        let (server, root) = test_server(&format!("cancel-limits-{index}"));
        let first = submit_resources(&server, "cancel", cpu, memory, gpu);
        let claimed = poll_assignment(&server).unwrap();
        server.handle(Request::Cancel { id: first.id }).unwrap();
        submit_resources(&server, "next", cpu, memory, gpu);
        assert!(poll_assignment(&server).is_none());
        server
            .handle(Request::Complete {
                result: TaskResult {
                    id: first.id,
                    node: Some("fed1".into()),
                    state: TaskState::Cancel,
                    exit_code: None,
                    error: None,
                    attempt: claimed.task.attempt,
                    lease_id: claimed.task.lease_id,
                },
            })
            .unwrap();
        assert!(poll_assignment(&server).is_some());
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[test]
fn queued_cancel_and_all_execution_terminal_states_release_capacity() {
    let (server, root) = test_server("terminal-capacity");
    let queued = submit_resources(&server, "queued", 24, 31 << 30, 2);
    let Response::Task(cancelled) = server.handle(Request::Cancel { id: queued.id }).unwrap()
    else {
        panic!()
    };
    assert!(cancelled.cancel_confirmed);
    assert_eq!(
        cancelled.completion_reason.as_deref(),
        Some("cancelled_before_start")
    );
    assert_eq!(node_view(&server).cpu_used, 0);
    for state in [TaskState::Done, TaskState::Fail, TaskState::TimedOut] {
        submit_resources(&server, state.as_str(), 24, 31 << 30, 2);
        let claimed = poll_assignment(&server).unwrap();
        assert_eq!(node_view(&server).cpu_used, 24);
        let mut result = TaskResult {
            id: claimed.task.id,
            node: Some("fed1".into()),
            state: TaskState::Run,
            exit_code: None,
            error: None,
            attempt: claimed.task.attempt,
            lease_id: claimed.task.lease_id,
        };
        assert!(
            server
                .handle(Request::Complete {
                    result: result.clone()
                })
                .is_err()
        );
        assert_eq!(node_view(&server).cpu_used, 24);
        result.state = state;
        server.handle(Request::Complete { result }).unwrap();
        let node = node_view(&server);
        assert_eq!((node.cpu_used, node.memory_used, node.gpu_used), (0, 0, 0));
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn historical_cancel_does_not_reserve_resources_after_restart() {
    let (server, root) = test_server("legacy-cancel");
    let first = submit_resources(&server, "legacy", 24, 31 << 30, 2);
    poll_assignment(&server).unwrap();
    // Simulate the old schema and a closed cancellation without stop evidence.
    drop(server);
    let conn = rusqlite::Connection::open(root.join("tri.db")).unwrap();
    conn.execute("UPDATE tasks SET state='cancel', finished_at='1', lease_id=NULL, lease_expires_at=NULL WHERE id=?1", [first.id]).unwrap();
    conn.execute_batch("DROP TRIGGER task_changed; DROP TRIGGER task_submitted; DROP TRIGGER task_deleted; DROP TABLE task_attempts; DROP TABLE task_events; ALTER TABLE tasks DROP COLUMN recovery_pending; ALTER TABLE tasks DROP COLUMN cancel_confirmed; ALTER TABLE tasks DROP COLUMN completion_reason;").unwrap();
    drop(conn);
    let server = Server::new(Store::open(&root.join("tri.db"), &root.join("data")).unwrap());
    server
        .register(NodeRegistration {
            name: "fed1".into(),
            address: "local".into(),
            cpu_total: 24,
            memory_bytes: 31 << 30,
            gpu_total: 2,
            scratch: root.to_string_lossy().into(),
            gpu_devices: vec![],
            capabilities: vec![],
        })
        .unwrap();
    let old = server.store.get(first.id).unwrap().unwrap();
    assert!(!old.cancel_confirmed);
    assert!(old.completion_reason.is_none());
    let history = server.store.history(first.id).unwrap();
    assert_eq!(history.attempts.len(), 1);
    assert_eq!(history.events.len(), 1);
    assert_eq!(history.events[0].kind, "baseline");
    assert!(!history.attempts[0].cancel_confirmed);
    assert_eq!(node_view(&server).cpu_used, 0);
    submit_resources(&server, "new-a", 12, 13 << 30, 1);
    submit_resources(&server, "new-b", 12, 13 << 30, 1);
    assert_eq!(poll_assignment(&server).unwrap().cpus, "0-11");
    assert_eq!(poll_assignment(&server).unwrap().cpus, "12-23");
    assert_eq!(node_view(&server).cpu_used, 24);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn hello_auth_error_is_propagated_and_oversized_requests_rejected() {
    let (server, root) = test_server("stream-auth");
    let (client_stream, server_stream) = tokio::io::duplex(4096);
    let server_task = tokio::spawn(handle_stream(
        server.clone(),
        server_stream,
        PeerKind::Tcp,
        Arc::new(NodeAuth::shared(Some("secret-token".into()))),
    ));
    let err = crate::client::exchange(
        client_stream,
        &Request::Poll {
            node: "fed1".into(),
        },
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(
        err.contains("authentication failed"),
        "expected auth error, got: {err}"
    );
    server_task.await.unwrap().unwrap();

    // Disabled TCP auth allows node RPCs even if client sends an arbitrary token,
    // while rejecting CLI RPCs over TCP.
    let (client_stream, server_stream) = tokio::io::duplex(4096);
    let server_task = tokio::spawn(handle_stream(
        server.clone(),
        server_stream,
        PeerKind::Tcp,
        Arc::new(NodeAuth::default()),
    ));
    let (mut reader, mut writer) = tokio::io::split(client_stream);
    writer
        .write_all(
            format!(
                "{}\n{}\n{}\n",
                serde_json::to_string(&Request::Hello {
                    protocol_version: PROTOCOL_VERSION,
                    auth_token: Some("ignored".into()),
                })
                .unwrap(),
                serde_json::to_string(&Request::Poll {
                    node: "fed1".into(),
                })
                .unwrap(),
                serde_json::to_string(&Request::Nodes).unwrap()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    writer.flush().await.unwrap();
    let mut buf_reader = BufReader::new(&mut reader);
    let mut line = String::new();
    buf_reader.read_line(&mut line).await.unwrap();
    assert!(matches!(
        serde_json::from_str::<Response>(line.trim()).unwrap(),
        Response::Hello { .. }
    ));
    line.clear();
    buf_reader.read_line(&mut line).await.unwrap();
    assert!(matches!(
        serde_json::from_str::<Response>(line.trim()).unwrap(),
        Response::Assignment(None)
    ));
    line.clear();
    buf_reader.read_line(&mut line).await.unwrap();
    assert!(matches!(
        serde_json::from_str::<Response>(line.trim()).unwrap(),
        Response::Error(err) if err.code == ErrorCode::PermissionDenied && err.message.contains("Unix socket")
    ));
    drop(buf_reader);
    drop(reader);
    drop(writer);
    server_task.await.unwrap().unwrap();

    // Oversized line without newline is rejected instead of growing unboundedly.
    let (mut client_stream, server_stream) = tokio::io::duplex(64 * 1024);
    let server_task = tokio::spawn(handle_stream(
        server,
        server_stream,
        PeerKind::Tcp,
        Arc::new(NodeAuth::default()),
    ));
    let oversized = vec![b'a'; MAX_REQUEST_BYTES + 16];
    let _ = client_stream.write_all(&oversized).await;
    drop(client_stream);
    let result = server_task.await.unwrap();
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("exceeds maximum size")
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn multi_user_rbac_redaction_and_node_capability_matching() {
    let (server, root) = test_server("multi-user-rbac");
    let admin = Caller::User {
        username: "admin1".into(),
        uid: 1000,
        role: UserRole::Admin,
    };
    let alice = Caller::User {
        username: "alice".into(),
        uid: 1001,
        role: UserRole::User,
    };
    let bob = Caller::User {
        username: "bob".into(),
        uid: 1002,
        role: UserRole::User,
    };
    let root_caller = Caller::User {
        username: "root".into(),
        uid: 0,
        role: UserRole::Admin,
    };

    server
        .handle_as(
            &admin,
            Request::UserAdd {
                username: "admin1".into(),
                role: UserRole::Admin,
                email: Some("admin@lab.edu".into()),
                default_mail_events: vec![],
            },
        )
        .unwrap();
    server
        .handle_as(
            &admin,
            Request::UserAdd {
                username: "alice".into(),
                role: UserRole::User,
                email: Some("alice@lab.edu".into()),
                default_mail_events: vec!["end".into(), "fail".into()],
            },
        )
        .unwrap();
    server
        .handle_as(
            &admin,
            Request::UserAdd {
                username: "bob".into(),
                role: UserRole::User,
                email: None,
                default_mail_events: vec![],
            },
        )
        .unwrap();

    // Last enabled admin cannot be demoted or disabled.
    assert!(
        server
            .handle_as(
                &admin,
                Request::UserSetRole {
                    username: "admin1".into(),
                    role: UserRole::User,
                },
            )
            .is_err()
    );
    assert!(
        server
            .handle_as(
                &admin,
                Request::UserSetEnabled {
                    username: "admin1".into(),
                    enabled: false,
                },
            )
            .is_err()
    );

    // Root cannot submit compute tasks.
    assert!(
        server
            .handle_as(
                &root_caller,
                Request::Submit {
                    request_id: None,
                    spec: spec("root-job", 1),
                },
            )
            .is_err()
    );

    // Regular users cannot run admin or node RPCs.
    assert!(server.handle_as(&alice, Request::UserList).is_err());
    assert!(
        server
            .handle_as(
                &alice,
                Request::Clean {
                    older_than_seconds: None,
                },
            )
            .is_err()
    );
    assert!(
        server
            .handle_as(
                &alice,
                Request::Poll {
                    node: "fed1".into(),
                },
            )
            .is_err()
    );

    // Bob has no email, so explicit mail_events must be rejected on submit.
    let mut bob_mail_spec = spec("bob-mail", 1);
    bob_mail_spec.mail_events = Some(vec!["end".into()]);
    assert!(
        server
            .handle_as(
                &bob,
                Request::Submit {
                    request_id: None,
                    spec: bob_mail_spec,
                },
            )
            .is_err()
    );

    // Alice submits with secret env; inherits default mail_events.
    let mut alice_spec = spec("alice-job", 1);
    alice_spec.env = vec![("API_KEY".into(), "top-secret".into())];
    let Response::Submitted {
        task: alice_task, ..
    } = server
        .handle_as(
            &alice,
            Request::Submit {
                request_id: None,
                spec: alice_spec,
            },
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(alice_task.owner.as_deref(), Some("alice"));
    assert_eq!(
        alice_task.spec.mail_events.as_deref(),
        Some(&["end".to_owned(), "fail".to_owned()][..])
    );

    // Bob submits his own job.
    let Response::Submitted { task: bob_task, .. } = server
        .handle_as(
            &bob,
            Request::Submit {
                request_id: None,
                spec: spec("bob-job", 1),
            },
        )
        .unwrap()
    else {
        panic!()
    };

    // Bob can view all tasks, but Alice's env is redacted.
    let Response::Tasks(all_tasks) = server
        .handle_as(
            &bob,
            Request::List {
                state: None,
                owner: None,
                mine: false,
                active_only: false,
                limit: None,
            },
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(all_tasks.len(), 2);
    let alice_seen_by_bob = all_tasks.iter().find(|t| t.id == alice_task.id).unwrap();
    assert!(alice_seen_by_bob.spec.env.is_empty());
    assert_eq!(alice_seen_by_bob.spec.command, vec!["<hidden>".to_owned()]);
    assert!(alice_seen_by_bob.spec.cwd.is_none());
    assert!(alice_seen_by_bob.lease_id.is_none());
    assert_eq!(alice_seen_by_bob.stdout_path, "<hidden>");
    assert_eq!(alice_seen_by_bob.owner.as_deref(), Some("alice"));

    // Filtering by mine and owner works in a single request.
    let Response::Tasks(mine) = server
        .handle_as(
            &bob,
            Request::List {
                state: None,
                owner: None,
                mine: true,
                active_only: false,
                limit: None,
            },
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(mine.len(), 1);
    assert_eq!(mine[0].id, bob_task.id);
    assert!(
        server
            .handle_as(
                &bob,
                Request::List {
                    state: None,
                    owner: Some("alice".into()),
                    mine: true,
                    active_only: false,
                    limit: None,
                },
            )
            .is_err()
    );
    assert!(
        server
            .handle_as(
                &bob,
                Request::UserUpdateSelf {
                    email: Some("bob@lab.edu".into()),
                    clear_email: true,
                    default_mail_events: None,
                },
            )
            .is_err()
    );
    // smtp_notifications capability is only advertised when notifications are enabled.
    assert!(
        !server
            .server_capabilities(false)
            .iter()
            .any(|cap| cap == "smtp_notifications")
    );

    // Alice and Admin still see Alice's full env.
    let Response::Task(alice_self) = server
        .handle_as(&alice, Request::Get { id: alice_task.id })
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(alice_self.spec.env.len(), 1);
    let Response::Task(alice_admin) = server
        .handle_as(&admin, Request::Get { id: alice_task.id })
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(alice_admin.spec.env.len(), 1);

    // Bob cannot cancel Alice's task, but Admin can.
    assert!(
        server
            .handle_as(&bob, Request::Cancel { id: alice_task.id })
            .is_err()
    );
    server
        .handle_as(&admin, Request::Cancel { id: alice_task.id })
        .unwrap();

    // Node capability matching: restrict fed1 to alice only -> bob's task is not assigned.
    server
        .nodes
        .lock()
        .unwrap()
        .get_mut("fed1")
        .unwrap()
        .capabilities = vec!["task_user:alice".into()];
    let Response::Assignment(assigned) = server
        .handle_as(
            &Caller::Node(None),
            Request::Poll {
                node: "fed1".into(),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(assigned.is_none());

    // Allowing bob on fed1 permits polling bob's task.
    server
        .nodes
        .lock()
        .unwrap()
        .get_mut("fed1")
        .unwrap()
        .capabilities = vec!["multi_user".into(), "allow_user:bob".into()];
    let Response::Assignment(Some(assigned)) = server
        .handle_as(
            &Caller::Node(None),
            Request::Poll {
                node: "fed1".into(),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(assigned.task.id, bob_task.id);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn notifications_outbox_enqueues_deduplicates_retries_and_alerts_admins() {
    let (server, root) = test_server("mail-outbox");
    let server =
        server.with_notifications_enabled(vec!["ops@lab.edu".into()], vec!["lab.edu".into()]);
    assert!(
        server
            .server_capabilities(false)
            .iter()
            .any(|cap| cap == "smtp_notifications")
    );
    let admin = Caller::User {
        username: "admin1".into(),
        uid: 1000,
        role: UserRole::Admin,
    };
    let alice = Caller::User {
        username: "alice".into(),
        uid: 1001,
        role: UserRole::User,
    };
    server
        .handle_as(
            &admin,
            Request::UserAdd {
                username: "admin1".into(),
                role: UserRole::Admin,
                email: Some("admin@lab.edu".into()),
                default_mail_events: vec![],
            },
        )
        .unwrap();
    server
        .handle_as(
            &admin,
            Request::UserAdd {
                username: "alice".into(),
                role: UserRole::User,
                email: Some("alice@lab.edu".into()),
                default_mail_events: vec!["begin".into(), "end".into(), "fail".into()],
            },
        )
        .unwrap();
    // Domain restriction enforced on self-update.
    assert!(
        server
            .handle_as(
                &alice,
                Request::UserUpdateSelf {
                    email: Some("alice@external.org".into()),
                    clear_email: false,
                    default_mail_events: None,
                },
            )
            .is_err()
    );

    let Response::Submitted { task, .. } = server
        .handle_as(
            &alice,
            Request::Submit {
                request_id: None,
                spec: spec("notify-job", 1),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    let claimed = poll_assignment(&server).unwrap().task;
    // Begin notification enqueued for alice.
    let notifs = server.store.list_notifications().unwrap();
    assert_eq!(notifs.len(), 1);
    assert_eq!(notifs[0].event_kind, "begin");
    assert_eq!(notifs[0].recipient, "alice@lab.edu");

    // Lease expiry enqueues quarantine alerts for admin@lab.edu and ops@lab.edu.
    let expired = server
        .store
        .reap_expired(crate::now_seconds() + 100)
        .unwrap();
    server.notify_quarantine(&expired).unwrap();
    // Re-running notify_quarantine deduplicates cleanly.
    server.notify_quarantine(&expired).unwrap();
    let notifs = server.store.list_notifications().unwrap();
    assert_eq!(notifs.len(), 3);
    assert_eq!(
        notifs
            .iter()
            .filter(|n| n.event_kind == "quarantine")
            .count(),
        2
    );

    // Complete task -> enqueues 'end' notification; duplicate complete does not re-enqueue.
    let result = TaskResult {
        id: task.id,
        node: Some("fed1".into()),
        state: TaskState::Done,
        exit_code: Some(0),
        error: None,
        attempt: claimed.attempt,
        lease_id: claimed.lease_id.clone(),
    };
    server.complete(&result).unwrap();
    server.complete(&result).unwrap();
    let notifs = server.store.list_notifications().unwrap();
    assert_eq!(notifs.len(), 4);
    assert_eq!(notifs[3].event_kind, "end");

    // Exercise outbox processor: first delivery fails -> scheduled for retry, then succeeds.
    let mut limiter = crate::mailer::RateLimiter::default();
    let now = crate::now_seconds() + 1;
    let mut first_fail = true;
    let processed =
        crate::mailer::process_due_batch(&server.store, now, 20, &mut limiter, |_notif| {
            let fail = first_fail;
            first_fail = false;
            async move {
                if fail {
                    anyhow::bail!("transient smtp timeout");
                }
                Ok(())
            }
        })
        .await
        .unwrap();
    assert_eq!(processed, 4);
    let after = server.store.list_notifications().unwrap();
    assert_eq!(after[0].status, "pending");
    assert_eq!(after[0].attempts, 1);
    assert_eq!(after[1].status, "sent");
    assert_eq!(after[2].status, "sent");
    assert_eq!(after[3].status, "sent");

    // Retry after backoff succeeds.
    let processed = crate::mailer::process_due_batch(
        &server.store,
        after[0].next_retry_at,
        20,
        &mut limiter,
        |_| async { Ok(()) },
    )
    .await
    .unwrap();
    assert_eq!(processed, 1);
    assert_eq!(server.store.list_notifications().unwrap()[0].status, "sent");
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn bootstrap_admin_adding_another_user_does_not_lock_themselves_out() {
    let (server, root) = test_server("bootstrap-admin");
    let caller = Caller::User {
        username: "founder".into(),
        uid: 1000,
        role: UserRole::Admin,
    };
    server
        .handle_as(
            &caller,
            Request::UserAdd {
                username: "alice".into(),
                role: UserRole::User,
                email: None,
                default_mail_events: vec![],
            },
        )
        .unwrap();
    let founder = server.store.get_user("founder").unwrap().unwrap();
    assert_eq!(founder.role, UserRole::Admin);
    assert!(founder.enabled);
    let alice = server.store.get_user("alice").unwrap().unwrap();
    assert_eq!(alice.role, UserRole::User);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn lease_id_is_random_and_completion_verifies_node_ownership() {
    let (server, root) = test_server("lease-node-auth");
    let t1 = submit_resources(&server, "job1", 1, 1024, 0);
    let t2 = submit_resources(&server, "job2", 1, 1024, 0);
    let a1 = poll_assignment(&server).unwrap();
    let a2 = poll_assignment(&server).unwrap();
    let l1 = a1.task.lease_id.clone().unwrap();
    let l2 = a2.task.lease_id.clone().unwrap();
    assert_ne!(l1, format!("tri-{}-attempt-1", t1.id));
    assert!(l1.len() >= 36);
    assert_ne!(
        l1.rsplit('-').next(),
        l2.rsplit('-').next(),
        "lease tokens must be randomly generated"
    );

    // Missing node field is rejected for Caller::Node.
    let err = server
        .handle_as(
            &Caller::Node(None),
            Request::Complete {
                result: TaskResult {
                    id: t1.id,
                    node: None,
                    state: TaskState::Done,
                    exit_code: Some(0),
                    error: None,
                    attempt: 1,
                    lease_id: Some(l1.clone()),
                },
            },
        )
        .unwrap_err();
    assert!(err.to_string().contains("node name"));

    // Spoofed node cannot complete another node's task even with the right lease_id.
    server
        .handle_as(
            &Caller::Node(None),
            Request::Complete {
                result: TaskResult {
                    id: t1.id,
                    node: Some("evil-node".into()),
                    state: TaskState::Done,
                    exit_code: Some(0),
                    error: None,
                    attempt: 1,
                    lease_id: Some(l1.clone()),
                },
            },
        )
        .unwrap();
    assert_eq!(
        server.store.get(t1.id).unwrap().unwrap().state,
        TaskState::Run
    );

    // Matching node succeeds.
    server
        .handle_as(
            &Caller::Node(None),
            Request::Complete {
                result: TaskResult {
                    id: t1.id,
                    node: Some("fed1".into()),
                    state: TaskState::Done,
                    exit_code: Some(0),
                    error: None,
                    attempt: 1,
                    lease_id: Some(l1),
                },
            },
        )
        .unwrap();
    assert_eq!(
        server.store.get(t1.id).unwrap().unwrap().state,
        TaskState::Done
    );
    assert_eq!(
        server.store.get(t2.id).unwrap().unwrap().state,
        TaskState::Run
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn non_loopback_tcp_bind_requires_node_token_by_default() {
    let loopback: std::net::SocketAddr = "127.0.0.1:7400".parse().unwrap();
    let wildcard: std::net::SocketAddr = "0.0.0.0:7400".parse().unwrap();
    assert!(validate_tcp_bind_security(loopback, false, false).is_ok());
    assert!(validate_tcp_bind_security(wildcard, false, false).is_err());
    assert!(validate_tcp_bind_security(wildcard, true, false).is_ok());
    assert!(validate_tcp_bind_security(wildcard, false, true).is_ok());
}

#[test]
fn structured_errors_active_filter_and_resolved_group_scheduling() {
    let (server, root) = test_server("p1-protocol-and-filter");
    // Missing task returns structured NotFound (retryable = false).
    let Response::Error(err) = server.handle(Request::Get { id: 999 }).unwrap() else {
        panic!("expected structured error");
    };
    assert_eq!(err.code, ErrorCode::NotFound);
    assert!(!err.retryable);

    // Active-only filter and limit push down cleanly.
    let t1 = submit_resources(&server, "t1", 1, 1024, 0);
    let t2 = submit_resources(&server, "t2", 1, 1024, 0);
    let t3 = submit_resources(&server, "t3", 1, 1024, 0);
    let a1 = poll_assignment(&server).unwrap();
    server
        .handle(Request::Complete {
            result: TaskResult {
                id: t1.id,
                node: Some("fed1".into()),
                state: TaskState::Done,
                exit_code: Some(0),
                error: None,
                attempt: 1,
                lease_id: a1.task.lease_id,
            },
        })
        .unwrap();
    let Response::Tasks(active) = server
        .handle(Request::List {
            state: None,
            owner: None,
            mine: false,
            active_only: true,
            limit: None,
        })
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(
        active.iter().map(|t| t.id).collect::<Vec<_>>(),
        vec![t2.id, t3.id]
    );
    let Response::Tasks(limited) = server
        .handle(Request::List {
            state: None,
            owner: None,
            mine: false,
            active_only: false,
            limit: Some(2),
        })
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(
        limited.iter().map(|t| t.id).collect::<Vec<_>>(),
        vec![t2.id, t3.id]
    );

    // Resolved allow_group rejects non-member users at scheduling time instead of mis-assigning.
    let mut node = node_view(&server);
    node.capabilities = vec![
        "multi_user".into(),
        "allow_group:lab".into(),
        "allow_group_resolved:lab".into(),
        "allow_user:alice".into(),
    ];
    assert!(node_supports_owner(&node, Some("alice")));
    assert!(!node_supports_owner(&node, Some("bob")));
    // Unresolved allow_group still falls back to node-side check.
    node.capabilities = vec!["multi_user".into(), "allow_group:ldap-lab".into()];
    assert!(node_supports_owner(&node, Some("bob")));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn per_node_tokens_bind_identity_and_shared_token_stays_unbound() {
    let auth = NodeAuth {
        shared: Some("shared-token".into()),
        per_node: vec![
            ("fed1".into(), "a".repeat(32)),
            ("fed2".into(), "b".repeat(32)),
        ],
    };
    assert_eq!(
        auth.authenticate(Some(&"a".repeat(32))),
        Some(Some("fed1".into()))
    );
    assert_eq!(auth.authenticate(Some("shared-token")), Some(None));
    assert_eq!(auth.authenticate(Some("wrong")), None);
    assert_eq!(auth.authenticate(None), None);
    assert_eq!(NodeAuth::default().authenticate(None), Some(None));
}

#[test]
fn bound_node_cannot_act_as_another_node() {
    let (server, root) = test_server("node-binding");
    let fed1 = Caller::Node(Some("fed1".into()));
    let err = server
        .handle_as(
            &fed1,
            Request::Poll {
                node: "fed2".into(),
            },
        )
        .unwrap_err();
    assert!(err.to_string().contains("bound to"), "{err}");
    let err = server
        .handle_as(
            &fed1,
            Request::Heartbeat {
                heartbeat: NodeHeartbeat {
                    name: "fed2".into(),
                    running_tasks: vec![],
                },
            },
        )
        .unwrap_err();
    assert_eq!(classify_error(&err).code, ErrorCode::PermissionDenied);
    let err = server
        .handle_as(
            &fed1,
            Request::Complete {
                result: TaskResult {
                    id: 1,
                    node: Some("fed2".into()),
                    state: TaskState::Done,
                    exit_code: Some(0),
                    error: None,
                    attempt: 1,
                    lease_id: None,
                },
            },
        )
        .unwrap_err();
    assert!(err.to_string().contains("bound to"));
    assert!(matches!(
        server
            .handle_as(
                &fed1,
                Request::Poll {
                    node: "fed1".into()
                }
            )
            .unwrap(),
        Response::Assignment(None)
    ));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn node_tokens_file_requires_private_mode_and_valid_entries() {
    use std::os::unix::fs::PermissionsExt;
    let dir = std::env::temp_dir().join(format!("tri-tokens-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("tokens");
    std::fs::write(
        &path,
        format!(
            "# comment\nfed1 {}\n\nfed2 {}\n",
            "a".repeat(64),
            "b".repeat(64)
        ),
    )
    .unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert!(
        load_node_tokens(&path)
            .unwrap_err()
            .to_string()
            .contains("chmod 600")
    );
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(load_node_tokens(&path).unwrap().len(), 2);
    std::fs::write(&path, "fed1 short\n").unwrap();
    assert!(
        load_node_tokens(&path)
            .unwrap_err()
            .to_string()
            .contains("too short")
    );
    std::fs::write(&path, format!("fed1 {0}\nfed2 {0}\n", "a".repeat(64))).unwrap();
    assert!(
        load_node_tokens(&path)
            .unwrap_err()
            .to_string()
            .contains("duplicate")
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn peer_limiter_caps_each_key_and_releases_on_drop() {
    let limiter = PeerLimiter::<u32>::new(2);
    let a1 = limiter.try_acquire(1).unwrap();
    let _a2 = limiter.try_acquire(1).unwrap();
    assert!(limiter.try_acquire(1).is_none());
    let _b1 = limiter.try_acquire(2).unwrap();
    drop(a1);
    assert!(limiter.try_acquire(1).is_some());
}

#[tokio::test(start_paused = true)]
async fn slow_hello_is_disconnected_after_handshake_deadline() {
    let (server, root) = test_server("slow-hello");
    let (mut client_stream, server_stream) = tokio::io::duplex(4096);
    let server_task = tokio::spawn(handle_stream(
        server,
        server_stream,
        PeerKind::Tcp,
        Arc::new(NodeAuth::default()),
    ));
    // Trickle one byte at a time, each well inside the per-read timeout.
    for _ in 0..5 {
        let _ = client_stream.write_all(b" ").await;
        tokio::time::sleep(std::time::Duration::from_secs(4)).await;
    }
    let result = server_task.await.unwrap();
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("handshake timed out")
    );
    std::fs::remove_dir_all(root).unwrap();
}

fn submit_as(server: &Server, owner: &str, name: &str, cpu: u32) -> Task {
    let mut spec = spec(name, cpu);
    spec.requested_mem_bytes = 1024;
    server
        .store
        .submit_with_receipt_for_owner(Some(owner), None, spec)
        .unwrap()
        .0
}

#[test]
fn fair_share_prefers_owners_holding_fewer_resources() {
    let (server, root) = test_server("fair-share");
    // alice floods the queue first; bob submits later.
    let a1 = submit_as(&server, "alice", "a1", 4);
    let _a2 = submit_as(&server, "alice", "a2", 4);
    let _a3 = submit_as(&server, "alice", "a3", 4);
    let b1 = submit_as(&server, "bob", "b1", 4);
    assert_eq!(poll_assignment(&server).unwrap().task.id, a1.id);
    // alice now holds 4 CPUs, bob none: bob's task jumps ahead of alice's backlog.
    assert_eq!(poll_assignment(&server).unwrap().task.id, b1.id);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn per_user_cpu_cap_limits_concurrent_reservations() {
    let (mut server, root) = test_server("user-cap");
    server.scheduler_policy.user_max_cpus = Some(6);
    submit_as(&server, "alice", "a1", 4);
    submit_as(&server, "alice", "a2", 4);
    let b1 = submit_as(&server, "bob", "b1", 4);
    assert!(poll_assignment(&server).is_some()); // alice: 4 CPUs
    assert_eq!(poll_assignment(&server).unwrap().task.id, b1.id);
    // alice would exceed 6 CPUs; nothing else is eligible.
    assert!(poll_assignment(&server).is_none());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn starving_large_task_stops_backfill_until_it_fits() {
    let (mut server, root) = test_server("reservation");
    server.scheduler_policy.reserve_after_seconds = Some(60);
    // Occupy 20 of 24 CPUs.
    submit_as(&server, "alice", "running", 20);
    let running = poll_assignment(&server).unwrap();
    assert_eq!(running.task.spec.requested_cpu, 20);
    let big = submit_as(&server, "bob", "big", 8);
    let small = submit_as(&server, "carol", "small", 2);
    // Fresh big task: small tasks may still backfill.
    assert_eq!(poll_assignment(&server).unwrap().task.id, small.id);
    // Age the big task past the threshold.
    {
        let old = (crate::now_seconds() - 120).to_string();
        let conn = rusqlite::Connection::open(root.join("tri.db")).unwrap();
        conn.execute(
            "UPDATE tasks SET created_at=?1 WHERE id=?2",
            rusqlite::params![old, big.id],
        )
        .unwrap();
    }
    let _late = submit_as(&server, "carol", "late-small", 1);
    assert!(
        poll_assignment(&server).is_none(),
        "backfill must stop while the starving task waits"
    );
    server
        .handle(Request::Complete {
            result: TaskResult {
                id: running.task.id,
                node: Some("fed1".into()),
                state: TaskState::Done,
                exit_code: Some(0),
                error: None,
                attempt: running.task.attempt,
                lease_id: running.task.lease_id.clone(),
            },
        })
        .unwrap();
    assert_eq!(poll_assignment(&server).unwrap().task.id, big.id);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn node_registrations_survive_restart_as_offline() {
    let (server, root) = test_server("node-persist");
    drop(server);
    let server = Server::new(Store::open(&root.join("tri.db"), &root.join("data")).unwrap());
    let node = node_view(&server);
    assert_eq!(node.name, "fed1");
    assert_eq!(node.cpu_total, 24);
    assert!(
        !node.online,
        "persisted nodes start offline until they check in"
    );
    // Reaping immediately after restart must not flip persisted offline nodes back online.
    server.reap_expired().unwrap();
    assert!(
        !node_view(&server).online,
        "reap_expired must not mark a persisted offline node online"
    );
    // Offline nodes are never scheduled.
    assert!(server.poll("fed1").unwrap().is_none());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn fair_share_is_not_overridden_by_heavy_user_starvation() {
    let (mut server, root) = test_server("fair-vs-reserve");
    server.scheduler_policy.reserve_after_seconds = Some(60);
    // Heavy user occupies 20 of 24 CPUs and has an aged queued 8-CPU task.
    submit_as(&server, "heavy", "running", 20);
    let _running = poll_assignment(&server).unwrap();
    let heavy_queued = submit_as(&server, "heavy", "aged", 8);
    {
        let old = (crate::now_seconds() - 120).to_string();
        let conn = rusqlite::Connection::open(root.join("tri.db")).unwrap();
        conn.execute(
            "UPDATE tasks SET created_at=?1 WHERE id=?2",
            rusqlite::params![old, heavy_queued.id],
        )
        .unwrap();
    }
    // Idle user submits a 2-CPU task that fits immediately; it must not be blocked by heavy's backlog.
    let idle = submit_as(&server, "idle", "small", 2);
    assert_eq!(poll_assignment(&server).unwrap().task.id, idle.id);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn multi_node_reservation_drains_only_one_node() {
    let (mut server, root) = test_server("multi-node-reserve");
    server.scheduler_policy.reserve_after_seconds = Some(60);
    // Register a second CPU-only node `fed2` alongside GPU node `fed1`.
    server
        .handle(Request::Register {
            node: NodeRegistration {
                name: "fed2".into(),
                address: "127.0.0.2".into(),
                cpu_total: 8,
                memory_bytes: 23 * 1024 * 1024 * 1024,
                gpu_total: 0,
                scratch: "/tmp/scratch".into(),
                gpu_devices: vec![],
                capabilities: vec![],
            },
        })
        .unwrap();
    // Occupy 4 of 8 CPUs on fed2 and 20 of 24 CPUs on fed1.
    let mut occ1 = spec("occ1", 20);
    occ1.requested_node = Some("fed1".into());
    server
        .handle(Request::Submit {
            request_id: None,
            spec: occ1,
        })
        .unwrap();
    assert!(server.poll("fed1").unwrap().is_some());
    let mut occ2 = spec("occ2", 4);
    occ2.requested_node = Some("fed2".into());
    server
        .handle(Request::Submit {
            request_id: None,
            spec: occ2,
        })
        .unwrap();
    assert!(server.poll("fed2").unwrap().is_some());

    // Submit an aged 6-CPU, 0-GPU task eligible for both nodes.
    let mut big_spec = spec("big-cpu", 6);
    big_spec.requested_node = None;
    let Response::Submitted { task: big, .. } = server
        .handle_as(
            &Caller::User {
                username: "bob".into(),
                uid: 1001,
                role: UserRole::User,
            },
            Request::Submit {
                request_id: None,
                spec: big_spec,
            },
        )
        .unwrap()
    else {
        panic!("expected submitted");
    };
    {
        let old = (crate::now_seconds() - 120).to_string();
        let conn = rusqlite::Connection::open(root.join("tri.db")).unwrap();
        conn.execute(
            "UPDATE tasks SET created_at=?1 WHERE id=?2",
            rusqlite::params![old, big.id],
        )
        .unwrap();
    }
    let mut small_spec = spec("small", 2);
    small_spec.requested_node = None;
    let Response::Submitted { task: small, .. } = server
        .handle_as(
            &Caller::User {
                username: "carol".into(),
                uid: 1002,
                role: UserRole::User,
            },
            Request::Submit {
                request_id: None,
                spec: small_spec,
            },
        )
        .unwrap()
    else {
        panic!("expected submitted");
    };
    // CPU-only fed2 is pinned for the starving 0-GPU task and stops backfilling;
    // GPU node fed1 is NOT drained by it and schedules small immediately.
    assert!(server.poll("fed2").unwrap().is_none());
    assert_eq!(server.poll("fed1").unwrap().unwrap().task.id, small.id);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn redaction_hides_error_history_events_and_external_lookup() {
    let (server, root) = test_server("redaction-full");
    let alice = Caller::User {
        username: "alice".into(),
        uid: 1000,
        role: UserRole::User,
    };
    let bob = Caller::User {
        username: "bob".into(),
        uid: 1001,
        role: UserRole::User,
    };
    let mut s = spec("secret-job", 1);
    s.external_id = Some("alice-secret-ext".into());
    let Response::Submitted { task, .. } = server
        .handle_as(
            &alice,
            Request::Submit {
                request_id: None,
                spec: s,
            },
        )
        .unwrap()
    else {
        panic!("expected submitted");
    };
    let claimed = poll_assignment(&server).unwrap();
    server
        .handle(Request::Complete {
            result: TaskResult {
                id: task.id,
                node: Some("fed1".into()),
                state: TaskState::Fail,
                exit_code: Some(1),
                error: Some("failed opening /home/alice/secret.out".into()),
                attempt: claimed.task.attempt,
                lease_id: claimed.task.lease_id,
            },
        })
        .unwrap();

    // Non-owner Get redacts error.
    let Response::Task(bob_view) = server
        .handle_as(&bob, Request::Get { id: task.id })
        .unwrap()
    else {
        panic!("expected task");
    };
    assert_eq!(bob_view.error.as_deref(), Some("<hidden>"));

    // Non-owner History redacts event details.
    let Response::History(bob_hist) = server
        .handle_as(&bob, Request::History { id: task.id })
        .unwrap()
    else {
        panic!("expected history");
    };
    assert!(
        bob_hist
            .events
            .iter()
            .all(|e| e.detail.as_deref().is_none_or(|d| d == "<hidden>"))
    );

    // Non-owner GetExternal must not confirm existence of another user's external_id.
    let Response::Error(err) = server
        .handle_as(
            &bob,
            Request::GetExternal {
                external_id: "alice-secret-ext".into(),
            },
        )
        .unwrap()
    else {
        panic!("expected not_found error");
    };
    assert_eq!(err.code, ErrorCode::NotFound);

    // Owner still sees full error and external_id lookup.
    let Response::Task(alice_view) = server
        .handle_as(
            &alice,
            Request::GetExternal {
                external_id: "alice-secret-ext".into(),
            },
        )
        .unwrap()
    else {
        panic!("expected owner task");
    };
    assert_eq!(
        alice_view.error.as_deref(),
        Some("failed opening /home/alice/secret.out")
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn errors_carry_typed_codes_from_their_source() {
    let (server, root) = test_server("typed-errors");
    let alice = Caller::User {
        username: "alice".into(),
        uid: 1000,
        role: UserRole::User,
    };
    let code = |caller: &Caller, request| {
        classify_error(&server.handle_as(caller, request).unwrap_err()).code
    };
    assert_eq!(code(&alice, Request::UserList), ErrorCode::PermissionDenied);
    let mut bad = spec("bad", 0);
    bad.requested_node = None;
    assert_eq!(
        code(
            &Caller::Internal,
            Request::Submit {
                request_id: None,
                spec: bad
            }
        ),
        ErrorCode::InvalidRequest
    );
    assert_eq!(
        code(
            &Caller::Internal,
            Request::UserSetRole {
                username: "nobody".into(),
                role: UserRole::User
            }
        ),
        ErrorCode::NotFound
    );
    // Context layers do not hide the typed error; untyped errors are internal.
    let wrapped = anyhow::Error::new(ApiError::conflict("x")).context("outer");
    assert_eq!(classify_error(&wrapped).code, ErrorCode::Conflict);
    assert_eq!(
        classify_error(&anyhow::anyhow!("user \"x\" does not exist")).code,
        ErrorCode::Internal
    );
    std::fs::remove_dir_all(root).unwrap();
}
