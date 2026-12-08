mod crash_support;
#[allow(dead_code)] // This profile does not change the oracle protocol timeout.
mod oracle_support;
#[path = "../../../testkit/native_crash_supervisor.rs"]
mod supervisor;
use crash_support::*;
use rowvane_core::{
    database::Mutation,
    durable::{DecimalU64, RegistrationDefinition, Request},
    storage::*,
};
use sha2::{Digest, Sha256};
use std::{fs, io::Write, path::PathBuf};
use supervisor::{Phase, Supervisor};

const GROUP_PRODUCER: &str = "22222222-2222-4222-8222-222222222223";
const GROUP_BASE: u64 = OLD_COMMIT + 1;

fn group_requests() -> Vec<GroupSubmission> {
    let mut first = request();
    first.expected_commit = Some(DecimalU64::new(GROUP_BASE));
    vec![
        GroupSubmission {
            origin: GroupOrigin::Producer(id(PRODUCER)),
            sequence: 2,
            request: first,
        },
        GroupSubmission {
            origin: GroupOrigin::Producer(id(GROUP_PRODUCER)),
            sequence: 1,
            request: Request {
                expected_commit: Some(DecimalU64::new(GROUP_BASE + 1)),
                operations: vec![Mutation::Upsert {
                    table_id: TABLE.into(),
                    row: row(3, Some(42)),
                }],
                schema_versions: Default::default(),
            },
        },
    ]
}

fn pause_at(phase: Phase, commit: u64) -> ! {
    println!(
        "ROWVANE_PHASE {}",
        serde_json::json!({"phase":phase.name(),"commit":commit})
    );
    std::io::stdout().flush().unwrap();
    loop {
        std::thread::park();
    }
}
#[test]
fn owned_crash_child() {
    let Some(root) = std::env::var_os("ROWVANE_CRASH_CHILD_ROOT") else {
        return;
    };
    let root = PathBuf::from(root).canonicalize().unwrap();
    let owned_parent = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../.tools/native-crash-tests")
        .canonicalize()
        .unwrap();
    assert!(root.starts_with(owned_parent));
    assert_eq!(
        fs::read(root.parent().unwrap().join("OWNED_TEST_DIRECTORY")).unwrap(),
        b"rowvane disposable native crash test"
    );
    let phase = Phase::parse(&std::env::var("ROWVANE_CRASH_CHILD_PHASE").unwrap())
        .expect("enumerated owned crash point");
    if root.parent().unwrap().join("group-case").is_file() {
        let mut store = EngineStore::open(root, StoreOptions::default()).unwrap();
        assert_eq!(store.published_commit(), GROUP_BASE);
        store.set_observer(move |point, state| {
            if matches!(
                (point, phase),
                (CommitPoint::Written, Phase::Written)
                    | (CommitPoint::Synchronized, Phase::Synchronized)
                    | (CommitPoint::Published, Phase::Published)
            ) {
                pause_at(phase, state.commit());
            }
        });
        let requests = group_requests();
        let _ = store.submit_group(
            requests.len(),
            |_, index| Ok(requests[index].clone()),
            |_, _, _, _| {},
        );
        panic!("did not reach the owned group interruption");
    }
    let lifecycle = match fs::read(root.parent().unwrap().join("lifecycle-case")) {
        Ok(body) if body == b"build" => Some(lifecycle_build()),
        Ok(body) if body == b"replace" => Some(lifecycle_replace()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        other => panic!("unexpected owned crash case {other:?}"),
    };
    let before = if matches!(
        lifecycle,
        Some(rowvane_core::durable::ViewLifecycleRequest::Replace(_))
    ) {
        LIFECYCLE_BUILD_CUT
    } else {
        OLD_COMMIT
    };
    let mut store = EngineStore::open(root, StoreOptions::default()).unwrap();
    assert_eq!(store.published_commit(), before);
    store.set_observer(move |point, state| {
        let current = match point {
            CommitPoint::Prepared => Phase::Prepared,
            CommitPoint::BeforeAppend => Phase::BeforeAppend,
            CommitPoint::Written => Phase::Written,
            CommitPoint::Synchronized => Phase::Synchronized,
            CommitPoint::Published => Phase::Published,
        };
        if current == phase {
            pause_at(phase, state.commit());
        }
    });
    let receipt = success(match lifecycle {
        Some(request) => store.apply_view_lifecycle(request),
        None => store.submit(&id(PRODUCER), 2, request()),
    });
    assert_eq!(receipt.commit(), before + 1);
    assert_eq!(phase, Phase::Response);
    pause_at(Phase::Response, receipt.commit());
}

#[test]
fn native_group_kill_recovers_an_ordered_prefix_and_exact_retries() {
    #[cfg(unix)]
    use std::os::unix::process::ExitStatusExt;
    let executable = std::env::current_exe().unwrap();
    for phase in [Phase::Written, Phase::Synchronized, Phase::Published] {
        let temp = Temp::new();
        fs::write(
            temp.0.join("OWNED_TEST_DIRECTORY"),
            b"rowvane disposable native crash test",
        )
        .unwrap();
        fs::write(temp.0.join("group-case"), b"").unwrap();
        let root = temp.0.join("db");
        let mut store =
            EngineStore::initialize(&root, id(INSTANCE), StoreOptions::default()).unwrap();
        populate(&mut store);
        let receipt = success(store.register_producer(
            id(GROUP_PRODUCER),
            RegistrationDefinition {
                label: "group writer".into(),
            },
        ));
        assert_eq!(receipt.commit(), GROUP_BASE);
        drop(store);

        let observed = GROUP_BASE + u64::from(phase == Phase::Published);
        let mut child = Supervisor::launch_controlled(
            &executable,
            &root,
            "owned_crash_child",
            phase.name(),
            observed,
            &temp.0.join("child-stderr.log"),
        );
        let status = child.kill_and_wait();
        assert!(!status.success());
        #[cfg(unix)]
        assert_eq!(status.signal(), Some(9));

        let mut recovered = EngineStore::open(&root, StoreOptions::default()).unwrap();
        let cut = recovered.published_commit();
        if phase == Phase::Written {
            assert!([GROUP_BASE, GROUP_BASE + 1].contains(&cut));
        } else {
            assert_eq!(cut, GROUP_BASE + 2);
        }
        assert_eq!(
            recovered
                .producer_status(&id(PRODUCER))
                .unwrap()
                .high_water_sequence,
            1 + u64::from(cut > GROUP_BASE)
        );
        assert_eq!(
            recovered
                .producer_status(&id(GROUP_PRODUCER))
                .unwrap()
                .high_water_sequence,
            u64::from(cut == GROUP_BASE + 2)
        );
        let requests = group_requests();
        let receipts: Vec<_> = recovered
            .submit_group(
                requests.len(),
                |_, index| Ok(requests[index].clone()),
                |_, _, _, _| {},
            )
            .into_iter()
            .map(success)
            .collect();
        assert_eq!(
            receipts
                .iter()
                .map(|receipt| receipt.commit())
                .collect::<Vec<_>>(),
            [GROUP_BASE + 1, GROUP_BASE + 2]
        );
        assert_eq!(
            recovered.base_snapshot().unwrap()[0].rows,
            [row(1, Some(20)), row(3, Some(42))]
        );
        drop(recovered);

        let mut reopened = EngineStore::open(&root, StoreOptions::default()).unwrap();
        let retries: Vec<_> = group_requests()
            .into_iter()
            .map(|request| success(reopened.submit_data(request)))
            .collect();
        assert_eq!(retries, receipts);
    }
}

#[test]
fn owned_native_view_lifecycle_kills_resolve_the_committed_generation_and_receipt() {
    #[cfg(unix)]
    use std::os::unix::process::ExitStatusExt;
    let executable = std::env::current_exe().unwrap();
    for (mode, generation, operation) in [
        ("build", 1, lifecycle_build()),
        ("replace", 2, lifecycle_replace()),
    ] {
        for phase in Phase::ALL {
            let temp = Temp::new();
            fs::write(
                temp.0.join("OWNED_TEST_DIRECTORY"),
                b"rowvane disposable native crash test",
            )
            .unwrap();
            fs::write(temp.0.join("lifecycle-case"), mode).unwrap();
            let root = temp.0.join("db");
            let mut store =
                EngineStore::initialize(&root, id(INSTANCE), StoreOptions::default()).unwrap();
            populate(&mut store);
            if generation == 2 {
                success(store.apply_view_lifecycle(lifecycle_build()));
            }
            let old_cut = store.published_commit();
            let base = store.base_snapshot().unwrap();
            assert_lifecycle(&store, generation - 1);
            drop(store);
            let observed_cut =
                old_cut + u64::from(matches!(phase, Phase::Published | Phase::Response));
            let mut child = Supervisor::launch_controlled(
                &executable,
                &root,
                "owned_crash_child",
                phase.name(),
                observed_cut,
                &temp.0.join("child-stderr.log"),
            );
            let status = child.kill_and_wait();
            assert!(!status.success());
            #[cfg(unix)]
            assert_eq!(status.signal(), Some(9));
            let mut recovered = EngineStore::open(&root, StoreOptions::default()).unwrap();
            let cut = recovered.published_commit();
            match phase {
                Phase::Prepared | Phase::BeforeAppend => assert_eq!(cut, old_cut),
                Phase::Written => assert!([old_cut, old_cut + 1].contains(&cut)),
                Phase::Synchronized | Phase::Published | Phase::Response => {
                    assert_eq!(cut, old_cut + 1)
                }
            }
            assert_lifecycle(&recovered, generation - u64::from(cut == old_cut));
            assert_eq!(recovered.base_snapshot().unwrap(), base);
            let receipt = success(recovered.apply_view_lifecycle(operation.clone()));
            assert_eq!(receipt.commit(), old_cut + 1);
            assert_eq!(
                success(recovered.apply_view_lifecycle(operation.clone())),
                receipt
            );
            assert_lifecycle(&recovered, generation);
            drop(recovered);
            let mut reopened = EngineStore::open(&root, StoreOptions::default()).unwrap();
            assert_lifecycle(&reopened, generation);
            assert_eq!(
                success(reopened.apply_view_lifecycle(operation.clone())),
                receipt
            );
            assert_eq!(reopened.published_commit(), old_cut + 1);
        }
    }
    eprintln!(
        "view lifecycle native owned SIGKILL boundaries: {}",
        2 * Phase::ALL.len()
    );
}

#[test]
fn owned_native_sigkill_at_each_commit_boundary_recovers_and_matches_independent_oracle() {
    #[cfg(unix)]
    use std::os::unix::process::ExitStatusExt;
    let executable = std::env::current_exe().unwrap();
    let build = format!("{:x}", Sha256::digest(fs::read(&executable).unwrap()));
    let mut client = oracle_support::OracleClient::new().unwrap();
    let mut reports = Vec::new();
    for phase in Phase::ALL {
        let temp = Temp::new();
        fs::write(
            temp.0.join("OWNED_TEST_DIRECTORY"),
            b"rowvane disposable native crash test",
        )
        .unwrap();
        let root = temp.0.join("db");
        let mut store =
            EngineStore::initialize(&root, id(INSTANCE), StoreOptions::default()).unwrap();
        populate(&mut store);
        assert_cut(&store);
        drop(store);
        let issued = serde_json::json!({"producer":PRODUCER,"sequence":"2","request":request(),"prior_acknowledged_commit":OLD_COMMIT.to_string()});
        let mut log = fs::File::create(temp.0.join("issued.json")).unwrap();
        log.write_all(&serde_json::to_vec(&issued).unwrap())
            .unwrap();
        log.sync_all().unwrap();
        drop(log);
        let mut child =
            Supervisor::launch(&executable, &root, phase, &temp.0.join("child-stderr.log"));
        let status = child.kill_and_wait();
        assert!(!status.success());
        #[cfg(unix)]
        assert_eq!(status.signal(), Some(9));
        let mut recovered = EngineStore::open(&root, StoreOptions::default()).unwrap();
        let cut = recovered.published_commit();
        match phase {
            Phase::Prepared | Phase::BeforeAppend => assert_eq!(cut, OLD_COMMIT),
            Phase::Written => assert!([OLD_COMMIT, NEW_COMMIT].contains(&cut)),
            Phase::Synchronized | Phase::Published | Phase::Response => assert_eq!(cut, NEW_COMMIT),
        }
        assert_oracle(&recovered, &mut client);
        let base_sha = format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&recovered.base_snapshot().unwrap()).unwrap())
        );
        let receipt = success(recovered.submit(&id(PRODUCER), 2, request()));
        assert_eq!(receipt.commit(), NEW_COMMIT);
        assert_cut(&recovered);
        let status = recovered.producer_status(&id(PRODUCER)).unwrap();
        assert_eq!(status.high_water_sequence, 2);
        let saved = success(recovered.submit(&id(PRODUCER), 2, request()));
        assert_eq!(saved, receipt);
        drop(recovered);
        let recovered = EngineStore::open(&root, StoreOptions::default()).unwrap();
        assert_eq!(recovered.published_commit(), NEW_COMMIT);
        assert_oracle(&recovered, &mut client);
        reports.push(serde_json::json!({"profile":"native-process-crash","seed":"fixed-atomic-update-delete-insert-v1","binary_sha256":build,"os":std::env::consts::OS,"architecture":std::env::consts::ARCH,"filesystem":supervisor::filesystem_name(&root),"boundary":phase.name(),"prior_acknowledged_commit":OLD_COMMIT.to_string(),"request_sequence":"2","request_acknowledged":phase==Phase::Response,"recovered_commit":cut.to_string(),"recovered_base_sha256":base_sha,"oracle":"match","retry_commit":NEW_COMMIT.to_string(),"power_loss_validated":false}));
    }
    let output = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../.tools/crash-artifacts");
    fs::create_dir_all(&output).unwrap();
    let report = output.join(format!("native-{}-{build}.json", std::process::id()));
    fs::write(&report, serde_json::to_vec_pretty(&reports).unwrap()).unwrap();
    eprintln!(
        "native process-crash boundaries:6; report {}",
        report.display()
    );
}
