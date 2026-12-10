//! Core's own steps that a World cannot reach through the replicator.

use ursula_headers::ClusterId;

use super::*;
use crate::codec::marker;
use crate::materialize::tests::lazy::PATH;
use crate::materialize::tests::lazy::owner_spec;
use crate::materialize::tests::lazy::run_core;
use crate::materialize::tests::lazy::salvage_head;
use crate::materialize::tests::lazy::sparse_pending;
use crate::testdir::TempDir;
use crate::wire::Method;

// A takeover's rebuild that salvages a sparse generation (the replicator asks for it when a
// re-keyed takeover's reconcile meets a foreign commit where its pending one should be). The
// rebuild's build carries the open's deadline from its NewBuild; its salvage request never
// answers, so the hydration ends at its cutoff, halfway to the deadline, the late answer is
// dropped, and the build publishes an incomplete salvage before the deadline.
#[test]
fn a_takeovers_rebuild_ends_its_salvage_at_the_cutoff_and_publishes_before_the_deadline() {
    let dir = TempDir::new("rebuild-cutoff");
    let (mut server, _image, offset, root, lazy) = sparse_pending(&dir);
    let salvages = root.path().to_owned();
    let lineage = lazy.m.generation.lineage;
    let pending = lazy.m.recovered.pending()[0].id.position;
    drop(lazy);
    drop(root);
    let deadline = 30_000;
    let spec = owner_spec(dir.path(), deadline);
    let activation = spec.activation;
    let mut core = Core::new([1; 32]);
    let mut now = 0;
    let ios = core.open(OpenId(1), spec, now);
    // The takeover's claim never answers: its binding stays opening, its generation ready.
    let ready = |core: &mut Core| {
        core.bindings.iter().find_map(|(id, b)| {
            matches!(&b.stage, Stage::Opening {
                local: Local::Ready(_),
                ..
            })
            .then_some(*id)
        })
    };
    let claims = run_core(
        &mut core,
        &mut server,
        ios,
        &mut now,
        |request| request.method == Method::Post,
        |core| ready(core).is_some(),
    );
    assert!(!claims.is_empty());
    let binding = ready(&mut core).unwrap();
    let mut ios = Vec::new();
    core.execute(
        binding,
        vec![Action::Rebuild {
            discard_from: Some(pending),
            salvage: true,
            to: offset,
            epoch: Epoch::try_from(2).unwrap(),
            activation,
            incarnation: server.token(PATH).unwrap(),
            cluster_id: ClusterId::new("cluster").unwrap(),
        }],
        now,
        &mut ios,
    );
    let [
        Io::Disk(DiskIo {
            job: DiskJob::NewBuild(job),
            ..
        }),
    ] = ios.as_slice()
    else {
        panic!("one NewBuild: {ios:?}");
    };
    assert_eq!(job.deadline_ms, Some(deadline));
    let mut salvage = salvage_head();
    let held = run_core(
        &mut core,
        &mut server,
        ios,
        &mut now,
        |request| request.method == Method::Post || salvage(request),
        |_| {
            crate::salvage::list(&salvages).is_ok_and(|s| {
                s.iter()
                    .any(|s| s.manifest.state == crate::salvage::State::Complete)
            })
        },
    );
    assert!(now < deadline, "published at {now}");
    assert!(now >= deadline / 2, "published at {now}, before the cutoff");
    let [late] = held
        .iter()
        .filter(|io| io.request.method == Method::Head)
        .collect::<Vec<_>>()[..]
    else {
        panic!("one salvage HEAD held: {held:?}");
    };
    assert!(!core.ios.contains_key(&late.id), "its owner dropped");
    let answered = core.completed(
        late.id,
        server.handle(PATH, &late.request).received(&late.request),
        now,
    );
    assert!(answered.is_empty(), "{answered:?}");
    let salvages = crate::salvage::list(&salvages).unwrap();
    let [saved] = salvages.as_slice() else {
        panic!("one salvage: {salvages:?}");
    };
    assert!(!saved.manifest.plain);
    assert_eq!(saved.manifest.absent_pages, 1);
    let bytes = std::fs::read(saved.dir.join("db")).unwrap();
    assert!(marker::is_marked(&bytes[..marker::LEN], lineage));
}
