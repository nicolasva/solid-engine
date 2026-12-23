//! G3-b2-R1 (D1290): witnesses WI-P10, WI-P11, WI-P12 (partial), WI-P13, WI-P14. Prepared, NOT EXECUTED at this stage.
//! Each case distinguishes a runtime refusal from an unmet precondition (the setup `expect`s).
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::incarnation::file::{bind_recovery, establish};
use solid_engine_core::incarnation::{DirAuthority, GrantError};
use solid_engine_core::shard::Shard;
use solid_engine_core::{NackKind, PushRequest, Reservation};
use std::path::{Path, PathBuf};
use std::sync::Arc;

struct Root(PathBuf);
impl Root {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!("g3b2r1-prov-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(p.join("shard-0")).unwrap();
        Root(p)
    }
    fn shard_dir(&self) -> PathBuf {
        self.0.join("shard-0")
    }
}
impl Drop for Root {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn durable_cfg() -> Arc<Config> {
    let mut c = Config::default();
    c.storage.durability = Durability::Strict;
    Arc::new(c)
}

fn bound_shard(auth: &DirAuthority, dir: &Path) -> Shard {
    let mut s = Shard::new(0, durable_cfg());
    bind_recovery(auth, dir, &mut s).expect("précondition : liaison au contexte de récupération");
    s
}

fn req(id: u128) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 3,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![1],
    }
}

/// WI-P10: legitimate grant of storage A, same shard number, presented to the shard of storage B.
#[test]
fn wi_p10_grant_from_foreign_storage_is_refused() {
    let (a, b) = (Root::new("p10a"), Root::new("p10b"));
    let (auth_a, auth_b) = (
        DirAuthority::acquire(&a.0).unwrap(),
        DirAuthority::acquire(&b.0).unwrap(),
    );
    let shard_a = bound_shard(&auth_a, &a.shard_dir());
    let mut shard_b = bound_shard(&auth_b, &b.shard_dir());
    let (grant_a, _) = establish(&auth_a, &a.shard_dir(), &shard_a)
        .expect("précondition : établissement légitime de A");
    // Both shards are empty: NotAboveState would be satisfied; only provenance must refuse.
    assert!(
        grant_a.incarnation() > shard_b.max_fence_incarnation(),
        "précondition : NotAboveState satisfait"
    );
    assert_eq!(
        shard_b.establish_incarnation(grant_a),
        Err(GrantError::ForeignShardInstance)
    );
    assert_eq!(shard_b.incarnation(), 0);
    // Authority A can neither establish for the shard bound to B, nor write into B's directory.
    assert!(establish(&auth_a, &b.shard_dir(), &shard_b).is_err());
    assert!(establish(&auth_b, &a.shard_dir(), &shard_b).is_err());
}

/// WI-P10 (variant): same Shard object, authority different from that of its recovery.
#[test]
fn wi_p10b_grant_from_other_authority_for_same_shard_object_is_refused() {
    let (a, b) = (Root::new("p10ba"), Root::new("p10bb"));
    let (auth_a, auth_b) = (
        DirAuthority::acquire(&a.0).unwrap(),
        DirAuthority::acquire(&b.0).unwrap(),
    );
    let shard = bound_shard(&auth_a, &a.shard_dir());
    let err = establish(&auth_b, &b.shard_dir(), &shard).unwrap_err();
    assert!(format!("{err:?}").contains("non lié"), "{err:?}");
}

/// WI-P11: Shard fabricated empty (unbound) or understated state facing a directory that contains state.
#[test]
fn wi_p11_artificially_minored_evidence_is_refused() {
    let r = Root::new("p11");
    let auth = DirAuthority::acquire(&r.0).unwrap();
    std::fs::write(
        r.shard_dir().join("wal-00000000000000000001.log"),
        [0u8; 64],
    )
    .unwrap();
    let unbound = Shard::new(0, durable_cfg());
    assert!(
        establish(&auth, &r.shard_dir(), &unbound).is_err(),
        "shard non lié refusé"
    );
    // Bound but empty, INCARNATION absent, non-empty directory: refusal (unattested migration). Precondition: variable absent.
    assert!(
        std::env::var("SOLID_ENGINE_INCARNATION_MIGRATE").is_err(),
        "précondition : migration non attestée"
    );
    let bound = bound_shard(&auth, &r.shard_dir());
    assert!(
        establish(&auth, &r.shard_dir(), &bound).is_err(),
        "had_state observé dans le répertoire, non fourni"
    );
    assert!(
        !r.shard_dir().join("INCARNATION").exists(),
        "aucun fichier écrit en cas de refus"
    );
}

/// WI-P12 (partial, core): exclusivity lasts as long as the authority lives; the grant does not extend it.
#[test]
fn wi_p12_authority_holds_exclusivity_until_dropped() {
    let r = Root::new("p12");
    let auth = DirAuthority::acquire(&r.0).unwrap();
    assert_eq!(
        DirAuthority::acquire(&r.0).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    let shared = Arc::new(auth);
    let held = shared.clone();
    drop(shared);
    assert!(
        DirAuthority::acquire(&r.0).is_err(),
        "une référence restante maintient le verrou"
    );
    drop(held);
    DirAuthority::acquire(&r.0).expect("verrou libéré après la dernière référence");
}

/// WI-P13: aliases (symbolic link, `..`) and attachment to the context.
#[cfg(unix)]
#[test]
fn wi_p13_directory_aliases_are_resolved_not_compared_lexically() {
    let (a, b) = (Root::new("p13a"), Root::new("p13b"));
    let auth = DirAuthority::acquire(&a.0).unwrap();
    std::os::unix::fs::symlink(a.shard_dir(), a.0.join("alias")).unwrap();
    std::os::unix::fs::symlink(b.shard_dir(), a.0.join("escape")).unwrap();
    // Legitimate alias: same canonical directory, establishment in shard-0.
    let mut s = Shard::new(0, durable_cfg());
    bind_recovery(&auth, &a.0.join("alias"), &mut s)
        .expect("alias vers un enfant direct de la racine");
    let dotted = a.0.join("shard-0").join("..").join("shard-0");
    let (g, _) = establish(&auth, &dotted, &s).expect("composant parent résolu");
    assert!(a.shard_dir().join("INCARNATION").exists());
    s.establish_incarnation(g).unwrap();
    // Escape via symbolic link to another storage: refusal, despite a lexical prefix under the root.
    let mut t = Shard::new(0, durable_cfg());
    assert!(bind_recovery(&auth, &a.0.join("escape"), &mut t).is_err());
    assert!(!b.shard_dir().join("INCARNATION").exists());
    // Root itself or grandchild: only the root level / direct child is admitted.
    std::fs::create_dir_all(a.shard_dir().join("deep")).unwrap();
    assert!(bind_recovery(
        &auth,
        &a.shard_dir().join("deep"),
        &mut Shard::new(0, durable_cfg())
    )
    .is_err());
}

/// WI-P14: no external business mutation before (durable) establishment; Memory control.
#[test]
fn wi_p14_business_mutations_refused_before_establishment() {
    let mut s = Shard::new(0, durable_cfg());
    let res = Reservation {
        job_id: 1,
        reservation_id: 1,
        fencing_token: 1,
    };
    let refused =
        |e: solid_engine_core::EngineError| assert_eq!(e.message, "shard_not_established", "{e:?}");
    refused(s.push(req(1), 10).unwrap_err());
    refused(s.claim(1, 100, 10).unwrap_err());
    refused(s.ack(res, 10).unwrap_err());
    refused(s.nack(res, NackKind::Fail, 10).unwrap_err());
    refused(s.extend_lease(res, 100, 10).unwrap_err());
    refused(s.cancel(1, 10).unwrap_err());
    assert!(s.is_empty(), "aucune mutation");
    // Control: Memory stays operational without a durable grant.
    let mut m = Shard::new(0, Arc::new(Config::default()));
    m.push(req(1), 10).unwrap();
    m.cancel(1, 11).unwrap();
}
