//! Unit tests extracted from `src/runtime/capability.rs`.
//! Compiled via `#[path]` attribute — retains `super::` access to private items.

use super::*;
use crate::runtime::state::LmdbStore as StateStore;
use tempfile::tempdir;

fn runtime_with_store() -> (CapabilityRuntime, tempfile::TempDir) {
    let dir = tempdir().unwrap();
    let store = StateStore::open(dir.path()).unwrap();
    let runtime = CapabilityRuntime::new();
    runtime.install_store(store);
    (runtime, dir)
}

#[tokio::test]
async fn perform_store_put_get_roundtrip() {
    let (runtime, _dir) = runtime_with_store();

    let put = StoreReq::Put {
        key: b"hello".to_vec(),
        value: b"world".to_vec(),
    };
    assert_eq!(
        runtime
            .perform_store(put)
            .await
            .expect("put should succeed"),
        None
    );

    let get = StoreReq::Get {
        key: b"hello".to_vec(),
    };
    assert_eq!(
        runtime
            .perform_store(get)
            .await
            .expect("get should succeed"),
        Some(b"world".to_vec())
    );
}

#[tokio::test]
async fn perform_store_delete_removes_value() {
    let (runtime, _dir) = runtime_with_store();

    runtime
        .perform_store(StoreReq::Put {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
        })
        .await
        .unwrap();
    assert_eq!(
        runtime
            .perform_store(StoreReq::Delete { key: b"k".to_vec() })
            .await
            .expect("delete should succeed"),
        None
    );
    assert_eq!(
        runtime
            .perform_store(StoreReq::Get { key: b"k".to_vec() })
            .await
            .expect("get should succeed"),
        None
    );
}

#[tokio::test]
async fn perform_store_put_batch_is_visible_to_get() {
    let (runtime, _dir) = runtime_with_store();

    runtime
        .perform_store(StoreReq::PutBatch {
            entries: vec![
                (b"k1".to_vec(), b"v1".to_vec()),
                (b"k2".to_vec(), b"v2".to_vec()),
            ],
        })
        .await
        .unwrap();

    assert_eq!(
        runtime
            .perform_store(StoreReq::Get {
                key: b"k1".to_vec()
            })
            .await
            .expect("get k1 should succeed"),
        Some(b"v1".to_vec())
    );
    assert_eq!(
        runtime
            .perform_store(StoreReq::Get {
                key: b"k2".to_vec()
            })
            .await
            .expect("get k2 should succeed"),
        Some(b"v2".to_vec())
    );
}

#[tokio::test]
async fn perform_store_without_installed_store_returns_error() {
    let runtime = CapabilityRuntime::new();
    let err = runtime
        .perform_store(StoreReq::Get { key: b"k".to_vec() })
        .await
        .unwrap_err();
    assert!(
        matches!(&err, crate::common::ActantError::InvalidState(_)),
        "unexpected error: {err:?}"
    );
    assert!(err.to_string().contains("not installed"));
}
