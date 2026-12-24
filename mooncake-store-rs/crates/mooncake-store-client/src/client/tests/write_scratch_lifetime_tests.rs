use std::ffi::c_void;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use mooncake_store_core::{ClientLifecycleState, Result, SegmentName, StoreError};
use mooncake_store_rs_metadata::InMemoryMetadataBackend;
use mooncake_store_rs_transport::{SegmentInfo, TransferProgress, TransferRequest, TransferStatus};
use mooncake_store_test_utils::transport::TestTransport;
use parking_lot::{Condvar, Mutex};

use crate::transport::StoreTransport;
use crate::{
    BandwidthShaping, MooncakeCompatibilityFacade, PlacementPlanner, PutRequest, StoreClient,
    StoreClientBuilder,
};

use super::{
    storage_config_with_bytes, storage_config_with_layout, test_future_expiry_ms,
    ReplicaWriteTarget,
};

const SCRATCH_BYTES: usize = 256;

#[derive(Clone, Copy, PartialEq)]
enum DelayPoint {
    Submit,
    Completion,
    Free,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum FailurePoint {
    Register,
    Allocate,
    Submit,
    Poll,
    Timeout,
    Free,
}

#[derive(Default)]
struct Gate {
    state: Mutex<(bool, bool)>,
    changed: Condvar,
}

impl Gate {
    fn pause(&self) {
        let mut state = self.state.lock();
        state.0 = true;
        self.changed.notify_all();
        while !state.1 {
            let timeout = self.changed.wait_for(&mut state, Duration::from_secs(10));
            assert!(
                !timeout.timed_out() || state.1,
                "test did not release the delayed transfer"
            );
        }
    }

    fn wait_until_paused(&self) -> bool {
        let mut state = self.state.lock();
        while !state.0 {
            if self
                .changed
                .wait_for(&mut state, Duration::from_secs(10))
                .timed_out()
                && !state.0
            {
                return false;
            }
        }
        true
    }

    fn release(&self) {
        self.state.lock().1 = true;
        self.changed.notify_all();
    }
}

struct DelayedTransport {
    inner: TestTransport,
    point: DelayPoint,
    armed: AtomicBool,
    delay_calls: AtomicUsize,
    delay_calls_to_skip: AtomicUsize,
    gate: Arc<Gate>,
    failure: Mutex<Option<FailurePoint>>,
    batch_allocations: AtomicUsize,
}

impl DelayedTransport {
    fn pause_once(&self, point: DelayPoint) {
        if self.point == point
            && self.delay_calls.fetch_add(1, Ordering::SeqCst)
                == self.delay_calls_to_skip.load(Ordering::SeqCst)
            && self.armed.swap(false, Ordering::SeqCst)
        {
            self.gate.pause();
        }
    }
}

impl StoreTransport for DelayedTransport {
    fn segment_name(&self) -> Result<String> {
        self.inner.segment_name()
    }

    fn rpc_server_address(&self) -> Result<(String, u16)> {
        self.inner.rpc_server_address()
    }

    fn open_segment(&self, name: &str) -> Result<u64> {
        self.inner.open_segment(name)
    }

    fn close_segment(&self, handle: u64) -> Result<()> {
        self.inner.close_segment(handle)
    }

    fn get_segment_info(&self, handle: u64) -> Result<SegmentInfo> {
        self.inner.get_segment_info(handle)
    }

    fn allocate_memory(&self, size: usize, location: &str) -> Result<*mut c_void> {
        self.inner.allocate_memory(size, location)
    }

    fn free_memory(&self, addr: *mut c_void) -> Result<()> {
        self.inner.free_memory(addr)
    }

    fn max_registration_bytes(&self) -> Option<usize> {
        self.inner.max_registration_bytes()
    }

    fn register_memory(&self, addr: *mut c_void, size: usize) -> Result<()> {
        if *self.failure.lock() == Some(FailurePoint::Register) {
            return Err(StoreError::Transport(
                "injected registration failure".into(),
            ));
        }
        self.inner.register_memory(addr, size)
    }

    fn unregister_memory(&self, addr: *mut c_void, size: usize) -> Result<()> {
        self.inner.unregister_memory(addr, size)
    }

    fn allocate_batch(&self, size: usize) -> Result<u64> {
        self.batch_allocations.fetch_add(1, Ordering::SeqCst);
        if *self.failure.lock() == Some(FailurePoint::Allocate) {
            return Err(StoreError::Transport("injected allocation failure".into()));
        }
        self.inner.allocate_batch(size)
    }

    fn free_batch(&self, batch: u64) -> Result<()> {
        self.pause_once(DelayPoint::Free);
        self.inner.free_batch(batch)?;
        if *self.failure.lock() == Some(FailurePoint::Free) {
            return Err(StoreError::Transport("injected cleanup failure".into()));
        }
        Ok(())
    }

    fn submit(&self, batch: u64, requests: &[TransferRequest]) -> Result<()> {
        // Consume the source only after another PUT has had a chance to stage
        // its payload. The default TestTransport copies synchronously and
        // otherwise hides reuse of a released scratch reservation.
        self.pause_once(DelayPoint::Submit);
        if *self.failure.lock() == Some(FailurePoint::Submit) {
            return Err(StoreError::Transport("injected submit failure".into()));
        }
        self.inner.submit(batch, requests)
    }

    fn task_status(&self, batch: u64, task: usize) -> Result<TransferProgress> {
        self.inner.task_status(batch, task)
    }

    fn overall_status(&self, batch: u64) -> Result<TransferProgress> {
        self.pause_once(DelayPoint::Completion);
        match *self.failure.lock() {
            Some(FailurePoint::Poll) => {
                return Err(StoreError::Transport("injected poll failure".into()))
            }
            Some(FailurePoint::Timeout) => {
                return Ok(TransferProgress {
                    status: TransferStatus::Pending,
                    transferred_bytes: 0,
                })
            }
            _ => {}
        }
        self.inner.overall_status(batch)
    }
}

fn clients(point: DelayPoint) -> (StoreClient, StoreClient, Arc<DelayedTransport>) {
    clients_with_metadata(point, Arc::new(InMemoryMetadataBackend::new()))
}

fn clients_with_metadata(
    point: DelayPoint,
    metadata: Arc<InMemoryMetadataBackend>,
) -> (StoreClient, StoreClient, Arc<DelayedTransport>) {
    let base_transport = TestTransport::new("scratch-owner-segment");
    let gate = Arc::new(Gate::default());
    let transport = Arc::new(DelayedTransport {
        inner: base_transport.peer("scratch-writer-segment"),
        point,
        armed: AtomicBool::new(true),
        delay_calls: AtomicUsize::new(0),
        delay_calls_to_skip: AtomicUsize::new(0),
        gate: gate.clone(),
        failure: Mutex::new(None),
        batch_allocations: AtomicUsize::new(0),
    });
    let owner = StoreClientBuilder::new(metadata.clone(), "scratch-owner")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .segment_name("scratch-owner-segment")
        .transport(Arc::new(base_transport))
        .local_memory(storage_config_with_bytes(4096))
        .build(test_future_expiry_ms())
        .unwrap();
    owner.register_local_memory().unwrap();
    let writer = StoreClientBuilder::new(metadata.clone(), "scratch-writer")
        .state(ClientLifecycleState::Active)
        .label("storage", "false")
        .segment_name("scratch-writer-segment")
        .transport(transport.clone())
        .local_memory(storage_config_with_layout(0, SCRATCH_BYTES, 1))
        .routed_writes(
            PlacementPlanner::new(metadata).require_label("storage", "true"),
            1,
        )
        .bandwidth_shaping(BandwidthShaping::new().max_remote_batch_burst_items(1))
        .request_timeout(Duration::from_secs(15))
        .build(test_future_expiry_ms())
        .unwrap();
    writer.register_local_memory().unwrap();
    (owner, writer, transport)
}

fn overlapping_puts(point: DelayPoint, split_transfers: bool, delay_calls_to_skip: usize) {
    let (owner, writer, transport) = clients(point);
    let gate = &transport.gate;
    transport
        .delay_calls_to_skip
        .store(delay_calls_to_skip, Ordering::SeqCst);
    // Change the request split cap after registration so the scratch pool is
    // still a single region; the 64-byte payload spans four transfer requests.
    if split_transfers {
        transport.inner.set_max_registration_bytes(Some(16));
    }
    let first = [0x31; 64];
    let second = [0xa7; 64];
    let (paused, paused_batches, reserved, first_result, second_result) =
        std::thread::scope(|scope| {
            let first_write = scope.spawn(|| writer.put("first", &first));
            let paused = gate.wait_until_paused();
            let paused_batches = transport.inner.submitted_batch_sizes().len();
            let reserved = writer
                .state
                .lock()
                .memory_ref()
                .unwrap()
                .plan_scratch(&[SCRATCH_BYTES])
                .is_err();
            let second_result = writer.put("second", &second);
            gate.release();
            (
                paused,
                paused_batches,
                reserved,
                first_write.join().unwrap(),
                second_result,
            )
        });
    assert!(paused, "first PUT must reach the controlled delay");
    first_result.expect("first PUT should complete");
    second_result.expect("second PUT should complete while the first is delayed");
    // The synthetic split cap must not change the owner's view of the memory
    // registered before the test enabled request splitting.
    transport.inner.set_max_registration_bytes(None);
    assert_eq!(owner.get("first").unwrap(), first);
    assert_eq!(owner.get("second").unwrap(), second);
    assert!(
        reserved,
        "in-flight PUT must retain its scratch reservation"
    );
    writer
        .state
        .lock()
        .memory_ref()
        .unwrap()
        .plan_scratch(&[SCRATCH_BYTES])
        .expect("completed writes must release all scratch space");
    if split_transfers {
        assert_eq!(paused_batches, delay_calls_to_skip + 1);
        assert!(transport.inner.submitted_batch_sizes().len() >= 8);
    }
}

#[test]
fn concurrent_remote_put_keeps_scratch_until_submit_consumes_it() {
    overlapping_puts(DelayPoint::Submit, false, 0);
}

#[test]
fn concurrent_remote_put_keeps_scratch_until_completion() {
    overlapping_puts(DelayPoint::Completion, false, 0);
}

#[test]
fn chunked_remote_put_keeps_scratch_through_batch_cleanup() {
    overlapping_puts(DelayPoint::Free, true, 0);
}

#[test]
fn chunked_remote_put_keeps_scratch_through_final_batch_cleanup() {
    // Four 16-byte chunks: allow the first three to finish before pausing the
    // final cleanup and trying to reuse the scratch pool from another PUT.
    overlapping_puts(DelayPoint::Free, true, 3);
}

#[test]
fn remote_put_releases_scratch_on_error_return() {
    // This transport does not leave asynchronous I/O behind: even its timeout
    // mode has already copied the payload. This checks reservation cleanup,
    // not the native engines' deferred-cleanup/timeout safety contract.
    for (failure, expected) in [
        (FailurePoint::Allocate, "injected allocation failure"),
        (FailurePoint::Submit, "injected submit failure"),
        (FailurePoint::Poll, "injected poll failure"),
        (FailurePoint::Timeout, "stalled"),
        (FailurePoint::Free, "injected cleanup failure"),
    ] {
        let (owner, mut writer, transport) = clients(DelayPoint::Submit);
        transport.armed.store(false, Ordering::SeqCst);
        writer.transfer_stall_timeout = Duration::from_millis(5);
        let target = ReplicaWriteTarget {
            storage_runtime: owner.runtime_id().clone(),
            segment_name: SegmentName::new("scratch-owner-segment"),
            transport_endpoint: None,
            target_chunks: Vec::new(),
        };
        let reservation = owner
            .allocator
            .lock()
            .reserve_any(owner.runtime_id(), 64)
            .unwrap();
        *transport.failure.lock() = Some(failure);
        let error = writer
            .write_reserved_replicas(&[target], &[reservation], &[7; 64], None)
            .expect_err("the injected transfer failure should reach the caller")
            .error;
        assert!(
            matches!(&error, StoreError::Transport(message) if message.contains(expected)),
            "expected {failure:?}, got {error:?}"
        );
        *transport.failure.lock() = None;
        writer
            .state
            .lock()
            .memory_ref()
            .unwrap()
            .plan_scratch(&[SCRATCH_BYTES])
            .expect("an error return must release its scratch reservation");
        assert!(transport.inner.state.lock().live_batches.is_empty());
    }
}

#[test]
fn registered_remote_put_does_not_reserve_scratch() {
    let (owner, writer, transport) = clients(DelayPoint::Submit);
    transport.armed.store(false, Ordering::SeqCst);
    let scratch = writer
        .state
        .lock()
        .memory_ref()
        .unwrap()
        .plan_scratch(&[SCRATCH_BYTES])
        .unwrap();
    let mut payload = [0x53; 64];
    writer
        .register_buffer(payload.as_mut_ptr().cast(), payload.len())
        .unwrap();
    let result = writer.put_from("registered", payload.as_ptr().cast(), payload.len());
    writer
        .unregister_buffer(payload.as_mut_ptr().cast(), payload.len())
        .unwrap();
    result.expect("registered sources should work with no available scratch space");
    assert_eq!(owner.get("registered").unwrap(), payload);
    drop(scratch);
}

#[test]
fn staged_batch_put_scratch_exhaustion_keeps_owner_healthy() {
    let (owner, writer, transport) = clients(DelayPoint::Submit);
    transport.armed.store(false, Ordering::SeqCst);
    let oversized = [1; SCRATCH_BYTES + 1];
    let error = writer
        .batch_put(&[PutRequest::new("too-large", &oversized)])
        .unwrap_err();
    assert!(matches!(error, StoreError::Allocator(_)), "{error}");
    assert!(!writer.runtime_is_suspect(owner.runtime_id()));
    assert!(writer.query_route("too-large").unwrap().is_none());
    assert!(transport.inner.submitted_batch_sizes().is_empty());
}

fn check_local_batch_failure(batch: bool, failure: FailurePoint, expected: &str) {
    let (owner, writer, transport) = clients(DelayPoint::Submit);
    transport.armed.store(false, Ordering::SeqCst);
    let payload = [0x5a; SCRATCH_BYTES];
    let put = || {
        if batch {
            writer
                .batch_put(&[PutRequest::new("retry", &payload)])
                .map(|_| ())
        } else {
            writer.put("retry", &payload).map(|_| ())
        }
    };
    let initial = owner.allocator.lock().usage_bytes();
    *transport.failure.lock() = Some(failure);
    let error = put().expect_err("local batch management failure should fail PUT");
    let submissions = transport.inner.submitted_batch_sizes();
    match failure {
        FailurePoint::Allocate => assert!(submissions.is_empty()),
        FailurePoint::Free => assert_eq!(submissions, [1]),
        _ => unreachable!(),
    }
    assert!(!writer.runtime_is_suspect(owner.runtime_id()), "{error}");
    assert!(
        matches!(&error, StoreError::Transport(msg) if msg == expected),
        "{error}"
    );
    assert!(writer.query_route("retry").unwrap().is_none());
    assert_eq!(owner.allocator.lock().usage_bytes(), initial);

    // Reusing the entire scratch window must work without waiting for a new lease.
    *transport.failure.lock() = None;
    put().unwrap();
    assert_eq!(owner.get("retry").unwrap(), payload);
}

#[test]
fn staged_put_local_batch_allocation_failure_keeps_owner_healthy() {
    check_local_batch_failure(false, FailurePoint::Allocate, "injected allocation failure");
}

#[test]
fn staged_batch_put_local_batch_allocation_failure_keeps_owner_healthy() {
    check_local_batch_failure(true, FailurePoint::Allocate, "injected allocation failure");
}

#[test]
fn staged_put_local_batch_cleanup_failure_keeps_owner_healthy() {
    for batch in [false, true] {
        check_local_batch_failure(batch, FailurePoint::Free, "injected cleanup failure");
    }
}

fn check_local_get_failure(size: usize, registered: bool, failure: FailurePoint) {
    let (owner, mut reader, transport) = clients(DelayPoint::Submit);
    transport.armed.store(false, Ordering::SeqCst);
    let payload = vec![0x5a; size];
    owner.put("read", &payload).unwrap();
    reader.request_timeout_override = Some(Duration::from_millis(100));
    let mut dst = vec![0; size];
    let ptr = dst.as_mut_ptr().cast();
    if registered {
        reader.register_buffer(ptr, size).unwrap();
    }
    let original = transport.inner.state.lock().registered_memory.clone();
    let allocations = transport.batch_allocations.load(Ordering::SeqCst);
    *transport.failure.lock() = Some(failure);
    let error = reader.get_into("read", &mut dst).unwrap_err();
    let expected = match failure {
        FailurePoint::Allocate => "injected allocation failure",
        FailurePoint::Free => "injected cleanup failure",
        FailurePoint::Register => "injected registration failure",
        _ => unreachable!(),
    };
    assert!(error.to_string().contains(expected), "{error}");
    assert_eq!(transport.inner.state.lock().registered_memory, original);
    assert_eq!(
        reader.state.lock().buffer_is_registered(ptr, size),
        registered
    );
    assert_eq!(
        transport.batch_allocations.load(Ordering::SeqCst) - allocations,
        usize::from(failure != FailurePoint::Register),
        "local GET failure must not trigger per-key retries"
    );
    assert!(!reader.runtime_is_suspect(owner.runtime_id()));
    *transport.failure.lock() = None;
    assert_eq!(reader.get_into("read", &mut dst).unwrap(), size);
    assert_eq!(dst, payload);
    if registered {
        reader.unregister_buffer(ptr, size).unwrap();
    }
}

#[test]
fn staged_get_local_batch_failure_does_not_retry() {
    for failure in [FailurePoint::Allocate, FailurePoint::Free] {
        check_local_get_failure(64, false, failure);
    }
}

#[test]
fn registered_get_local_batch_failure_does_not_retry() {
    for failure in [FailurePoint::Allocate, FailurePoint::Free] {
        check_local_get_failure(64, true, failure);
    }
}

#[test]
fn direct_get_cleans_up_temporary_registration_on_failure() {
    for failure in [
        FailurePoint::Allocate,
        FailurePoint::Free,
        FailurePoint::Register,
    ] {
        check_local_get_failure(SCRATCH_BYTES + 1, false, failure);
    }
}

#[test]
fn request_deadline_does_not_quarantine_put_owner() {
    let (owner, mut writer, transport) = clients(DelayPoint::Completion);
    transport.armed.store(false, Ordering::SeqCst);
    writer.request_timeout_override = Some(Duration::from_millis(20));
    *transport.failure.lock() = Some(FailurePoint::Timeout);
    let error = writer.put("deadline", &[7; 64]).unwrap_err();
    assert!(!writer.runtime_is_suspect(owner.runtime_id()), "{error}");
    assert!(error.to_string().contains("request deadline"), "{error}");
}

#[test]
fn local_get_failure_does_not_switch_or_prune_replicas() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let (owner, mut reader, transport) =
        clients_with_metadata(DelayPoint::Submit, metadata.clone());
    transport.armed.store(false, Ordering::SeqCst);
    let peer = super::publish_storage_node(
        &metadata,
        &Arc::new(transport.inner.peer("scratch-peer")),
        "second-owner",
        "second-segment",
        "pool-a",
    );
    super::wait_for_runtime_visibility(&reader, &peer);
    let mut payload = [4u8; SCRATCH_BYTES + 1];
    let ptr = payload.as_mut_ptr().cast();
    reader.register_buffer(ptr, payload.len()).unwrap();
    let route = reader
        .put_from_with_policy(
            "replicated",
            ptr,
            payload.len(),
            &crate::ReplicationPolicy::new().replica_count(2),
        )
        .unwrap();
    reader.unregister_buffer(ptr, payload.len()).unwrap();
    assert_eq!(route.replicas.len(), 2);
    reader.request_timeout_override = Some(Duration::from_millis(100));
    *transport.failure.lock() = Some(FailurePoint::Allocate);
    let err = reader.get("replicated").unwrap_err();
    assert!(!reader.runtime_is_suspect(owner.runtime_id()));
    assert!(!reader.runtime_is_suspect(&peer));
    assert!(
        err.to_string().contains("injected allocation failure"),
        "{err}"
    );
    assert_eq!(reader.query_route("replicated").unwrap().unwrap(), route);
    *transport.failure.lock() = None;
    assert_eq!(reader.get("replicated").unwrap(), payload);
}

#[test]
fn range_get_reports_local_batch_cleanup_errors() {
    let (owner, reader, transport) = clients(DelayPoint::Submit);
    transport.armed.store(false, Ordering::SeqCst);
    owner.put("range", b"abcdef").unwrap();
    let mut dst = [0u8; 3];
    reader
        .register_buffer(dst.as_mut_ptr().cast(), dst.len())
        .unwrap();
    *transport.failure.lock() = Some(FailurePoint::Free);
    let result =
        unsafe { reader.get_into_range("default", "range", dst.as_mut_ptr(), dst.len(), 0, 1, 3) };
    reader
        .unregister_buffer(dst.as_mut_ptr().cast(), dst.len())
        .unwrap();
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("injected cleanup failure"));
    assert!(!reader.runtime_is_suspect(owner.runtime_id()));
}

#[test]
fn multi_buffer_get_does_not_replay_local_batch_failures() {
    let (owner, mut reader, transport) = clients(DelayPoint::Submit);
    reader.request_timeout_override = Some(Duration::from_millis(100));
    transport.armed.store(false, Ordering::SeqCst);
    owner.put("multi", b"abcdef").unwrap();
    let mut dst = [0u8; 6];
    reader
        .register_buffer(dst.as_mut_ptr().cast(), dst.len())
        .unwrap();
    *transport.failure.lock() = Some(FailurePoint::Free);
    let before = transport.batch_allocations.load(Ordering::SeqCst);
    let (a, b) = dst.split_at_mut(3);
    let result = reader.batch_get_into_multi_buffers(&mut [crate::MultiBufferGetRequest::new(
        "multi",
        &mut [a, b],
    )]);
    reader
        .unregister_buffer(dst.as_mut_ptr().cast(), dst.len())
        .unwrap();
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("injected cleanup failure"));
    assert_eq!(
        transport.batch_allocations.load(Ordering::SeqCst) - before,
        1
    );
    assert!(!reader.runtime_is_suspect(owner.runtime_id()));
}
