//! Optional retained readiness executor; synchronous IAX client/server ABIs stay unchanged.

use crate::{
    async_driver::{DatagramPump, PeerDriver},
    client::{IaxPeer, IaxPeerObservation},
};
use std::{ffi::c_void, mem::size_of, ptr, sync::Arc};
use tokio::runtime::Runtime;

/// Bounded serialized peer turn. Zero continues; negative stops future turns.
pub type Step = unsafe extern "C" fn(*mut c_void) -> i32;

/// Snapshot of authoritative ingress candidates, before playout effects.
#[repr(C)]
pub struct RadioIngressObservation {
    /// Caller-supplied complete writable record size, at least 40.
    pub struct_size: u32,
    /// Record ABI one.
    pub abi_version: u32,
    /// Count of newly consumed linked explicit radio unkeys on this peer.
    pub explicit_unkey_serial: u64,
    /// Latest strictly advancing voice position in the negotiated unwrapped source units.
    pub voice_position: u64,
    /// Age of the original kernel receipt. u64::MAX means absent or out of range.
    pub voice_age_ns: u64,
    /// Explicit-unkey serial current when that voice datagram was admitted.
    pub voice_unkey_serial: u64,
    /// Optional suffix: accepted positive key's current unkey serial, or MAX.
    pub key_unkey_serial: u64,
}

/// Provenance of exactly one real decoded PCM result on the ordinary owner.
#[repr(C)]
pub struct RadioRenderedObservation {
    /// Complete caller-supplied writable record size, at least 40.
    pub struct_size: u32,
    /// Record ABI one.
    pub abi_version: u32,
    /// Immutable unwrapped source packet position in negotiated native units.
    pub position: u64,
    /// Age of that packet's genuine original receipt, MAX if unavailable.
    pub age_ns: u64,
    /// Explicit unkey serial current at this packet's actual wire admission.
    pub unkey_serial: u64,
    /// Sample count returned by the preceding ordinary poll, zero if no tag.
    pub frames: u64,
}

/// C-compatible asynchronous scheduling capability, version 1.
#[repr(C)]
pub struct AsyncDescriptor {
    /// Complete readable table size.
    pub struct_size: u32,
    /// Exact ABI identity, one.
    pub abi_version: u32,
    /// NUL-padded rptadv.iaxasync.
    pub capability: [u8; 16],
    /// Create one shared runtime for all connection tasks.
    pub runtime_create: unsafe extern "C" fn(*mut *mut c_void) -> i32,
    /// Release the control owner; registrations and listeners retain their own runtime owners.
    pub runtime_destroy: unsafe extern "C" fn(*mut c_void),
    /// Retain a stable callback context and exclusive peer use, once per peer.
    pub peer_attach: unsafe extern "C" fn(
        *mut c_void,
        *mut c_void,
        Option<Step>,
        *mut c_void,
        *mut *mut c_void,
    ) -> i32,
    /// Request stop without blocking, including from a callback.
    pub peer_stop: unsafe extern "C" fn(*mut c_void),
    /// Wait off-executor for final callback and receive-task completion.
    pub peer_detach: unsafe extern "C" fn(*mut c_void),
    /// Configure borrowed jitter capability once, before peer attachment.
    pub peer_configure_jitter: unsafe extern "C" fn(*mut c_void, *const c_void) -> i32,
    /// Enable independent listener routing on its off-executor control owner; repeat is a no-op.
    pub server_enable: unsafe extern "C" fn(*mut c_void, *mut c_void) -> i32,
    /// Copy diagnostics on the exclusive peer owner, never concurrently with media operations.
    pub peer_observe: unsafe extern "C" fn(*mut c_void, *mut IaxPeerObservation) -> i32,
    /// Signal-only wake; caller keeps the registration alive until return.
    pub peer_wake: unsafe extern "C" fn(*mut c_void),
    /// Owner-only relative deadline; u64::MAX clears, zero makes the next turn due.
    pub peer_set_deadline: unsafe extern "C" fn(*mut c_void, u64) -> i32,
    /// Optional per-call private G.711 jitter configuration before attachment.
    pub peer_configure_private_jitter:
        unsafe extern "C" fn(*mut c_void, *const c_void, u32, u32, u32) -> i32,
    /// Optional existing-context update on the private peer's serial owner.
    pub peer_set_private_jitter: unsafe extern "C" fn(*mut c_void, u32, u32, u32) -> i32,
    /// Optional delay update on the configured ordinary peer's exclusive owner.
    pub peer_set_ordinary_jitter: unsafe extern "C" fn(*mut c_void, u32, u32, u32) -> i32,
    /// Optional owner-only ingress observation; check the physical table size.
    pub peer_radio_ingress: unsafe extern "C" fn(*mut c_void, *mut RadioIngressObservation) -> i32,
    /// Optional owner-only opt-in and sample of actual rendered packet provenance.
    pub peer_radio_rendered:
        unsafe extern "C" fn(*mut c_void, *mut RadioRenderedObservation) -> i32,
}

static API: AsyncDescriptor = AsyncDescriptor {
    struct_size: size_of::<AsyncDescriptor>() as u32,
    abi_version: 1,
    capability: *b"rptadv.iaxasync\0",
    runtime_create,
    runtime_destroy,
    peer_attach,
    peer_stop,
    peer_detach,
    peer_configure_jitter,
    server_enable,
    peer_observe,
    peer_wake,
    peer_set_deadline,
    peer_configure_private_jitter,
    peer_set_private_jitter,
    peer_set_ordinary_jitter,
    peer_radio_ingress,
    peer_radio_rendered,
};

/// Return the immutable optional table. Retain this DSO through every detach.
#[unsafe(no_mangle)]
pub extern "C" fn rptadv_iax2_async_descriptor_v1() -> *const AsyncDescriptor {
    &API
}

struct Registration {
    // Declaration order keeps the runtime alive through both task destructors.
    driver: PeerDriver,
    pump: Option<DatagramPump>,
    _runtime: Arc<Runtime>,
}

impl Registration {
    fn stop(&self) {
        self.driver.stop();
        if let Some(pump) = &self.pump {
            pump.stop();
        }
    }
}
impl Drop for Registration {
    fn drop(&mut self) {
        self.stop();
    }
}

unsafe extern "C" fn runtime_create(output: *mut *mut c_void) -> i32 {
    let Some(output) = (unsafe { output.as_mut() }) else {
        return -1;
    };
    publish_runtime(
        output,
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("rpt-iax")
            .build(),
    )
}

fn publish_runtime(output: &mut *mut c_void, runtime: std::io::Result<Runtime>) -> i32 {
    *output = ptr::null_mut();
    let Ok(runtime) = runtime else {
        return -1;
    };
    *output = Box::into_raw(Box::new(Arc::new(runtime))).cast();
    0
}

unsafe extern "C" fn runtime_destroy(runtime: *mut c_void) {
    if !runtime.is_null() {
        unsafe {
            drop(Box::from_raw(runtime.cast::<Arc<Runtime>>()));
        }
    }
}

unsafe extern "C" fn peer_attach(
    runtime: *mut c_void,
    peer: *mut c_void,
    step: Option<Step>,
    context: *mut c_void,
    output: *mut *mut c_void,
) -> i32 {
    let Some(output) = (unsafe { output.as_mut() }) else {
        return -1;
    };
    *output = ptr::null_mut();
    let (Some(runtime), Some(step)) = (unsafe { runtime.cast::<Arc<Runtime>>().as_ref() }, step)
    else {
        return -1;
    };
    // This borrow ends before spawning: the callback owns all later peer access.
    let (wake, pump) = {
        let Some(peer) = (unsafe { peer.cast::<IaxPeer>().as_mut() }) else {
            return -1;
        };
        let remote = peer.remote_addr();
        let Ok((wake, source)) = peer.prepare_async_ingress(runtime.handle()) else {
            return -1;
        };
        (
            wake,
            source.map(|(socket, producer, owner)| {
                DatagramPump::from_socket(runtime.handle(), socket, remote, producer, Some(owner))
            }),
        )
    };
    let context = context as usize;
    let peer = peer as usize;
    let driver = PeerDriver::attach(runtime.handle(), wake, move || {
        // The host promises stable context and one registered owner through detach.
        // End each peer borrow before calling product code, which re-enters its API.
        unsafe { (*(peer as *const IaxPeer)).begin_turn() };
        if unsafe { step(context as *mut c_void) } < 0 {
            None
        } else {
            Some(unsafe { (*(peer as *const IaxPeer)).wait_state() })
        }
    });
    *output = Box::into_raw(Box::new(Registration {
        driver,
        pump,
        _runtime: Arc::clone(runtime),
    }))
    .cast();
    0
}

unsafe extern "C" fn peer_stop(registration: *mut c_void) {
    if let Some(registration) = unsafe { registration.cast::<Registration>().as_ref() } {
        registration.stop();
    }
}

unsafe extern "C" fn peer_wake(registration: *mut c_void) {
    if let Some(registration) = unsafe { registration.cast::<Registration>().as_ref() } {
        registration.driver.wake();
    }
}

unsafe extern "C" fn peer_set_deadline(peer: *mut c_void, wake_after_ns: u64) -> i32 {
    let Some(peer) = (unsafe { peer.cast::<IaxPeer>().as_mut() }) else {
        return -1;
    };
    peer.set_product_deadline(wake_after_ns).map_or(-1, |_| 0)
}

unsafe extern "C" fn peer_detach(registration: *mut c_void) {
    if let Some(active) = unsafe { registration.cast::<Registration>().as_ref() } {
        // Keep shared ownership while a callback may reenter peer_stop. Creating
        // the Box (and its exclusive destructor borrow) must wait for quiescence.
        active.stop();
        active.driver.wait();
        unsafe {
            drop(Box::from_raw(registration.cast::<Registration>()));
        }
    }
}

unsafe extern "C" fn peer_configure_jitter(peer: *mut c_void, descriptor: *const c_void) -> i32 {
    let Some(peer) = (unsafe { peer.cast::<IaxPeer>().as_mut() }) else {
        return -1;
    };
    match unsafe { peer.configure_jitter(descriptor) } {
        Ok(()) => 0,
        Err(_) => -1,
    }
}

unsafe extern "C" fn peer_configure_private_jitter(
    peer: *mut c_void,
    descriptor: *const c_void,
    minimum_ms: u32,
    initial_ms: u32,
    maximum_ms: u32,
) -> i32 {
    let Some(peer) = (unsafe { peer.cast::<IaxPeer>().as_mut() }) else {
        return -1;
    };
    match unsafe { peer.configure_private_jitter(descriptor, [minimum_ms, initial_ms, maximum_ms]) }
    {
        Ok(()) => 0,
        Err(_) => -1,
    }
}

unsafe extern "C" fn peer_set_private_jitter(
    peer: *mut c_void,
    minimum_ms: u32,
    initial_ms: u32,
    maximum_ms: u32,
) -> i32 {
    let Some(peer) = (unsafe { peer.cast::<IaxPeer>().as_mut() }) else {
        return -1;
    };
    peer.set_private_jitter([minimum_ms, initial_ms, maximum_ms])
        .map_or(-1, |()| 0)
}

unsafe extern "C" fn peer_set_ordinary_jitter(
    peer: *mut c_void,
    minimum_ms: u32,
    initial_ms: u32,
    maximum_ms: u32,
) -> i32 {
    let Some(peer) = (unsafe { peer.cast::<IaxPeer>().as_mut() }) else {
        return -1;
    };
    peer.set_ordinary_jitter([minimum_ms, initial_ms, maximum_ms])
        .map_or(-1, |()| 0)
}

unsafe extern "C" fn server_enable(runtime: *mut c_void, server: *mut c_void) -> i32 {
    let Some(runtime) = (unsafe { runtime.cast::<Arc<Runtime>>().as_ref() }) else {
        return -1;
    };
    unsafe { crate::ffi::server_enable_async(server, Arc::clone(runtime)) }
}

unsafe extern "C" fn peer_observe(peer: *mut c_void, output: *mut IaxPeerObservation) -> i32 {
    // The ABI-1 prefix stays valid; write no bytes beyond the caller's declared record.
    if output.is_null()
        || unsafe { output.cast::<u32>().read() } < 112
        || unsafe { output.cast::<u32>().add(1).read() } != 1
    {
        return -1;
    }
    let Some(peer) = (unsafe { peer.cast::<IaxPeer>().as_ref() }) else {
        return -1;
    };
    match peer.observe() {
        Ok(mut observation) => {
            let writable = (unsafe { output.cast::<u32>().read() } as usize)
                .min(size_of::<IaxPeerObservation>());
            observation.struct_size = writable as u32;
            unsafe {
                ptr::copy_nonoverlapping(
                    ptr::from_ref(&observation).cast::<u8>(),
                    output.cast(),
                    writable,
                );
            }
            0
        }
        Err(_) => -1,
    }
}

unsafe extern "C" fn peer_radio_ingress(
    peer: *mut c_void,
    output: *mut RadioIngressObservation,
) -> i32 {
    let prefix = std::mem::offset_of!(RadioIngressObservation, key_unkey_serial);
    if output.is_null()
        || (unsafe { output.cast::<u32>().read() } as usize) < prefix
        || unsafe { output.cast::<u32>().add(1).read() } != 1
    {
        return -1;
    }
    let Some(peer) = (unsafe { peer.cast::<IaxPeer>().as_ref() }) else {
        return -1;
    };
    let extent = if (unsafe { output.cast::<u32>().read() } as usize)
        >= size_of::<RadioIngressObservation>()
    {
        size_of::<RadioIngressObservation>()
    } else {
        prefix
    };
    let (explicit_unkey_serial, key_unkey_serial, voice) = peer.radio_ingress();
    let voice_age_ns = voice
        .and_then(|voice| std::time::Instant::now().checked_duration_since(voice.receipt.instant))
        .and_then(|age| u64::try_from(age.as_nanos()).ok())
        .unwrap_or(u64::MAX);
    let value = RadioIngressObservation {
        struct_size: extent as u32,
        abi_version: 1,
        explicit_unkey_serial,
        voice_position: voice.map_or(0, |voice| voice.position),
        voice_age_ns,
        voice_unkey_serial: voice.map_or(0, |voice| voice.unkey_serial),
        key_unkey_serial: key_unkey_serial.unwrap_or(u64::MAX),
    };
    unsafe {
        ptr::copy_nonoverlapping(ptr::from_ref(&value).cast::<u8>(), output.cast(), extent);
    }
    0
}

unsafe extern "C" fn peer_radio_rendered(
    peer: *mut c_void,
    output: *mut RadioRenderedObservation,
) -> i32 {
    if output.is_null()
        || unsafe { output.cast::<u32>().read() } < size_of::<RadioRenderedObservation>() as u32
        || unsafe { output.cast::<u32>().add(1).read() } != 1
    {
        return -1;
    }
    let Some(peer) = (unsafe { peer.cast::<IaxPeer>().as_mut() }) else {
        return -1;
    };
    let Ok(rendered) = peer.observe_radio_rendered() else {
        return -1;
    };
    let age_ns = rendered
        .and_then(|value| {
            std::time::Instant::now().checked_duration_since(value.packet.receipt.instant)
        })
        .and_then(|age| u64::try_from(age.as_nanos()).ok())
        .unwrap_or(u64::MAX);
    unsafe {
        output.write(RadioRenderedObservation {
            struct_size: size_of::<RadioRenderedObservation>() as u32,
            abi_version: 1,
            position: rendered.map_or(0, |value| value.packet.position),
            age_ns,
            unkey_serial: rendered.map_or(0, |value| value.packet.unkey_serial),
            frames: rendered.map_or(0, |value| value.frames.get() as u64),
        });
    }
    0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runtime_creation_failure_clears_output_without_publishing_an_owner() {
        let mut output = ptr::dangling_mut::<c_void>();
        assert_eq!(
            publish_runtime(
                &mut output,
                Err(std::io::Error::other("thread creation failed"))
            ),
            -1
        );
        assert!(output.is_null());
    }
}
