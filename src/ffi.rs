//! Versioned C boundary for provider-backed standalone IAX2 media.

use crate::{
    client::{DialError, DialOptions, IaxPeer, IaxPeerEvent, MediaSend},
    codec::providers::{CodecCatalog, EncodeResultRaw, ProfileId, ProviderSelection},
    formats::FormatCatalog,
};
use std::{
    ffi::{CStr, c_char, c_void},
    mem::size_of,
    net::SocketAddr,
    panic::{AssertUnwindSafe, catch_unwind},
    path::PathBuf,
    ptr, slice, str,
    sync::{Arc, Mutex},
    time::Duration,
};

#[path = "provider_ffi.rs"]
mod provider;
pub use provider::*;
#[path = "configuration_ffi.rs"]
mod configuration;
pub use configuration::{
    rptadv_iax2_configuration_entry_v1, rptadv_iax2_configuration_entry_v2,
    rptadv_iax2_numeric_catalog_v1,
};

/// Exact C-client ABI revision.
pub const RPTADV_IAX2_CLIENT_ABI_VERSION: u32 = 2;
/// Fixed-width capability identifier returned by the C descriptor.
pub const RPTADV_IAX2_CLIENT_CAPABILITY: [u8; 16] = *b"rptadv.iax2.v2\0\0";
/// Exact C-server ABI revision.
pub const RPTADV_IAX2_SERVER_ABI_VERSION: u32 = 2;
/// Fixed-width capability identifier returned by the inbound server descriptor.
pub const RPTADV_IAX2_SERVER_CAPABILITY: [u8; 16] = *b"rptadv.iaxsrv2\0\0";

/// No event is available from a nonblocking poll.
pub const RPTADV_IAX2_EVENT_NONE: u32 = 0;
/// A decoded mono F32 block at the selected profile's source rate is available.
pub const RPTADV_IAX2_EVENT_AUDIO: u32 = 1;
/// A reliable ASL text message is available.
pub const RPTADV_IAX2_EVENT_TEXT: u32 = 2;
/// The remote peer has ended the call.
pub const RPTADV_IAX2_EVENT_HANGUP: u32 = 3;
/// One acknowledged remote DTMF digit is available in the text output buffer.
pub const RPTADV_IAX2_EVENT_DIGIT: u32 = 4;
/// The remote radio asserted receive; event length is zero.
pub const RPTADV_IAX2_EVENT_RADIO_KEY: u32 = 5;
/// The remote radio released receive; event length is zero.
pub const RPTADV_IAX2_EVENT_RADIO_UNKEY: u32 = 6;
/// Ordered missing source samples; length is a count, not a PCM-buffer size.
/// Only peers explicitly configured with the jitter capability emit this event.
pub const RPTADV_IAX2_EVENT_GAP: u32 = 7;
/// No fresh PCM/gap until actual previous owners retire and acknowledge the target epoch.
pub const RPTADV_IAX2_EVENT_DISCONTINUITY: u32 = 8;
/// born_ns is genuine, qualified original kernel receipt mapped to the supplied Host clock.
pub const RPTADV_IAX2_TIMED_BIRTH: u32 = 1;
/// media_epoch is a pending retirement TARGET; private control may still be returned.
pub const RPTADV_IAX2_TIMED_DISCONTINUITY: u32 = 2;

/// Sized ABI1 in/out timing record. Inputs are retained, all output fields cleared on entry.
#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct rptadv_iax2_timed_event_v1 {
    /// Readable/writable size, at least72 on native64. Larger tails remain untouched.
    pub struct_size: u32,
    /// One.
    pub abi_version: u32,
    /// INPUT stable nonzero Host monotonic clock identity.
    pub host_clock_epoch: u64,
    /// INPUT Host time captured BEFORE provider entry; never consumer-now restamped.
    pub reference_now_ns: u64,
    /// INPUT TARGET epoch acknowledged only after actual previous media owners retire.
    pub acknowledged_media_epoch: u64,
    /// OUTPUT ordinary event or discontinuity.
    pub event_kind: u32,
    /// OUTPUT optional qualified birth and/or pending discontinuity bits.
    pub flags: u32,
    /// OUTPUT PCM/gap samples, text bytes, or required PCM capacity on return1.
    pub event_length: usize,
    /// OUTPUT media epoch or pending retirement target; stale ack never releases a newer one.
    pub media_epoch: u64,
    /// OUTPUT per-epoch playout PCM cursor, including gaps/insertion; not a wire/DTMF interval.
    pub source_start: u64,
    /// OUTPUT immutable conservative original birth. Valid ONLY with TIMED_BIRTH.
    pub born_ns: u64,
}

/// Private G.711/20 ms timed request, preserving the ABI1 72-byte prefix.
#[repr(C)]
pub struct rptadv_iax2_timed_event_v2 {
    /// Set struct_size to80 and abi_version to2; ordinary outputs stay unchanged.
    pub prefix: rptadv_iax2_timed_event_v1,
    /// Zero releases source; one services protocol without source delivery.
    pub request_flags: u32,
    /// Must be zero.
    pub reserved: u32,
}

/// Immutable ABI1 prepared-packet expiry, retained unchanged across WouldBlock.
#[repr(C)]
pub struct rptadv_iax2_timed_send_v1 {
    /// Complete readable record, at least24 bytes on native64.
    pub struct_size: u32,
    /// One.
    pub abi_version: u32,
    /// Exact completed egress retirement token, independent of receive epochs.
    pub egress_epoch: u64,
    /// Absolute deadline in peer elapsed milliseconds; saturation never qualifies.
    pub deadline_ms: u32,
    /// Zero.
    pub reserved: u32,
}

/// A preferred exact signed-linear wire rate and its order among standard codecs.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct rptadv_iax2_linear_rate_v1 {
    /// Whole samples per second.
    pub rate_hz: u32,
    /// Number of standard choices ahead of this rate.
    pub before_standard: u32,
}

/// One explicit bidirectional neutral profile and its trusted provider path.
#[repr(C)]
pub struct rptadv_iax2_codec_selection_v2 {
    /// Complete readable selection size.
    pub struct_size: u32,
    /// Neutral ID from the installed codec contract, never an IAX format bit.
    pub profile_id: u32,
    /// NUL-terminated provider path; copied by open_catalog.
    pub provider_path: *const c_char,
}

/// Caller-owned parameters for one outbound provider-backed IAX2 call.
#[repr(C)]
pub struct rptadv_iax2_dial_options_v2 {
    /// Complete readable structure size.
    pub struct_size: u32,
    /// Exact [`RPTADV_IAX2_CLIENT_ABI_VERSION`].
    pub abi_version: u32,
    /// Numeric `IP:port` or `[IPv6]:port`; name resolution belongs to the caller.
    pub remote_address: *const u8,
    /// Remote-address byte count.
    pub remote_address_length: usize,
    /// Locally unique nonzero 15-bit IAX call number.
    pub local_call_number: u16,
    /// Reserved; initialize to zero.
    pub reserved: u16,
    /// Local node number as UTF-8 decimal digits.
    pub local_node: *const u8,
    /// Local-node byte count.
    pub local_node_length: usize,
    /// Requested remote node number as UTF-8 decimal digits.
    pub remote_node: *const u8,
    /// Remote-node byte count.
    pub remote_node_length: usize,
    /// Local IAX secret as UTF-8; it is used only for MD5 challenge response.
    pub secret: *const u8,
    /// Secret byte count.
    pub secret_length: usize,
    /// Maximum call-setup time in milliseconds; zero is invalid.
    pub timeout_ms: u32,
    /// Catalog borrowed during dial; directional contexts retain their providers.
    pub catalog: *const c_void,
}

/// Distinct provider credentials and destination; no numeric node alias is created.
#[repr(C)]
pub struct rptadv_iax2_account_dial_options_v1 {
    /// Complete readable size; this record has no borrowed optional tail.
    pub struct_size: u32,
    /// One.
    pub abi_version: u32,
    /// Numeric provider socket address, resolved by the host.
    pub remote_address: *const u8,
    /// Address byte count.
    pub remote_address_length: usize,
    /// Unique nonzero 15-bit call number.
    pub local_call_number: u16,
    /// Zero.
    pub reserved: u16,
    /// Nonempty provider username, independent of caller number.
    pub username: *const u8,
    /// Username byte count.
    pub username_length: usize,
    /// Nonempty provider destination, without number-policy rewriting.
    pub destination: *const u8,
    /// Destination byte count.
    pub destination_length: usize,
    /// Optional caller number.
    pub caller_number: *const u8,
    /// Caller-number byte count.
    pub caller_number_length: usize,
    /// Optional display name.
    pub caller_name: *const u8,
    /// Display-name byte count.
    pub caller_name_length: usize,
    /// Optional provider context.
    pub context: *const u8,
    /// Context byte count.
    pub context_length: usize,
    /// Borrowed challenge-response secret; never sent in NEW or logged.
    pub secret: *const u8,
    /// Secret byte count.
    pub secret_length: usize,
    /// Nonzero total setup/answer timeout.
    pub timeout_ms: u32,
    /// Catalog borrowed during setup; accepted peers retain their codec owners.
    pub catalog: *const c_void,
}

/// Versioned function table for one-owner peer sessions and prepared media.
#[repr(C)]
pub struct rptadv_iax2_client_descriptor_v2 {
    /// Complete readable descriptor size.
    pub struct_size: u32,
    /// Exact [`RPTADV_IAX2_CLIENT_ABI_VERSION`].
    pub abi_version: u32,
    /// NUL-padded [`RPTADV_IAX2_CLIENT_CAPABILITY`].
    pub capability: [u8; 16],
    /// Load selected providers off audio, copying paths and retaining both directions.
    pub open_catalog: Option<
        unsafe extern "C" fn(*const rptadv_iax2_codec_selection_v2, usize, *mut *mut c_void) -> i32,
    >,
    /// Release the caller's catalog owner after outstanding catalog calls finish.
    pub close_catalog: Option<unsafe extern "C" fn(*mut c_void)>,
    /// Establish one outbound call. Success returns a uniquely owned peer handle.
    pub dial: Option<
        unsafe extern "C" fn(
            options: *const rptadv_iax2_dial_options_v2,
            peer: *mut *mut c_void,
        ) -> i32,
    >,
    /// Return the negotiated peer's linear PCM rate in samples per second.
    pub sample_rate_hz: Option<unsafe extern "C" fn(peer: *const c_void) -> u32>,
    /// Send one ASL text payload.
    pub send_text:
        Option<unsafe extern "C" fn(peer: *mut c_void, bytes: *const u8, length: usize) -> i32>,
    /// Poll one datagram and write audio/text/digit into caller-provided buffers.
    pub poll: Option<
        unsafe extern "C" fn(
            peer: *mut c_void,
            samples: *mut f32,
            sample_capacity: usize,
            text: *mut u8,
            text_capacity: usize,
            event_kind: *mut u32,
            event_length: *mut usize,
        ) -> i32,
    >,
    /// Send HANGUP and end the local call state.
    pub hangup: Option<unsafe extern "C" fn(peer: *mut c_void) -> i32>,
    /// Send best-effort HANGUP and destroy one uniquely owned peer handle.
    pub destroy: Option<unsafe extern "C" fn(peer: *mut c_void)>,
    /// Send one completed DTMF digit.
    pub send_digit: Option<unsafe extern "C" fn(peer: *mut c_void, digit: u8) -> i32>,
    /// Consume input once and return the installed neutral result/status (0..5).
    /// OutputFull consumes nothing; invalid pointers/records return negative.
    pub prepare_audio: Option<
        unsafe extern "C" fn(
            *mut c_void,
            *const f32,
            usize,
            *mut u8,
            usize,
            u32,
            *mut EncodeResultRaw,
        ) -> i32,
    >,
    /// Abandon expired or discontinuous input on the exclusive peer owner.
    pub reset_encoder: Option<unsafe extern "C" fn(*mut c_void) -> i32>,
    /// Zero transfers ownership; one leaves the uncommitted packet with caller.
    /// Byte count, source packet frames and IAX milliseconds are independent.
    pub send_prepared_audio:
        Option<unsafe extern "C" fn(*mut c_void, *const u8, usize, u32, u32) -> i32>,
    /// Existing call-relative clock, sampled only by the serialized non-audio owner.
    pub elapsed_ms: Option<unsafe extern "C" fn(*const c_void) -> u32>,
    /// Optional sized tail: ordinary provider call with independent username.
    /// Check the readable tail before accessing this field; existing peers use
    /// the same media, async, hangup and destruction operations as numeric calls.
    pub dial_account: Option<
        unsafe extern "C" fn(*const rptadv_iax2_account_dial_options_v1, *mut *mut c_void) -> i32,
    >,
    /// Optional tail offset136/full144 on native64. Old136byte descriptors remain valid.
    /// Exclusive peer owner only; use this OR legacy poll, never alternate after activation.
    pub poll_timed: Option<
        unsafe extern "C" fn(
            *mut c_void,
            *mut f32,
            usize,
            *mut u8,
            usize,
            *mut rptadv_iax2_timed_event_v1,
        ) -> i32,
    >,
    /// Optional offset144/full152:0 Accepted,1 WouldBlock,2 Expired; negative failure.
    pub send_prepared_audio_timed: Option<
        unsafe extern "C" fn(
            *mut c_void,
            *const u8,
            usize,
            u32,
            u32,
            *const rptadv_iax2_timed_send_v1,
        ) -> i32,
    >,
    /// Optional offset152/full160:0 completed local retirement/new epoch,1 Pending.
    /// Clears epoch output on failure/Pending; no remote delivery/ACK is claimed.
    pub retire_egress: Option<unsafe extern "C" fn(*mut c_void, *mut u64) -> i32>,
    /// Optional offset160/full168: immutable negotiated IAX format bit; NULL returns zero.
    /// Does not change polling, encoder, protocol, or egress ownership.
    pub negotiated_format: Option<unsafe extern "C" fn(*const c_void) -> u64>,
    /// Optional offset168/full176: select an ordered catalog with its own owner.
    /// Profiles are neutral codec IDs from the base catalog's loaded providers.
    pub select_catalog:
        Option<unsafe extern "C" fn(*const c_void, *const u32, usize, *mut *mut c_void) -> i32>,
    /// Optional offset176/full184. Select ordinary choices and exact linear rates.
    pub select_catalog_with_linear_rates: Option<
        unsafe extern "C" fn(
            *const c_void,
            *const u32,
            usize,
            *const rptadv_iax2_linear_rate_v1,
            usize,
            *mut *mut c_void,
        ) -> i32,
    >,
    /// Optional offset184/full192. Exact extended wire rate, zero for a standard codec.
    pub negotiated_linear_rate_hz: Option<unsafe extern "C" fn(*const c_void) -> u32>,
}

/// Caller-owned options for a single UDP endpoint serving configured local nodes.
#[repr(C)]
pub struct rptadv_iax2_server_options_v2 {
    /// Complete readable structure size.
    pub struct_size: u32,
    /// Exact [`RPTADV_IAX2_SERVER_ABI_VERSION`].
    pub abi_version: u32,
    /// Numeric IPv4/IPv6 address and port to bind.
    pub bind_address: *const u8,
    /// Bind-address byte count.
    pub bind_address_length: usize,
    /// Comma-separated decimal local node numbers served on this socket.
    pub local_nodes: *const u8,
    /// Local-node list byte count.
    pub local_nodes_length: usize,
    /// Catalog retained independently by the listener and admitted codec contexts.
    pub catalog: *const c_void,
    /// Optional tail: copied provider account array; requires the full64byte options.
    pub accounts: *const rptadv_iax2_provider_account_v1,
    /// Provider account count, bounded by the library's documented maximum64.
    pub account_count: usize,
}

/// Product callback allowing one authenticated inbound node/source pair.
pub type RptadvIax2AuthorizeV1 = unsafe extern "C" fn(
    context: *mut c_void,
    local: *const u8,
    local_length: usize,
    remote: *const u8,
    remote_length: usize,
    source: *const u8,
    source_length: usize,
) -> i32;

/// Product callback accepting ownership of an established peer handle on success.
pub type RptadvIax2AcceptV1 = unsafe extern "C" fn(
    context: *mut c_void,
    local: *const u8,
    local_length: usize,
    remote: *const u8,
    remote_length: usize,
    source: *const u8,
    source_length: usize,
    peer: *mut c_void,
) -> i32;

/// Versioned inbound UDP listener descriptor, separate from protocol session ownership.
#[repr(C)]
pub struct rptadv_iax2_server_descriptor_v2 {
    /// Complete readable descriptor size.
    pub struct_size: u32,
    /// Exact [`RPTADV_IAX2_SERVER_ABI_VERSION`].
    pub abi_version: u32,
    /// NUL-padded [`RPTADV_IAX2_SERVER_CAPABILITY`].
    pub capability: [u8; 16],
    /// Bind one endpoint and return a uniquely owned listener.
    pub bind:
        Option<unsafe extern "C" fn(*const rptadv_iax2_server_options_v2, *mut *mut c_void) -> i32>,
    /// Poll at most one datagram; product callbacks run synchronously on this control owner.
    pub poll: Option<
        unsafe extern "C" fn(
            *mut c_void,
            u32,
            Option<RptadvIax2AuthorizeV1>,
            Option<RptadvIax2AcceptV1>,
            *mut c_void,
        ) -> i32,
    >,
    /// Replace the local-node set without dropping established calls.
    pub set_local_nodes: Option<unsafe extern "C" fn(*mut c_void, *const u8, usize) -> i32>,
    /// Destroy one uniquely owned listener.
    pub destroy: Option<unsafe extern "C" fn(*mut c_void)>,
    /// Optional tail: atomically copy/reconfigure provider accounts.
    pub configure_accounts: Option<
        unsafe extern "C" fn(*mut c_void, *const rptadv_iax2_provider_account_v1, usize) -> i32,
    >,
    /// Optional tail: register, refresh or release using this listener's socket.
    pub register_account: Option<
        unsafe extern "C" fn(
            *mut c_void,
            *const rptadv_iax2_registration_options_v1,
            *mut rptadv_iax2_registration_result_v1,
        ) -> i32,
    >,
    /// Optional tail: mixed numeric/provider poll with distinct admission callbacks.
    pub poll_accounts: Option<RptadvIax2PollAccountsV1>,
    /// Optional tail: select a configured account/generation, not replacement credentials.
    pub dial_provider_account: Option<
        unsafe extern "C" fn(
            *mut c_void,
            *const rptadv_iax2_provider_dial_options_v1,
            *mut *mut c_void,
            *mut rptadv_iax2_provider_call_receipt_v1,
        ) -> i32,
    >,
    /// Prepare and reserve a whole listener configuration cohort without changing admission.
    pub prepare_configuration_batch: Option<
        unsafe extern "C" fn(
            *const rptadv_iax2_configuration_entry_v1,
            usize,
            *mut *mut c_void,
        ) -> i32,
    >,
    /// Consume a valid reserved token with no fallible work, allocation or callbacks.
    pub commit_configuration_batch: Option<unsafe extern "C" fn(*mut c_void)>,
    /// Consume an uncommitted token, releasing reservations without retiring old owners.
    pub destroy_configuration_batch: Option<unsafe extern "C" fn(*mut c_void)>,
    /// Optional offset112/full120. Reserve a complete replacement including per-peer catalogs.
    pub prepare_configuration_batch_with_catalogs: Option<
        unsafe extern "C" fn(
            *const rptadv_iax2_configuration_entry_v2,
            usize,
            *mut *mut c_void,
        ) -> i32,
    >,
}

const DESCRIPTOR: rptadv_iax2_client_descriptor_v2 = rptadv_iax2_client_descriptor_v2 {
    struct_size: size_of::<rptadv_iax2_client_descriptor_v2>() as u32,
    abi_version: RPTADV_IAX2_CLIENT_ABI_VERSION,
    capability: RPTADV_IAX2_CLIENT_CAPABILITY,
    open_catalog: Some(open_catalog),
    close_catalog: Some(close_catalog),
    dial: Some(dial),
    sample_rate_hz: Some(sample_rate_hz),
    send_text: Some(send_text),
    poll: Some(poll),
    hangup: Some(hangup),
    destroy: Some(destroy),
    send_digit: Some(send_digit),
    prepare_audio: Some(prepare_audio),
    reset_encoder: Some(reset_encoder),
    send_prepared_audio: Some(send_prepared_audio),
    elapsed_ms: Some(elapsed_ms),
    dial_account: Some(dial_account),
    poll_timed: Some(poll_timed),
    send_prepared_audio_timed: Some(send_prepared_audio_timed),
    retire_egress: Some(retire_egress),
    negotiated_format: Some(negotiated_format),
    select_catalog: Some(select_catalog),
    select_catalog_with_linear_rates: Some(select_catalog_with_linear_rates),
    negotiated_linear_rate_hz: Some(negotiated_linear_rate_hz),
};

const SERVER_DESCRIPTOR: rptadv_iax2_server_descriptor_v2 = rptadv_iax2_server_descriptor_v2 {
    struct_size: size_of::<rptadv_iax2_server_descriptor_v2>() as u32,
    abi_version: RPTADV_IAX2_SERVER_ABI_VERSION,
    capability: RPTADV_IAX2_SERVER_CAPABILITY,
    bind: Some(server_bind),
    poll: Some(server_poll),
    set_local_nodes: Some(server_set_local_nodes),
    destroy: Some(server_destroy),
    configure_accounts: Some(provider::configure_accounts),
    register_account: Some(provider::register_account),
    poll_accounts: Some(provider::poll_accounts),
    dial_provider_account: Some(provider::dial_provider_account),
    prepare_configuration_batch: Some(configuration::prepare),
    commit_configuration_batch: Some(configuration::commit),
    destroy_configuration_batch: Some(configuration::destroy),
    prepare_configuration_batch_with_catalogs: Some(configuration::prepare_with_catalogs),
};

#[cfg(test)]
#[path = "ffi_tests.rs"]
pub(crate) mod tests;

/// Return the immutable process-lifetime provider-backed client descriptor.
#[unsafe(no_mangle)]
pub extern "C" fn rptadv_iax2_client_descriptor_v2() -> *const rptadv_iax2_client_descriptor_v2 {
    &DESCRIPTOR
}

/// Return the immutable process-lifetime inbound UDP listener descriptor.
#[unsafe(no_mangle)]
pub extern "C" fn rptadv_iax2_server_descriptor_v2() -> *const rptadv_iax2_server_descriptor_v2 {
    &SERVER_DESCRIPTOR
}

struct ServerHandle(Mutex<crate::server::InboundIaxListener>);

unsafe extern "C" fn open_catalog(
    selections: *const rptadv_iax2_codec_selection_v2,
    count: usize,
    output: *mut *mut c_void,
) -> i32 {
    boundary(-1, || {
        let Some(output) = (unsafe { output.as_mut() }) else {
            return -1;
        };
        *output = ptr::null_mut();
        let Some(selections) = (unsafe { input_slice(selections, count) }) else {
            return -1;
        };
        let mut providers: std::collections::BTreeMap<PathBuf, Vec<ProfileId>> =
            std::collections::BTreeMap::new();
        let mut preference = Vec::with_capacity(count);
        for selection in selections {
            if selection.struct_size < size_of::<rptadv_iax2_codec_selection_v2>() as u32
                || selection.provider_path.is_null()
            {
                return -1;
            }
            let Some(profile) = ProfileId::from_raw(selection.profile_id) else {
                return -1;
            };
            let Ok(path) = (unsafe { CStr::from_ptr(selection.provider_path) }).to_str() else {
                return -1;
            };
            providers
                .entry(PathBuf::from(path))
                .or_default()
                .push(profile);
            preference.push(profile);
        }
        let selections = providers
            .into_iter()
            .map(|(path, profiles)| ProviderSelection { path, profiles })
            .collect::<Vec<_>>();
        let Ok(codecs) = CodecCatalog::load(&selections) else {
            return -1;
        };
        let Ok(catalog) = FormatCatalog::new(Arc::new(codecs), &preference) else {
            return -1;
        };
        *output = Box::into_raw(Box::new(Arc::new(catalog))).cast();
        0
    })
}

unsafe extern "C" fn close_catalog(handle: *mut c_void) {
    if !handle.is_null() {
        unsafe { drop(Box::from_raw(handle.cast::<Arc<FormatCatalog>>())) };
    }
}

unsafe extern "C" fn select_catalog(
    source: *const c_void,
    profiles: *const u32,
    count: usize,
    output: *mut *mut c_void,
) -> i32 {
    unsafe { select_catalog_with_linear_rates(source, profiles, count, ptr::null(), 0, output) }
}

unsafe extern "C" fn select_catalog_with_linear_rates(
    source: *const c_void,
    profiles: *const u32,
    count: usize,
    rates: *const rptadv_iax2_linear_rate_v1,
    rate_count: usize,
    output: *mut *mut c_void,
) -> i32 {
    boundary(-1, || {
        let Some(output) = (unsafe { output.as_mut() }) else {
            return -1;
        };
        *output = ptr::null_mut();
        if count > crate::formats::FORMATS.len() || rate_count > 48000 {
            return -1;
        }
        let Some(source) = (unsafe { source.cast::<Arc<FormatCatalog>>().as_ref() }) else {
            return -1;
        };
        let Some(profiles) = (unsafe { input_slice(profiles, count) }) else {
            return -1;
        };
        let Some(rates) = (unsafe { input_slice(rates, rate_count) }) else {
            return -1;
        };
        let Some(order) = profiles
            .iter()
            .map(|&id| ProfileId::from_raw(id))
            .collect::<Option<Vec<_>>>()
        else {
            return -1;
        };
        let catalog = if rates.is_empty() {
            source.select_order(&order)
        } else {
            source.select_with_linear_rates(
                &order,
                rates
                    .iter()
                    .map(|rate| crate::formats::LinearRate {
                        rate_hz: rate.rate_hz,
                        before_standard: rate.before_standard,
                    })
                    .collect(),
            )
        };
        let Ok(catalog) = catalog else {
            return -1;
        };
        *output = Box::into_raw(Box::new(Arc::new(catalog))).cast();
        0
    })
}

unsafe fn clone_catalog(handle: *const c_void) -> Option<Arc<FormatCatalog>> {
    unsafe { handle.cast::<Arc<FormatCatalog>>().as_ref() }.cloned()
}

#[cfg(test)]
pub(crate) fn test_catalog() -> *const c_void {
    ptr::from_ref(test_peer_catalog()).cast()
}

#[cfg(test)]
pub(crate) fn test_peer_catalog() -> &'static Arc<FormatCatalog> {
    static CATALOG: std::sync::OnceLock<Arc<FormatCatalog>> = std::sync::OnceLock::new();
    CATALOG.get_or_init(|| {
        let directory = PathBuf::from(std::env::var_os("RPTADV_CODEC_DIR").unwrap_or_default());
        let codecs = CodecCatalog::load(&[ProviderSelection {
            path: directory.join("librptadv_codec_g711.so.1"),
            profiles: vec![ProfileId::G711Mu],
        }])
        .unwrap();
        Arc::new(FormatCatalog::new(Arc::new(codecs), &[ProfileId::G711Mu]).unwrap())
    })
}

pub(crate) unsafe fn server_enable_async(
    handle: *mut c_void,
    runtime: std::sync::Arc<tokio::runtime::Runtime>,
) -> i32 {
    boundary(-1, || {
        let Some(server) = (unsafe { handle.cast::<ServerHandle>().as_ref() }) else {
            return -1;
        };
        let Ok(mut listener) = server.0.lock() else {
            return -1;
        };
        async_enable_status(listener.enable_async(runtime))
    })
}

fn async_enable_status(result: Result<(), crate::server::ListenerError>) -> i32 {
    match result {
        Ok(()) => 0,
        Err(_) => -1,
    }
}

unsafe extern "C" fn server_bind(
    options: *const rptadv_iax2_server_options_v2,
    output: *mut *mut c_void,
) -> i32 {
    boundary(-1, || unsafe { provider::bind(options, output) })
}

unsafe extern "C" fn server_poll(
    handle: *mut c_void,
    now_seconds: u32,
    authorize: Option<RptadvIax2AuthorizeV1>,
    accept: Option<RptadvIax2AcceptV1>,
    context: *mut c_void,
) -> i32 {
    unsafe { provider::poll_accounts(handle, now_seconds, authorize, accept, None, None, context) }
}

unsafe extern "C" fn server_destroy(handle: *mut c_void) {
    boundary((), || {
        if !handle.is_null() {
            unsafe { drop(Box::from_raw(handle.cast::<ServerHandle>())) };
        }
    });
}

unsafe extern "C" fn server_set_local_nodes(
    handle: *mut c_void,
    nodes: *const u8,
    length: usize,
) -> i32 {
    boundary(-1, || {
        let (Some(server), Some(nodes)) =
            (unsafe { handle.cast::<ServerHandle>().as_ref() }, unsafe {
                utf8(nodes, length)
            })
        else {
            return -1;
        };
        let nodes = if nodes.is_empty() {
            Vec::new()
        } else {
            nodes.split(',').map(str::to_owned).collect::<Vec<_>>()
        };
        let result = match server.0.lock() {
            Ok(mut listener) => listener.replace_local_nodes(&nodes),
            Err(_) => return -1,
        };
        result.map_or(-1, |_| 0)
    })
}

unsafe extern "C" fn dial(
    options: *const rptadv_iax2_dial_options_v2,
    output: *mut *mut c_void,
) -> i32 {
    boundary(-1, || {
        let Some(output) = (unsafe { output.as_mut() }) else {
            return -1;
        };
        *output = ptr::null_mut();
        let Some(options) = (unsafe { sized_ref(options) }) else {
            return -1;
        };
        if options.abi_version != RPTADV_IAX2_CLIENT_ABI_VERSION || options.reserved != 0 {
            return -1;
        }
        let Some(catalog) = (unsafe { clone_catalog(options.catalog) }) else {
            return -1;
        };
        let Some(remote) = (unsafe { utf8(options.remote_address, options.remote_address_length) })
            .and_then(|value| value.parse::<SocketAddr>().ok())
        else {
            return -1;
        };
        let Some(local_node) = (unsafe { utf8(options.local_node, options.local_node_length) })
        else {
            return -1;
        };
        let Some(remote_node) = (unsafe { utf8(options.remote_node, options.remote_node_length) })
        else {
            return -1;
        };
        let Some(secret) = (unsafe { utf8(options.secret, options.secret_length) }) else {
            return -1;
        };
        match crate::client::dial(
            DialOptions {
                remote,
                local_call: options.local_call_number,
                local_node,
                remote_node,
                secret,
                timeout: Duration::from_millis(u64::from(options.timeout_ms)),
            },
            catalog,
        ) {
            Ok(peer) => {
                *output = Box::into_raw(Box::new(peer)).cast();
                0
            }
            Err(error) => dial_error_code(error),
        }
    })
}

unsafe extern "C" fn negotiated_format(peer: *const c_void) -> u64 {
    boundary(0, || {
        unsafe { peer.cast::<IaxPeer>().as_ref() }.map_or(0, IaxPeer::format)
    })
}

unsafe extern "C" fn negotiated_linear_rate_hz(peer: *const c_void) -> u32 {
    boundary(0, || {
        unsafe { peer.cast::<IaxPeer>().as_ref() }.map_or(0, IaxPeer::negotiated_linear_rate_hz)
    })
}

unsafe extern "C" fn sample_rate_hz(peer: *const c_void) -> u32 {
    boundary(0, || {
        unsafe { peer.cast::<IaxPeer>().as_ref() }.map_or(0, IaxPeer::sample_rate_hz)
    })
}

/// Provider identity must use its own option record, never a fabricated node ID.
unsafe extern "C" fn dial_account(
    options: *const rptadv_iax2_account_dial_options_v1,
    output: *mut *mut c_void,
) -> i32 {
    boundary(-1, || {
        let Some(output) = (unsafe { output.as_mut() }) else {
            return -1;
        };
        *output = ptr::null_mut();
        let Some(options) = (unsafe { sized_ref(options) }) else {
            return -1;
        };
        if options.abi_version != 1 || options.reserved != 0 {
            return -1;
        }
        let Some(catalog) = (unsafe { clone_catalog(options.catalog) }) else {
            return -1;
        };
        let Some(remote) = (unsafe { utf8(options.remote_address, options.remote_address_length) })
            .and_then(|value| value.parse::<SocketAddr>().ok())
        else {
            return -1;
        };
        let [
            Some(username),
            Some(destination),
            Some(caller_number),
            Some(caller_name),
            Some(context),
            Some(secret),
        ] = [
            unsafe { utf8(options.username, options.username_length) },
            unsafe { utf8(options.destination, options.destination_length) },
            unsafe { utf8(options.caller_number, options.caller_number_length) },
            unsafe { utf8(options.caller_name, options.caller_name_length) },
            unsafe { utf8(options.context, options.context_length) },
            unsafe { utf8(options.secret, options.secret_length) },
        ]
        else {
            return -1;
        };
        match crate::account::dial(
            crate::account::DialOptions {
                remote,
                local_call: options.local_call_number,
                username,
                destination,
                caller_number,
                caller_name,
                context,
                secret,
                timeout: Duration::from_millis(u64::from(options.timeout_ms)),
            },
            catalog,
        ) {
            Ok(peer) => {
                *output = Box::into_raw(Box::new(peer)).cast();
                0
            }
            Err(error) => dial_error_code(error),
        }
    })
}

unsafe extern "C" fn send_text(peer: *mut c_void, bytes: *const u8, length: usize) -> i32 {
    boundary(-1, || {
        let (Some(peer), Some(bytes)) = (unsafe { peer.cast::<IaxPeer>().as_mut() }, unsafe {
            input_slice(bytes, length)
        }) else {
            return -1;
        };
        peer.send_text(bytes).map_or_else(|_| -1, |_| 0)
    })
}

unsafe extern "C" fn send_digit(peer: *mut c_void, digit: u8) -> i32 {
    boundary(-1, || {
        let Some(peer) = (unsafe { peer.cast::<IaxPeer>().as_mut() }) else {
            return -1;
        };
        peer.send_dtmf(digit).map_or_else(|_| -1, |_| 0)
    })
}

unsafe extern "C" fn prepare_audio(
    peer: *mut c_void,
    samples: *const f32,
    count: usize,
    output: *mut u8,
    capacity: usize,
    flush: u32,
    result: *mut EncodeResultRaw,
) -> i32 {
    boundary(-1, || {
        let (Some(peer), Some(samples), Some(output)) = (
            unsafe { peer.cast::<IaxPeer>().as_mut() },
            unsafe { input_slice(samples, count) },
            unsafe { output_slice(output, capacity) },
        ) else {
            return -1;
        };
        if flush > 1
            || result.is_null()
            || unsafe { result.cast::<u32>().read() } < size_of::<EncodeResultRaw>() as u32
        {
            return -1;
        }
        let mut raw = EncodeResultRaw {
            struct_size: size_of::<EncodeResultRaw>() as u32,
            ..Default::default()
        };
        let status = match peer.prepare_audio(samples, output, flush != 0) {
            Ok(encoded) => {
                raw.status = encoded.status.as_raw();
                raw.consumed_frames = encoded.consumed_frames;
                raw.encoded_bytes = encoded.encoded_bytes;
                raw.source_start_frames = encoded.source_start_frames;
                raw.source_frames = encoded.source_frames;
                raw.packet_frames = encoded.packet_frames;
                raw.status as i32
            }
            Err(DialError::Provider(error)) => {
                raw.status = error.status.as_raw();
                raw.required_capacity = error.required_capacity;
                raw.status as i32
            }
            Err(_) => return -1,
        };
        // Sized validation precedes writing the complete common result record.
        unsafe { result.write(raw) };
        status
    })
}

unsafe extern "C" fn reset_encoder(peer: *mut c_void) -> i32 {
    boundary(-1, || {
        let Some(peer) = (unsafe { peer.cast::<IaxPeer>().as_mut() }) else {
            return -1;
        };
        peer.reset_encoder().map_or(-1, |_| 0)
    })
}

unsafe extern "C" fn send_prepared_audio(
    peer: *mut c_void,
    bytes: *const u8,
    count: usize,
    packet_frames: u32,
    timestamp: u32,
) -> i32 {
    boundary(-1, || {
        let (Some(peer), Some(payload)) = (unsafe { peer.cast::<IaxPeer>().as_mut() }, unsafe {
            input_slice(bytes, count)
        }) else {
            return -1;
        };
        match peer.send_prepared_audio(payload, packet_frames, timestamp) {
            Ok(MediaSend::Accepted) => 0,
            Ok(MediaSend::WouldBlock) => 1,
            Err(_) => -1,
        }
    })
}

unsafe extern "C" fn elapsed_ms(peer: *const c_void) -> u32 {
    unsafe { peer.cast::<IaxPeer>().as_ref() }.map_or(0, IaxPeer::elapsed_ms)
}

unsafe extern "C" fn poll(
    peer: *mut c_void,
    samples: *mut f32,
    sample_capacity: usize,
    text: *mut u8,
    text_capacity: usize,
    event_kind: *mut u32,
    event_length: *mut usize,
) -> i32 {
    boundary(-1, || {
        let (Some(peer), Some(event_kind), Some(event_length)) = (
            unsafe { peer.cast::<IaxPeer>().as_mut() },
            unsafe { event_kind.as_mut() },
            unsafe { event_length.as_mut() },
        ) else {
            return -1;
        };
        *event_kind = RPTADV_IAX2_EVENT_NONE;
        *event_length = 0;
        let (Some(samples), Some(text)) =
            (unsafe { output_slice(samples, sample_capacity) }, unsafe {
                output_slice(text, text_capacity)
            })
        else {
            return -1;
        };
        let event = peer.poll_event(samples, text);
        render_poll(peer, event, text, event_kind, event_length)
    })
}

unsafe extern "C" fn send_prepared_audio_timed(
    peer: *mut c_void,
    bytes: *const u8,
    count: usize,
    packet_frames: u32,
    timestamp_ms: u32,
    timing: *const rptadv_iax2_timed_send_v1,
) -> i32 {
    boundary(-1, || {
        if timing.is_null()
            || unsafe { timing.cast::<u32>().read() }
                < size_of::<rptadv_iax2_timed_send_v1>() as u32
        {
            return -1;
        }
        let timing = unsafe { &*timing };
        if timing.abi_version != 1 || timing.reserved != 0 {
            return -1;
        }
        let (Some(peer), Some(bytes)) = (unsafe { peer.cast::<IaxPeer>().as_mut() }, unsafe {
            input_slice(bytes, count)
        }) else {
            return -1;
        };
        match peer.send_prepared_audio_timed(
            bytes,
            packet_frames,
            timestamp_ms,
            crate::client::EgressTime {
                epoch: timing.egress_epoch,
                deadline_ms: timing.deadline_ms,
            },
        ) {
            Ok(crate::client::TimedMediaSend::Accepted) => 0,
            Ok(crate::client::TimedMediaSend::WouldBlock) => 1,
            Ok(crate::client::TimedMediaSend::Expired) => 2,
            Err(_) => -1,
        }
    })
}
unsafe extern "C" fn retire_egress(peer: *mut c_void, epoch: *mut u64) -> i32 {
    boundary(-1, || {
        let Some(epoch) = (unsafe { epoch.as_mut() }) else {
            return -1;
        };
        *epoch = 0;
        let Some(peer) = (unsafe { peer.cast::<IaxPeer>().as_mut() }) else {
            return -1;
        };
        match peer.retire_egress() {
            Ok(crate::client::EgressRetirement::Complete(completed)) => {
                *epoch = completed;
                0
            }
            Ok(crate::client::EgressRetirement::Pending) => 1,
            Err(_) => -1,
        }
    })
}

unsafe extern "C" fn poll_timed(
    peer: *mut c_void,
    samples: *mut f32,
    sample_capacity: usize,
    text: *mut u8,
    text_capacity: usize,
    record: *mut rptadv_iax2_timed_event_v1,
) -> i32 {
    boundary(-1, || {
        // Read only the physical size prefix before ever forming a full record reference.
        if record.is_null()
            || unsafe { record.cast::<u32>().read() }
                < size_of::<rptadv_iax2_timed_event_v1>() as u32
        {
            return -1;
        }
        // Retain the caller allocation's raw provenance while validating the
        // optional tail. Do not widen a pointer derived from a V1 reference.
        let size = unsafe { ptr::addr_of!((*record).struct_size).read() };
        let version = unsafe { ptr::addr_of!((*record).abi_version).read() };
        let delivery = match version {
            1 => Ok(None),
            2 if size >= size_of::<rptadv_iax2_timed_event_v2>() as u32 => {
                let tail = record.cast::<u8>();
                let flags = unsafe { tail.add(72).cast::<u32>().read() };
                let reserved = unsafe { tail.add(76).cast::<u32>().read() };
                if reserved != 0 || flags > 1 {
                    Err(())
                } else {
                    Ok(Some(if flags == 1 {
                        crate::client::SourceDelivery::ServiceOnly
                    } else {
                        crate::client::SourceDelivery::Deliver
                    }))
                }
            }
            _ => Err(()),
        };
        let record = unsafe { &mut *record };
        record.event_kind = RPTADV_IAX2_EVENT_NONE;
        record.flags = 0;
        record.event_length = 0;
        record.media_epoch = 0;
        record.source_start = 0;
        record.born_ns = 0;
        let Ok(delivery) = delivery else {
            return -1;
        };
        let (Some(peer), Some(samples), Some(text)) = (
            unsafe { peer.cast::<IaxPeer>().as_mut() },
            unsafe { output_slice(samples, sample_capacity) },
            unsafe { output_slice(text, text_capacity) },
        ) else {
            return -1;
        };
        let input = crate::client::SourceTimeInput {
            host_clock_epoch: record.host_clock_epoch,
            reference_now_ns: record.reference_now_ns,
            acknowledged_media_epoch: record.acknowledged_media_epoch,
        };
        let polled = match delivery {
            Some(delivery) => peer.poll_timed_private(samples, text, input, delivery),
            None => peer.poll_timed(samples, text, input),
        };
        let event = match polled {
            Ok(event) => {
                record.media_epoch = event.media_epoch;
                record.source_start = event.source_start;
                if let Some(birth) = event.born_ns {
                    record.born_ns = birth;
                    record.flags |= RPTADV_IAX2_TIMED_BIRTH;
                }
                if event.discontinuity {
                    record.flags |= RPTADV_IAX2_TIMED_DISCONTINUITY;
                }
                Ok(event.event)
            }
            Err(error) => Err(error),
        };
        let result = render_poll(
            peer,
            event,
            text,
            &mut record.event_kind,
            &mut record.event_length,
        );
        if result == 0
            && record.event_kind == RPTADV_IAX2_EVENT_NONE
            && record.flags & RPTADV_IAX2_TIMED_DISCONTINUITY != 0
        {
            record.event_kind = RPTADV_IAX2_EVENT_DISCONTINUITY;
        }
        result
    })
}

fn render_poll(
    peer: &mut IaxPeer,
    event: Result<IaxPeerEvent, DialError>,
    text: &mut [u8],
    event_kind: &mut u32,
    event_length: &mut usize,
) -> i32 {
    match event {
        Ok(IaxPeerEvent::None) => 0,
        Ok(IaxPeerEvent::Audio(count)) => {
            *event_kind = RPTADV_IAX2_EVENT_AUDIO;
            *event_length = count;
            0
        }
        Ok(IaxPeerEvent::Gap(count)) => {
            *event_kind = RPTADV_IAX2_EVENT_GAP;
            *event_length = count;
            0
        }
        Ok(IaxPeerEvent::Text(count)) => {
            *event_kind = RPTADV_IAX2_EVENT_TEXT;
            *event_length = count;
            0
        }
        Ok(IaxPeerEvent::Digit(digit)) => {
            *text
                .first_mut()
                .expect("IAX peer only returns digits when text storage is available") = digit;
            *event_kind = RPTADV_IAX2_EVENT_DIGIT;
            *event_length = 1;
            0
        }
        Ok(IaxPeerEvent::Hangup) => {
            report_poll_error(peer, &DialError::Hangup);
            *event_kind = RPTADV_IAX2_EVENT_HANGUP;
            0
        }
        Ok(IaxPeerEvent::RadioKey) => {
            *event_kind = RPTADV_IAX2_EVENT_RADIO_KEY;
            0
        }
        Ok(IaxPeerEvent::RadioUnkey) => {
            *event_kind = RPTADV_IAX2_EVENT_RADIO_UNKEY;
            0
        }
        Err(DialError::Provider(error))
            if error.status == crate::codec::providers::Status::OutputFull =>
        {
            // The pending native decode/PLC operation has not consumed its
            // source span. Let the owner retry with sufficient storage.
            *event_length = error.required_capacity;
            1
        }
        Err(error) => {
            report_poll_error(peer, &error);
            -1
        }
    }
}

/// Log the first terminal cause unless local hangup already suppressed it.
/// Typed protocol details and OS error codes exclude packet bodies, audio and credentials.
fn report_poll_error(peer: &mut IaxPeer, error: &DialError) {
    if std::mem::replace(&mut peer.poll_failure_reported, true) {
        return;
    }
    let detail = match error {
        DialError::Network(error) => format!(
            "Network {{ kind: {:?}, os_error: {:?} }}",
            error.kind(),
            error.raw_os_error()
        ),
        _ => format!("{error:?}"),
    };
    let message = format!(
        "rpt-advanced IAX2 unexpected termination: local_call={} remote_call={} remote={} elapsed_ms={} poll_error={detail}",
        peer.local_call_number(),
        peer.remote_call_number(),
        peer.remote_addr(),
        peer.elapsed_ms(),
    );
    log_poll_error(&message);
}

/// Emit one already sanitized diagnostic on the serialized network owner.
fn log_poll_error(message: &str) {
    #[cfg(test)]
    tests::record_error(3, message);
    #[cfg(unix)]
    {
        // Typed enums, numeric protocol fields, and SocketAddr contain no NUL.
        let message =
            std::ffi::CString::new(message).expect("sanitized IAX2 diagnostic contains no NUL");
        unsafe extern "C" {
            fn syslog(priority: std::ffi::c_int, format: *const std::ffi::c_char, ...);
        }
        // SAFETY: constant format and a live NUL-terminated string match the C contract.
        // LOG_ERR is 3; this runs only on the serialized network owner, never radio audio.
        unsafe { syslog(3, c"%s".as_ptr(), message.as_ptr()) };
    }
    #[cfg(not(unix))]
    eprintln!("ERROR: {message}");
}

unsafe extern "C" fn hangup(peer: *mut c_void) -> i32 {
    boundary(-1, || {
        let Some(peer) = (unsafe { peer.cast::<IaxPeer>().as_mut() }) else {
            return -1;
        };
        peer.poll_failure_reported = true;
        peer.hangup().map_or_else(|_| -1, |_| 0)
    })
}

unsafe extern "C" fn destroy(peer: *mut c_void) {
    boundary((), || {
        if !peer.is_null() {
            let mut peer = unsafe { Box::from_raw(peer.cast::<IaxPeer>()) };
            let _ = peer.hangup();
            drop(peer);
        }
    });
}

fn dial_error_code(error: DialError) -> i32 {
    match error {
        DialError::InvalidOptions => -1,
        DialError::Network(_) => -2,
        DialError::Timeout => -3,
        DialError::Rejected => -4,
        DialError::UnsupportedFormat(_) | DialError::Provider(_) => -5,
        DialError::Hangup
        | DialError::EarlyEventsFull
        | DialError::ReliableWindowFull
        | DialError::Protocol(_)
        | DialError::Voice(_)
        | DialError::Jitter
        | DialError::Encode(_)
        | DialError::Decode(_) => -6,
    }
}

/// Check the readable record size before borrowing any newly appended fields.
unsafe fn sized_ref<'a, T>(pointer: *const T) -> Option<&'a T> {
    if pointer.is_null() || unsafe { pointer.cast::<u32>().read() } < size_of::<T>() as u32 {
        return None;
    }
    unsafe { pointer.as_ref() }
}

unsafe fn utf8<'a>(pointer: *const u8, length: usize) -> Option<&'a str> {
    let bytes = unsafe { input_slice(pointer, length) }?;
    str::from_utf8(bytes).ok()
}

unsafe fn input_slice<'a, T>(pointer: *const T, length: usize) -> Option<&'a [T]> {
    if pointer.is_null() {
        return (length == 0).then_some(&[]);
    }
    Some(unsafe { slice::from_raw_parts(pointer, length) })
}

unsafe fn output_slice<'a, T>(pointer: *mut T, length: usize) -> Option<&'a mut [T]> {
    if pointer.is_null() {
        return (length == 0).then_some(&mut []);
    }
    Some(unsafe { slice::from_raw_parts_mut(pointer, length) })
}

fn boundary<T>(fallback: T, operation: impl FnOnce() -> T) -> T {
    catch_unwind(AssertUnwindSafe(operation)).unwrap_or(fallback)
}
