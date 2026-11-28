//! Ordinary timed egress uses each real provider's framing and finite-source contract.
use super::{SendFault, linked_peer};
use crate::{
    client::{DialError, EgressRetirement, EgressTime, IaxPeer, TimedMediaSend},
    codec::{
        providers::{CodecCatalog, ProfileId, ProviderSelection, Status},
        stream::Stream,
    },
    formats::IaxFormat,
    protocol::{parse_full_frame_packet, parse_mini_frame},
};
use std::{net::UdpSocket, path::PathBuf, time::Duration};

// Test composition only: production packetization comes from provider metadata.
const PROVIDERS: [&str; 16] = [
    "g711", "g711", "gsm", "ffmpeg", "spandsp", "dialogic", "pcm", "spandsp", "bcg729", "speex",
    "ilbc", "spandsp", "spandsp", "pcm", "speex", "opus",
];

fn selected_peer(profile: u32, remote: &UdpSocket) -> IaxPeer {
    let id = ProfileId::from_raw(profile).unwrap();
    let directory = PathBuf::from(std::env::var_os("RPTADV_CODEC_DIR").unwrap_or_default());
    let catalog = CodecCatalog::load(&[ProviderSelection {
        path: directory.join(format!(
            "librptadv_codec_{}.so.1",
            PROVIDERS[profile as usize - 1]
        )),
        profiles: vec![id],
    }])
    .unwrap();
    let mut peer = linked_peer(remote.local_addr().unwrap());
    peer.format = IaxFormat::for_profile(id).0;
    peer.codecs = Some(Stream::open(&catalog, id).unwrap());
    peer
}

fn activate(peer: &mut IaxPeer) -> EgressTime {
    let EgressRetirement::Complete(epoch) = peer.retire_egress().unwrap() else {
        panic!("fresh peer must complete local retirement");
    };
    EgressTime {
        epoch,
        deadline_ms: peer.elapsed_ms() + 500,
    }
}

#[test]
fn generic_descriptor_appends_after_the_unchanged_query_and_fixed_sender() {
    use crate::ffi::rptadv_iax2_client_descriptor_v2 as Descriptor;
    assert_eq!(
        std::mem::offset_of!(Descriptor, send_prepared_audio_timed),
        144
    );
    assert_eq!(std::mem::offset_of!(Descriptor, negotiated_format), 160);
    assert_eq!(
        std::mem::offset_of!(Descriptor, send_prepared_audio_timed_generic),
        168
    );
    assert_eq!(std::mem::size_of::<Descriptor>(), 176);
    let api = unsafe { &*crate::ffi::rptadv_iax2_client_descriptor_v2() };
    assert_eq!(api.abi_version, 2);
    assert!(api.send_prepared_audio_timed_generic.is_some());
}

#[test]
fn generic_all_sixteen_profiles_send_real_packets_and_finite_short_tails() {
    for profile in 1..=16 {
        for extra in [1, 7] {
            let remote = UdpSocket::bind("127.0.0.1:0").unwrap();
            remote
                .set_read_timeout(Some(Duration::from_millis(50)))
                .unwrap();
            let mut peer = selected_peer(profile, &remote);
            let unit = peer.codecs.as_ref().unwrap().packet_frames as usize;
            let count = unit * extra + 1;
            let pcm = vec![0.125; count];
            let timing = activate(&mut peer);
            let mut encoded = vec![0; 65503];
            let mut packet = vec![0; 65528];
            let mut consumed = 0;
            let mut represented = 0;
            let mut wire_frames = 0u64;
            let mut packets = 0;
            let mut complete = false;
            for _ in 0..64 {
                let flushing = consumed == count;
                let result = peer
                    .prepare_audio(&pcm[consumed..], &mut encoded, flushing)
                    .unwrap();
                consumed += result.consumed_frames;
                assert!(result.source_frames <= result.packet_frames);
                if result.encoded_bytes != 0 {
                    assert_eq!(result.source_start_frames, represented, "profile {profile}");
                    represented += u64::from(result.source_frames);
                    let payload = &encoded[..result.encoded_bytes];
                    let timestamp = (wire_frames * 1000 / u64::from(peer.sample_rate_hz())) as u32;
                    assert_eq!(
                        peer.send_prepared_audio_timed_generic(
                            payload,
                            result.packet_frames,
                            timestamp,
                            timing
                        )
                        .unwrap(),
                        TimedMediaSend::Accepted,
                        "profile {profile}"
                    );
                    if packets == 0 {
                        let length = remote.recv_from(&mut packet).unwrap().0;
                        let marker = parse_full_frame_packet(&packet[..length]).unwrap();
                        assert!(
                            marker.payload.is_empty(),
                            "reliable marker cannot retain PCM"
                        );
                        assert_eq!(marker.header.frame_type, 2);
                    }
                    let length = remote.recv_from(&mut packet).unwrap().0;
                    let mini = parse_mini_frame(&packet[..length]).unwrap();
                    assert_eq!(mini.header.timestamp, timestamp as u16);
                    assert_eq!(mini.payload, payload);
                    assert!(
                        peer.pending_reliable
                            .iter()
                            .all(|frame| frame.packet.len() == 12)
                    );
                    wire_frames += u64::from(result.packet_frames);
                    packets += 1;
                }
                if flushing && result.encoded_bytes == 0 && result.status == Status::Complete {
                    complete = true;
                    break;
                }
                assert!(result.consumed_frames != 0 || result.encoded_bytes != 0 || flushing);
            }
            assert!(complete, "profile {profile} must drain in bounded turns");
            assert!(packets != 0);
            assert_eq!(consumed, count);
            assert_eq!(
                represented, count as u64,
                "profile {profile} real source coverage"
            );
            assert!(wire_frames >= represented);
        }
    }
}

#[test]
fn generic_validation_precedes_protocol_mutation_and_preserves_fixed_g711_shape() {
    let remote = UdpSocket::bind("127.0.0.1:0").unwrap();
    let mut peer = selected_peer(1, &remote);
    assert!(matches!(
        peer.send_prepared_audio_timed_generic(
            &[0xff; 80],
            80,
            0,
            EgressTime {
                epoch: 0,
                deadline_ms: 500
            }
        ),
        Err(DialError::InvalidOptions)
    ));
    let timing = activate(&mut peer);
    let stale = EgressTime {
        epoch: timing.epoch - 1,
        ..timing
    };
    for send in [
        IaxPeer::send_prepared_audio_timed,
        IaxPeer::send_prepared_audio_timed_generic,
    ] {
        assert_eq!(
            send(&mut peer, &[], 0, 0, stale).unwrap(),
            TimedMediaSend::Expired
        );
    }
    for (bytes, frames) in [(&[][..], 0), (&[0xff; 80][..], 0), (&[0xff; 80][..], 81)] {
        assert!(
            peer.send_prepared_audio_timed_generic(bytes, frames, 0, timing)
                .is_err()
        );
        assert!(peer.pending_reliable.is_empty());
        assert_eq!(peer.voice_epoch, None);
    }
    assert!(
        peer.send_prepared_audio_timed_generic(&vec![0xff; 65504], 65504, 0, timing)
            .is_err()
    );
    assert!(peer.pending_reliable.is_empty());
    assert!(matches!(
        peer.send_prepared_audio_timed(&[0xff; 80], 80, 0, timing),
        Err(DialError::InvalidOptions)
    ));
    assert_eq!(
        peer.send_prepared_audio_timed_generic(&[0xff; 80], 80, 0, timing)
            .unwrap(),
        TimedMediaSend::Accepted
    );
}

#[test]
fn generic_backpressure_keeps_the_original_deadline_and_never_queues_pcm() {
    let remote = UdpSocket::bind("127.0.0.1:0").unwrap();
    let mut peer = selected_peer(16, &remote);
    let timing = activate(&mut peer);
    let mut encoded = [0; 2048];
    let result = peer
        .prepare_audio(&[0.125; 960], &mut encoded, false)
        .unwrap();
    assert!(result.encoded_bytes != 0);
    let payload = &encoded[..result.encoded_bytes];
    let fault = SendFault::set(remote.local_addr().unwrap(), std::io::ErrorKind::WouldBlock);
    for _ in 0..2 {
        assert_eq!(
            peer.send_prepared_audio_timed_generic(payload, result.packet_frames, 0, timing)
                .unwrap(),
            TimedMediaSend::WouldBlock
        );
    }
    assert_eq!(peer.pending_reliable.len(), 1);
    assert!(peer.pending_reliable[0].packet.len() == 12);
    peer.connected_at -= Duration::from_millis(501);
    assert_eq!(
        peer.send_prepared_audio_timed_generic(payload, result.packet_frames, 0, timing)
            .unwrap(),
        TimedMediaSend::Expired
    );
    drop(fault);
}

#[test]
fn generic_cannot_broaden_an_activated_private_phone_profile() {
    let remote = UdpSocket::bind("127.0.0.1:0").unwrap();
    let mut peer = selected_peer(1, &remote);
    peer.service.active = true;
    let timing = activate(&mut peer);
    assert!(matches!(
        peer.send_prepared_audio_timed_generic(&[0xff; 80], 80, 0, timing),
        Err(DialError::Provider(_))
    ));
    assert!(peer.pending_reliable.is_empty());
    assert_eq!(
        peer.send_prepared_audio_timed_generic(&[0xff; 160], 160, 0, timing)
            .unwrap(),
        TimedMediaSend::Accepted
    );
}

#[test]
fn generic_preserves_pending_legacy_pcm_until_actual_ack_without_losing_control() {
    use crate::protocol::{FullFrameHeader, IaxCommand, serialize_full_frame};
    for profile in [3, 16] {
        let remote = UdpSocket::bind("127.0.0.1:0").unwrap();
        remote
            .set_read_timeout(Some(Duration::from_millis(50)))
            .unwrap();
        let mut peer = selected_peer(profile, &remote);
        let unit = peer.codecs.as_ref().unwrap().packet_frames as usize;
        let mut encoded = [0; 2048];
        let result = peer
            .prepare_audio(&vec![0.125; unit], &mut encoded, false)
            .unwrap();
        assert!(result.encoded_bytes != 0);
        peer.send_prepared_audio(&encoded[..result.encoded_bytes], result.packet_frames, 0)
            .unwrap();
        let mut packet = [0; 2048];
        let length = remote.recv_from(&mut packet).unwrap().0;
        assert!(
            !parse_full_frame_packet(&packet[..length])
                .unwrap()
                .payload
                .is_empty()
        );
        assert_eq!(peer.retire_egress().unwrap(), EgressRetirement::Pending);
        assert_eq!(peer.retire_egress().unwrap(), EgressRetirement::Pending);
        assert!(matches!(
            peer.send_prepared_audio_timed_generic(
                &encoded[..result.encoded_bytes],
                result.packet_frames,
                0,
                EgressTime {
                    epoch: 2,
                    deadline_ms: 500
                }
            ),
            Err(DialError::InvalidOptions)
        ));
        assert!(peer.prepare_audio(&[], &mut encoded, true).is_err());
        peer.send_text(b"ordinary ASL control").unwrap();
        let length = remote.recv_from(&mut packet).unwrap().0;
        assert_eq!(
            parse_full_frame_packet(&packet[..length]).unwrap().payload,
            b"ordinary ASL control"
        );
        let ack = serialize_full_frame(
            &FullFrameHeader {
                source_call_number: 5678,
                destination_call_number: 1234,
                retransmission: false,
                timestamp: 0,
                outgoing_sequence: 1,
                incoming_sequence: 3,
                frame_type: 6,
                subclass: IaxCommand::Ack.subclass_value() as u8,
                subclass_is_log: false,
            },
            &[],
        )
        .unwrap();
        remote.send_to(&ack, peer.local_addr().unwrap()).unwrap();
        peer.poll_event(&mut [], &mut []).unwrap();
        assert_eq!(peer.retire_egress().unwrap(), EgressRetirement::Complete(2));
        let result = peer
            .prepare_audio(&vec![0.25; unit], &mut encoded, false)
            .unwrap();
        assert!(result.encoded_bytes != 0);
        assert_eq!(
            peer.send_prepared_audio_timed_generic(
                &encoded[..result.encoded_bytes],
                result.packet_frames,
                20,
                EgressTime {
                    epoch: 2,
                    deadline_ms: peer.elapsed_ms() + 500
                }
            )
            .unwrap(),
            TimedMediaSend::Accepted
        );
    }
}

#[test]
fn generic_ffi_reuses_sized_timing_validation_and_reports_all_ownership_outcomes() {
    use crate::ffi::rptadv_iax2_timed_send_v1;
    use std::{mem::size_of, ptr};
    let api = unsafe { &*crate::ffi::rptadv_iax2_client_descriptor_v2() };
    let send = api.send_prepared_audio_timed_generic.unwrap();
    let remote = UdpSocket::bind("127.0.0.1:0").unwrap();
    let mut peer = selected_peer(1, &remote);
    let time = activate(&mut peer);
    let handle = ptr::from_mut(&mut peer).cast();
    let bytes = [0xff; 80];
    let valid = rptadv_iax2_timed_send_v1 {
        struct_size: size_of::<rptadv_iax2_timed_send_v1>() as u32,
        abi_version: 1,
        egress_epoch: time.epoch,
        deadline_ms: time.deadline_ms,
        reserved: 0,
    };
    assert_eq!(
        unsafe { send(handle, bytes.as_ptr(), 80, 80, 0, ptr::null()) },
        -1
    );
    for (size, abi, reserved) in [
        (valid.struct_size - 1, 1, 0),
        (valid.struct_size, 2, 0),
        (valid.struct_size, 1, 1),
    ] {
        let timing = rptadv_iax2_timed_send_v1 {
            struct_size: size,
            abi_version: abi,
            reserved,
            ..valid
        };
        assert_eq!(
            unsafe { send(handle, bytes.as_ptr(), 80, 80, 0, &timing) },
            -1
        );
    }
    assert_eq!(
        unsafe { send(ptr::null_mut(), bytes.as_ptr(), 80, 80, 0, &valid) },
        -1
    );
    assert_eq!(unsafe { send(handle, ptr::null(), 80, 80, 0, &valid) }, -1);
    assert_eq!(
        unsafe { send(handle, bytes.as_ptr(), usize::MAX, 80, 0, &valid) },
        -1
    );
    assert_eq!(
        unsafe { api.send_prepared_audio_timed.unwrap()(handle, bytes.as_ptr(), usize::MAX, 80, 0, &valid) },
        -1
    );
    let stale = rptadv_iax2_timed_send_v1 {
        egress_epoch: 0,
        ..valid
    };
    assert_eq!(
        unsafe { send(handle, bytes.as_ptr(), 80, 80, 0, &stale) },
        2
    );
    let fault = SendFault::set(remote.local_addr().unwrap(), std::io::ErrorKind::WouldBlock);
    assert_eq!(
        unsafe { send(handle, bytes.as_ptr(), 80, 80, 0, &valid) },
        1
    );
    drop(fault);
    peer.poll_event(&mut [], &mut []).unwrap();
    assert_eq!(
        unsafe { send(handle, bytes.as_ptr(), 80, 80, 0, &valid) },
        0
    );
}

#[test]
fn generic_udp_commit_rechecks_expiry_after_protocol_marker_submission() {
    use super::{TIMED_COMMIT_GATE, TIMED_COMMIT_TEST_LOCK, TimedCommitGate};
    let _checkpoint_test = TIMED_COMMIT_TEST_LOCK.lock().unwrap();
    let remote = UdpSocket::bind("127.0.0.1:0").unwrap();
    remote
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    let mut peer = selected_peer(1, &remote);
    let timing = activate(&mut peer);
    let (reached, ready) = std::sync::mpsc::channel();
    let (release, wait) = std::sync::mpsc::channel();
    *TIMED_COMMIT_GATE.lock().unwrap() = Some(TimedCommitGate {
        remote: remote.local_addr().unwrap(),
        timestamp: 100,
        reached,
        release: wait,
    });
    let job = std::thread::spawn(move || {
        let result = peer.send_prepared_audio_timed_generic(
            &[0xff; 80],
            80,
            100,
            EgressTime {
                deadline_ms: peer.elapsed_ms() + 20,
                ..timing
            },
        );
        (peer, result)
    });
    ready.recv_timeout(Duration::from_secs(2)).unwrap();
    std::thread::sleep(Duration::from_millis(25));
    release.send(()).unwrap();
    let (_, result) = job.join().unwrap();
    assert_eq!(result.unwrap(), TimedMediaSend::Expired);
    let mut packet = [0; 2048];
    let length = remote.recv_from(&mut packet).unwrap().0;
    assert!(
        parse_full_frame_packet(&packet[..length])
            .unwrap()
            .payload
            .is_empty()
    );
    assert_eq!(
        remote.recv_from(&mut packet).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[test]
fn generic_rejects_malformed_compressed_payload_before_creating_a_marker() {
    let remote = UdpSocket::bind("127.0.0.1:0").unwrap();
    let mut peer = selected_peer(3, &remote);
    let timing = activate(&mut peer);
    assert!(matches!(
        peer.send_prepared_audio_timed_generic(&[0; 32], 160, 0, timing),
        Err(DialError::Provider(_))
    ));
    assert!(peer.pending_reliable.is_empty());
    assert_eq!(peer.voice_epoch, None);
}
