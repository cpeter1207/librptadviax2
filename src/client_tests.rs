use crate::{
    client::{DialError, DialOptions, IaxPeerEvent, dial_ulaw},
    codec::{CodecAdapter, G711Ulaw, IAX_FORMAT_ULAW, ULAW_SAMPLE_RATE_HZ},
    ffi::{
        RPTADV_IAX2_CLIENT_ABI_VERSION, RPTADV_IAX2_EVENT_AUDIO, RPTADV_IAX2_EVENT_NONE,
        RPTADV_IAX2_EVENT_TEXT, rptadv_iax2_client_descriptor_v2, rptadv_iax2_dial_options_v2,
    },
    information_elements::{InformationElement, serialize_information_elements},
    media::{VoiceFrame, parse_voice_frame},
    protocol::{
        FullFrameHeader, IaxCommand, decode_iax_command, encode_subclass, parse_full_frame_packet,
        serialize_full_frame,
    },
    session::CallSetupError,
};
use std::{ffi::c_void, net::UdpSocket, ptr, thread, time::Duration};

const LOCAL_CALL: u16 = 1234;
const REMOTE_CALL: u16 = 5678;
const ULAW: u32 = 0x4;

#[test]
fn formats_egress_codec_packet_timing_uses_retained_opus_provider() {
    use crate::{
        codec::providers::{CodecCatalog, ProfileId, ProviderSelection},
        formats::{FormatCatalog, FormatOffer},
    };
    let directory =
        std::path::PathBuf::from(std::env::var_os("RPTADV_CODEC_DIR").unwrap_or_default());
    let codecs = std::sync::Arc::new(
        CodecCatalog::load(&[ProviderSelection {
            path: directory.join("librptadv_codec_opus.so.1"),
            profiles: vec![ProfileId::Opus],
        }])
        .unwrap(),
    );
    let catalog = std::sync::Arc::new(FormatCatalog::new(codecs, &[ProfileId::Opus]).unwrap());
    let server = UdpSocket::bind("127.0.0.1:0").unwrap();
    server
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let remote = server.local_addr().unwrap();
    let responder = thread::spawn(move || {
        let mut bytes = [0; 1500];
        let (length, client) = server.recv_from(&mut bytes).unwrap();
        let new = parse_full_frame_packet(&bytes[..length]).unwrap();
        let elements =
            crate::information_elements::parse_information_elements(new.payload).unwrap();
        let offer = FormatOffer::parse(&elements);
        assert!(!elements.iter().any(|element| element.kind == 45));
        assert_eq!((offer.format, offer.capability), (1u64 << 34, 1u64 << 34));
        let mut accept = vec![0];
        accept.extend_from_slice(&(1u64 << 34).to_be_bytes());
        send_ie(
            &server,
            client,
            (REMOTE_CALL, LOCAL_CALL, 0, 1, IaxCommand::Accept),
            &[InformationElement {
                kind: 56,
                data: &accept,
            }],
        );
        server.recv_from(&mut bytes).unwrap();
        send_answer(&server, client, 1, 1);
        let (length, _) = server.recv_from(&mut bytes).unwrap();
        let VoiceFrame::Full { payload, .. } =
            parse_voice_frame(&bytes[..length], 1u64 << 34).unwrap()
        else {
            panic!("first Opus media must establish its full-frame format");
        };
        assert!(!payload.is_empty());
        assert_ne!(payload.len(), 960);
    });
    let mut peer = crate::client::dial(
        DialOptions {
            remote,
            local_call: LOCAL_CALL,
            local_node: "524950",
            remote_node: "506316",
            secret: "",
            timeout: Duration::from_secs(2),
        },
        catalog,
    )
    .unwrap();
    assert_eq!((peer.format(), peer.sample_rate_hz()), (1u64 << 34, 48000));
    let jitter = crate::jitter::fixture::Fixture::new();
    assert!(matches!(
        unsafe { peer.configure_private_jitter(jitter.descriptor(), [20, 40, 100]) },
        Err(DialError::InvalidOptions)
    ));
    let mut encoded = [0; 4000];
    let first = peer.prepare_audio(&[0.0; 37], &mut encoded, false).unwrap();
    assert_eq!((first.consumed_frames, first.encoded_bytes), (37, 0));
    let result = peer
        .prepare_audio(&[0.0; 923], &mut encoded, false)
        .unwrap();
    assert_eq!(
        (
            result.consumed_frames,
            result.source_start_frames,
            result.source_frames,
            result.packet_frames
        ),
        (923, 0, 648, 960)
    );
    assert_ne!(result.encoded_bytes, result.packet_frames as usize);
    assert_eq!(
        peer.send_prepared_audio(&encoded[..result.encoded_bytes], result.packet_frames, 100)
            .unwrap(),
        crate::client::MediaSend::Accepted
    );
    let tail = peer.prepare_audio(&[], &mut encoded, true).unwrap();
    assert_eq!(
        (
            tail.consumed_frames,
            tail.source_start_frames,
            tail.source_frames,
            tail.packet_frames
        ),
        (0, 648, 312, 960)
    );
    assert!(tail.encoded_bytes != 0);
    assert_eq!(
        peer.prepare_audio(&[], &mut encoded, true)
            .unwrap()
            .encoded_bytes,
        0
    );
    peer.reset_encoder().unwrap();
    let empty = peer.prepare_audio(&[], &mut encoded, true).unwrap();
    assert_eq!((empty.encoded_bytes, empty.packet_frames), (0, 0));
    responder.join().unwrap();
}

#[test]
fn ordered_catalog_advertises_exact_subset_and_accepts_offered_fallback() {
    use crate::{
        codec::providers::{CodecCatalog, ProfileId, ProviderSelection},
        formats::{FormatCatalog, FormatOffer, IaxFormat},
        information_elements::parse_information_elements,
    };
    use std::{path::PathBuf, sync::Arc};

    let directory = PathBuf::from(std::env::var_os("RPTADV_CODEC_DIR").unwrap_or_default());
    let codecs = CodecCatalog::load(&[
        ProviderSelection {
            path: directory.join("librptadv_codec_g711.so.1"),
            profiles: vec![ProfileId::G711Mu, ProfileId::G711A],
        },
        ProviderSelection {
            path: directory.join("librptadv_codec_opus.so.1"),
            profiles: vec![ProfileId::Opus],
        },
        ProviderSelection {
            path: directory.join("librptadv_codec_pcm.so.1"),
            profiles: vec![ProfileId::Pcm16],
        },
    ])
    .unwrap();
    let base = FormatCatalog::new(
        Arc::new(codecs),
        &[
            ProfileId::G711Mu,
            ProfileId::G711A,
            ProfileId::Opus,
            ProfileId::Pcm16,
        ],
    )
    .unwrap();
    let selected = base
        .select_order(&[ProfileId::Pcm16, ProfileId::Opus, ProfileId::G711A])
        .unwrap();
    assert!(selected.select_order(&[ProfileId::G711Mu]).is_err());
    let pcm16 = IaxFormat::for_profile(ProfileId::Pcm16).0;
    let opus = IaxFormat::for_profile(ProfileId::Opus).0;
    let alaw = IaxFormat::for_profile(ProfileId::G711A).0;
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let remote = socket.local_addr().unwrap();
    let responder = thread::spawn(move || {
        let mut bytes = [0; 1500];
        let (length, client) = socket.recv_from(&mut bytes).unwrap();
        let new = parse_full_frame_packet(&bytes[..length]).unwrap();
        let elements = parse_information_elements(new.payload).unwrap();
        let formats = FormatOffer::parse(&elements);
        assert_eq!(
            (formats.format, formats.capability),
            (pcm16, pcm16 | opus | alaw)
        );
        let preference = elements.iter().find(|element| element.kind == 45).unwrap();
        assert_eq!(preference.data, b"PfE");
        let mut accepted = [0; 9];
        accepted[1..].copy_from_slice(&opus.to_be_bytes());
        send_ie(
            &socket,
            client,
            (REMOTE_CALL, LOCAL_CALL, 0, 1, IaxCommand::Accept),
            &[InformationElement {
                kind: 56,
                data: &accepted,
            }],
        );
        socket.recv_from(&mut bytes).unwrap();
        send_answer(&socket, client, 1, 1);
    });
    let peer = crate::client::dial(
        DialOptions {
            remote,
            local_call: LOCAL_CALL,
            local_node: "524950",
            remote_node: "506316",
            secret: "",
            timeout: Duration::from_secs(2),
        },
        Arc::new(selected),
    )
    .unwrap();
    responder.join().unwrap();
    assert_eq!((peer.format(), peer.sample_rate_hz()), (opus, 48000));
}

fn interop_peer(ack_first: bool) -> (crate::client::IaxPeer, UdpSocket) {
    let server = UdpSocket::bind("127.0.0.1:0").unwrap();
    server
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let remote = server.local_addr().unwrap();
    let handshake = server.try_clone().unwrap();
    let responder = thread::spawn(move || {
        let mut bytes = [0; 1500];
        let (_, client) = handshake.recv_from(&mut bytes).unwrap();
        if ack_first {
            handshake
                .send_to(
                    &frame(REMOTE_CALL, LOCAL_CALL, 0, 1, IaxCommand::Ack, &[]),
                    client,
                )
                .unwrap();
            thread::sleep(Duration::from_millis(150));
        }
        send_ie(
            &handshake,
            client,
            (REMOTE_CALL, LOCAL_CALL, 0, 1, IaxCommand::Accept),
            &[InformationElement {
                kind: 9,
                data: &ULAW.to_be_bytes(),
            }],
        );
        handshake.recv_from(&mut bytes).unwrap();
        send_answer(&handshake, client, 1, 1);
    });
    let result = dial_ulaw(DialOptions {
        remote,
        local_call: LOCAL_CALL,
        local_node: "524950",
        remote_node: "506315",
        secret: "",
        timeout: Duration::from_secs(1),
    });
    responder.join().unwrap();
    let peer = result.unwrap();
    (peer, server)
}

#[test]
fn interop_setup_ack_waits_for_accept_without_retrying_new() {
    let _ = interop_peer(true);
}

#[test]
fn interop_future_radio_control_requests_retransmission_and_preserves_event_order() {
    let (mut peer, server) = interop_peer(false);
    let client = std::net::SocketAddr::from(([127, 0, 0, 1], peer.local_addr().unwrap().port()));
    let mut bytes = [0; 1500];
    let mut samples = [0.0; 160];
    let mut text = [0; 16];
    // The UNKEY overtakes KEY: request the missing sequence without delivering
    // either an early unkey or a synthetic hangup to the controller.
    for (sequence, subclass, retry, expected, reply, next_sequence) in [
        (3, 13, false, IaxPeerEvent::None, IaxCommand::Vnak, 2),
        (2, 12, false, IaxPeerEvent::RadioKey, IaxCommand::Ack, 3),
        (3, 13, true, IaxPeerEvent::RadioUnkey, IaxCommand::Ack, 4),
        (3, 13, true, IaxPeerEvent::None, IaxCommand::Ack, 4),
        (4, 12, false, IaxPeerEvent::RadioKey, IaxCommand::Ack, 5),
    ] {
        let mut control = frame(REMOTE_CALL, LOCAL_CALL, sequence, 1, IaxCommand::Ack, &[]);
        control[10] = 4;
        control[11] = subclass;
        if retry {
            control[2] |= 0x80;
        }
        server.send_to(&control, client).unwrap();
        thread::sleep(Duration::from_millis(10));
        assert_eq!(peer.poll_event(&mut samples, &mut text).unwrap(), expected);
        let (length, _) = server.recv_from(&mut bytes).unwrap();
        let response = parse_full_frame_packet(&bytes[..length]).unwrap();
        assert_eq!(decode_iax_command(&response.header).unwrap(), Some(reply));
        assert_eq!(response.header.incoming_sequence, next_sequence);
        if reply == IaxCommand::Vnak {
            assert_eq!(response.header.outgoing_sequence, 2);
            assert!(!response.header.retransmission);
        }
        assert_eq!(
            peer.radio_ingress(),
            (
                u64::from(next_sequence >= 4),
                (expected == IaxPeerEvent::RadioKey).then_some(u64::from(next_sequence == 5)),
                None,
            )
        );
    }
    peer.send_text(b"still linked").unwrap();
    let (length, _) = server.recv_from(&mut bytes).unwrap();
    let sent = parse_full_frame_packet(&bytes[..length]).unwrap();
    assert_eq!(
        (sent.header.outgoing_sequence, sent.header.incoming_sequence),
        (1, 5)
    );
    assert_eq!(sent.payload, b"still linked");
}

fn queue_ordinary_voice(
    fixture: &crate::jitter::fixture::Fixture,
    peer: &mut crate::client::IaxPeer,
    server: &UdpSocket,
    client: std::net::SocketAddr,
) -> u64 {
    let mut output = [0.0; 160];
    let mut text = [0; 16];
    let mut voice = [0x80; 164];
    voice[..2].copy_from_slice(&REMOTE_CALL.to_be_bytes());
    voice[2..4].copy_from_slice(&1000u16.to_be_bytes());
    let position = (1_u64 << 32) + 1000;
    fixture.packet(10_000_000_000, position * 8, &voice[4..], 0);
    server.send_to(&voice, client).unwrap();
    for _ in 0..100 {
        assert_eq!(
            peer.poll_event(&mut output, &mut text).unwrap(),
            IaxPeerEvent::None
        );
        if !fixture.puts().is_empty() {
            break;
        }
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(fixture.puts().len(), 1);
    position
}

#[test]
fn accepted_explicit_unkey_is_visible_before_legacy_jitter_drain_notification() {
    use crate::jitter::fixture::Fixture;

    let fixture = Fixture::new();
    let (mut peer, server) = interop_peer(false);
    unsafe { peer.configure_jitter(fixture.descriptor()) }.unwrap();
    let client = std::net::SocketAddr::from(([127, 0, 0, 1], peer.local_addr().unwrap().port()));
    let mut output = [0.0; 160];
    let mut text = [0; 16];
    assert!(peer.observe_radio_rendered().unwrap().is_none());
    let position = queue_ordinary_voice(&fixture, &mut peer, &server, client);
    let (serial, key, original) = peer.radio_ingress();
    assert_eq!((serial, key), (0, None));
    let original = original.unwrap();
    assert_eq!((original.position, original.unkey_serial), (position, 0));

    let mut unkey = frame(REMOTE_CALL, LOCAL_CALL, 2, 1, IaxCommand::Ack, &[]);
    unkey[10] = 4;
    unkey[11] = 13;
    server.send_to(&unkey, client).unwrap();
    for _ in 0..100 {
        assert_eq!(
            peer.poll_event(&mut output, &mut text).unwrap(),
            IaxPeerEvent::None,
            "generic unkey is still delayed by the native playout tail"
        );
        if peer.radio_ingress().0 == 1 {
            break;
        }
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(peer.radio_ingress().0, 1);
    assert_eq!(peer.radio_ingress(), (1, None, Some(original)));
    fixture.release_next();
    assert_eq!(
        peer.poll_event(&mut output, &mut text).unwrap(),
        IaxPeerEvent::Audio(160)
    );
    // A real packet without an accepted KEY remains ordinary audio only.
    assert!(peer.observe_radio_rendered().unwrap().is_none());
    assert_eq!(
        peer.poll_event(&mut output, &mut text).unwrap(),
        IaxPeerEvent::RadioUnkey
    );
    assert_eq!(
        peer.radio_ingress().0,
        1,
        "drain completion is not a new edge"
    );
}

fn ingress_record() -> crate::async_ffi::RadioIngressObservation {
    crate::async_ffi::RadioIngressObservation {
        struct_size: 40,
        abi_version: 1,
        explicit_unkey_serial: u64::MAX,
        voice_position: 0,
        voice_age_ns: u64::MAX,
        voice_unkey_serial: u64::MAX,
        key_unkey_serial: u64::MAX,
    }
}

fn rendered_record() -> crate::async_ffi::RadioRenderedObservation {
    use crate::async_ffi::RadioRenderedObservation;

    RadioRenderedObservation {
        struct_size: size_of::<RadioRenderedObservation>() as u32,
        abi_version: 1,
        position: 0,
        age_ns: 0,
        unkey_serial: 0,
        frames: 1,
    }
}

pub(crate) fn assert_radio_rendering_unavailable(peer: &mut crate::client::IaxPeer) {
    let api = unsafe { &*crate::async_ffi::rptadv_iax2_async_descriptor_v1() };
    let mut output = rendered_record();
    assert_eq!(
        unsafe { (api.peer_radio_rendered)(ptr::from_mut(peer).cast(), &mut output) },
        -1
    );
    assert_eq!((output.frames, output.age_ns), (1, 0));
}

#[test]
fn ordinary_radio_slots_reject_ineligible_owners_and_preserve_caller_storage() {
    use crate::async_ffi::{RadioIngressObservation, rptadv_iax2_async_descriptor_v1};

    let (mut peer, _server) = interop_peer(false);
    assert_radio_rendering_unavailable(&mut peer);
    let fixture = crate::jitter::fixture::Fixture::new();
    unsafe { peer.configure_jitter(fixture.descriptor()) }.unwrap();
    let api = unsafe { &*rptadv_iax2_async_descriptor_v1() };
    let owner = ptr::from_mut(&mut peer).cast();
    let mut ingress = ingress_record();
    let mut rendered = rendered_record();
    // Keep both actual allocations live and full-sized even for a short advertised record.
    assert_eq!(
        unsafe { (api.peer_radio_ingress)(owner, ptr::null_mut()) },
        -1
    );
    assert_eq!(
        unsafe { (api.peer_radio_rendered)(owner, ptr::null_mut()) },
        -1
    );
    for (handle, size, version) in [(owner, 39, 1), (owner, 40, 2), (ptr::null_mut(), 40, 1)] {
        ingress.struct_size = size;
        ingress.abi_version = version;
        rendered.struct_size = size;
        rendered.abi_version = version;
        assert_eq!(
            unsafe { (api.peer_radio_ingress)(handle, &mut ingress) },
            -1
        );
        assert_eq!(
            unsafe { (api.peer_radio_rendered)(handle, &mut rendered) },
            -1
        );
        assert_eq!(ingress.explicit_unkey_serial, u64::MAX);
        assert_eq!((rendered.frames, rendered.age_ns), (1, 0));
    }
    ingress = ingress_record();
    ingress.struct_size = size_of::<RadioIngressObservation>() as u32;
    ingress.key_unkey_serial = 0;
    assert_eq!(unsafe { (api.peer_radio_ingress)(owner, &mut ingress) }, 0);
    assert_eq!(ingress.explicit_unkey_serial, 0);
    assert_eq!(ingress.key_unkey_serial, u64::MAX);
    assert_eq!(ingress.voice_age_ns, u64::MAX);
    assert_eq!((ingress.voice_position, ingress.voice_unkey_serial), (0, 0));

    let clock = crate::client::SourceTimeInput {
        host_clock_epoch: 7,
        reference_now_ns: 5_000_000_000,
        acknowledged_media_epoch: 1,
    };
    let first = peer
        .poll_timed(&mut [0.; 160], &mut [0; 16], clock)
        .unwrap();
    assert_eq!(first.event, IaxPeerEvent::None);
    assert_radio_rendering_unavailable(&mut peer);
    let next = peer
        .poll_timed(&mut [0.; 160], &mut [0; 16], clock)
        .unwrap();
    assert_eq!(next, first);
}

#[test]
fn ordinary_radio_descriptor_correlates_ingress_with_the_rendered_packet() {
    use crate::async_ffi::{
        RadioIngressObservation, RadioRenderedObservation, rptadv_iax2_async_descriptor_v1,
    };
    use crate::jitter::fixture::Fixture;

    let fixture = Fixture::new();
    let (mut peer, server) = interop_peer(false);
    unsafe { peer.configure_jitter(fixture.descriptor()) }.unwrap();
    let api = unsafe { &*rptadv_iax2_async_descriptor_v1() };
    let mut rendered = rendered_record();
    // Opt in before receiving voice. Only this owner polls and reads the peer.
    let read_rendered = |peer: &mut crate::client::IaxPeer,
                         output: &mut RadioRenderedObservation| {
        assert_eq!(
            unsafe { (api.peer_radio_rendered)(ptr::from_mut(peer).cast(), output) },
            0
        );
    };
    read_rendered(&mut peer, &mut rendered);
    assert_eq!((rendered.frames, rendered.age_ns), (0, u64::MAX));

    let client = std::net::SocketAddr::from(([127, 0, 0, 1], peer.local_addr().unwrap().port()));
    let mut pcm = [0.0; 160];
    let mut text = [0; 16];
    let mut key = frame(REMOTE_CALL, LOCAL_CALL, 2, 1, IaxCommand::Ack, &[]);
    key[10] = 4;
    key[11] = 12;
    server.send_to(&key, client).unwrap();
    let mut keyed = false;
    for _ in 0..100 {
        match peer.poll_event(&mut pcm, &mut text).unwrap() {
            IaxPeerEvent::RadioKey => {
                keyed = true;
                break;
            }
            IaxPeerEvent::None => thread::sleep(Duration::from_millis(1)),
            other => panic!("unexpected event before key {other:?}"),
        }
    }
    assert!(keyed);

    let position = queue_ordinary_voice(&fixture, &mut peer, &server, client);
    let mut ingress = ingress_record();
    let read_ingress = |peer: &mut crate::client::IaxPeer, output: &mut RadioIngressObservation| {
        assert_eq!(
            unsafe { (api.peer_radio_ingress)(ptr::from_mut(peer).cast(), output) },
            0
        );
    };
    read_ingress(&mut peer, &mut ingress);
    assert_eq!(ingress.struct_size, 40);
    assert_eq!(
        ingress.key_unkey_serial,
        u64::MAX,
        "prefix caller owns the suffix"
    );
    assert_eq!(ingress.voice_position, position);
    ingress.struct_size = size_of::<RadioIngressObservation>() as u32;
    read_ingress(&mut peer, &mut ingress);
    assert_eq!(ingress.struct_size, 48);
    assert_eq!(ingress.voice_position, position);
    assert_ne!(ingress.voice_age_ns, u64::MAX);
    assert_eq!(ingress.explicit_unkey_serial, 0);
    assert_eq!(ingress.key_unkey_serial, 0);
    assert_eq!(ingress.voice_unkey_serial, 0);
    read_rendered(&mut peer, &mut rendered);
    assert_eq!(
        rendered.frames, 0,
        "queued voice has not reached the decoder"
    );

    fixture.release_next();
    assert_eq!(
        peer.poll_event(&mut pcm, &mut text).unwrap(),
        IaxPeerEvent::Audio(160)
    );
    read_rendered(&mut peer, &mut rendered);
    assert_eq!(rendered.frames, 160);
    assert_eq!(rendered.position, ingress.voice_position);
    assert_eq!(rendered.unkey_serial, ingress.voice_unkey_serial);
    assert_ne!(rendered.age_ns, u64::MAX);
    assert!(rendered.age_ns >= ingress.voice_age_ns);

    assert_eq!(
        peer.poll_event(&mut pcm, &mut text).unwrap(),
        IaxPeerEvent::None
    );
    read_rendered(&mut peer, &mut rendered);
    assert_eq!((rendered.frames, rendered.age_ns), (0, u64::MAX));
    assert_eq!((rendered.position, rendered.unkey_serial), (0, 0));
}

#[test]
fn interop_old_frames_cannot_retire_sent_frames_or_be_blocked_by_the_send_window() {
    let (mut peer, server) = interop_peer(false);
    let client = std::net::SocketAddr::from(([127, 0, 0, 1], peer.local_addr().unwrap().port()));
    let mut bytes = [0; 1500];
    for _ in 0..64 {
        peer.send_text(b"retained").unwrap();
        server.recv_from(&mut bytes).unwrap();
    }
    for acknowledgement in [0, 65] {
        for (frame_type, subclass) in [(6, 2), (2, 4), (10, 0)] {
            // Consumed PING, voice and CNG have obsolete or impossible ACK
            // fields. None can retire newer sends or be blocked by the full window.
            let mut packet = frame(
                REMOTE_CALL,
                LOCAL_CALL,
                1,
                acknowledgement,
                IaxCommand::Ping,
                &[],
            );
            packet[10] = frame_type;
            packet[11] = subclass;
            server.send_to(&packet, client).unwrap();
            thread::sleep(Duration::from_millis(10));
            assert_eq!(
                peer.poll_event(&mut [0.0; 160], &mut [0; 16]).unwrap(),
                IaxPeerEvent::None
            );
            let (length, _) = server.recv_from(&mut bytes).unwrap();
            let response = parse_full_frame_packet(&bytes[..length]).unwrap();
            assert_eq!(
                decode_iax_command(&response.header),
                Ok(Some(IaxCommand::Ack))
            );
            assert_eq!(response.header.incoming_sequence, 2);
            assert!(matches!(
                peer.send_text(b"must stay full"),
                Err(DialError::ReliableWindowFull)
            ));
        }
    }
}

#[test]
fn interop_vnak_retransmits_retained_frames_without_consuming_sequence_or_retry_budget() {
    let (mut peer, server) = interop_peer(false);
    let client = std::net::SocketAddr::from(([127, 0, 0, 1], peer.local_addr().unwrap().port()));
    let mut bytes = [0; 1500];
    let mut samples = [0.0; 160];
    let mut text = [0; 16];
    for payload in [b"first".as_slice(), b"second", b"third"] {
        peer.send_text(payload).unwrap();
        server.recv_from(&mut bytes).unwrap();
    }
    peer.set_product_deadline(u64::MAX).unwrap();
    // Retire only the first retained frame before recording the real protocol
    // deadline. An ACK's outgoing sequence is intentionally unsequenced.
    server
        .send_to(
            &frame(REMOTE_CALL, LOCAL_CALL, 199, 2, IaxCommand::Ack, &[]),
            client,
        )
        .unwrap();
    thread::sleep(Duration::from_millis(10));
    assert_eq!(
        peer.poll_event(&mut samples, &mut text).unwrap(),
        IaxPeerEvent::None
    );
    let retry_deadline = peer.wait_state().deadline;
    assert!(retry_deadline.is_some());
    // More requests than the normal retry limit must not consume that budget.
    // VNAK requests sequence 2 inclusively and never retransmits retired 1.
    for outgoing in [200, 2, 255, 0, 127, 128] {
        server
            .send_to(
                &frame(REMOTE_CALL, LOCAL_CALL, outgoing, 2, IaxCommand::Vnak, &[]),
                client,
            )
            .unwrap();
        thread::sleep(Duration::from_millis(10));
        assert_eq!(
            peer.poll_event(&mut samples, &mut text).unwrap(),
            IaxPeerEvent::None
        );
        for (sequence, payload) in [(2, b"second".as_slice()), (3, b"third".as_slice())] {
            let (length, _) = server.recv_from(&mut bytes).unwrap();
            let resent = parse_full_frame_packet(&bytes[..length]).unwrap();
            assert_eq!(resent.header.outgoing_sequence, sequence);
            assert_eq!(resent.header.incoming_sequence, 2);
            assert!(resent.header.retransmission);
            assert_eq!(resent.payload, payload);
        }
        assert_eq!(peer.wait_state().deadline, retry_deadline);
    }
    peer.send_text(b"fourth").unwrap();
    let (length, _) = server.recv_from(&mut bytes).unwrap();
    let sent = parse_full_frame_packet(&bytes[..length]).unwrap();
    assert_eq!(
        (sent.header.outgoing_sequence, sent.header.incoming_sequence),
        (4, 2)
    );
    assert_eq!(sent.payload, b"fourth");
}

#[test]
fn interop_lag_probe_echoes_timestamp_and_preserves_following_voice() {
    let (mut peer, server) = interop_peer(false);
    let destination =
        std::net::SocketAddr::from(([127, 0, 0, 1], peer.local_addr().unwrap().port()));
    let mut request = frame(REMOTE_CALL, LOCAL_CALL, 2, 1, IaxCommand::LagRq, &[]);
    // The original request was lost; its first observed retry still needs a reliable reply.
    request[2] |= 0x80;
    request[4..8].copy_from_slice(&10880u32.to_be_bytes());
    server.send_to(&request, destination).unwrap();
    thread::sleep(Duration::from_millis(10));
    assert_eq!(peer.poll_ulaw(&mut [0.0; 160]).unwrap(), None);
    let mut bytes = [0; 1500];
    let (length, _) = server.recv_from(&mut bytes).unwrap();
    let response = parse_full_frame_packet(&bytes[..length]).unwrap();
    assert_eq!(
        decode_iax_command(&response.header).unwrap(),
        Some(IaxCommand::LagRp)
    );
    assert_eq!(
        (
            response.header.timestamp,
            response.header.outgoing_sequence,
            response.header.incoming_sequence
        ),
        (10880, 1, 3)
    );
    thread::sleep(Duration::from_millis(2050));
    assert_eq!(peer.poll_ulaw(&mut [0.0; 160]).unwrap(), None);
    let (length, _) = server.recv_from(&mut bytes).unwrap();
    assert!(
        parse_full_frame_packet(&bytes[..length])
            .unwrap()
            .header
            .retransmission
    );
    server
        .send_to(
            &frame(REMOTE_CALL, LOCAL_CALL, 3, 2, IaxCommand::Ack, &[]),
            destination,
        )
        .unwrap();
    thread::sleep(Duration::from_millis(10));
    assert_eq!(peer.poll_ulaw(&mut [0.0; 160]).unwrap(), None);
    let mut reply = frame(REMOTE_CALL, LOCAL_CALL, 3, 2, IaxCommand::LagRp, &[]);
    reply[4..8].copy_from_slice(&10880u32.to_be_bytes());
    server.send_to(&reply, destination).unwrap();
    thread::sleep(Duration::from_millis(10));
    assert_eq!(peer.poll_ulaw(&mut [0.0; 160]).unwrap(), None);
    let (length, _) = server.recv_from(&mut bytes).unwrap();
    let ack = parse_full_frame_packet(&bytes[..length]).unwrap();
    assert_eq!(
        decode_iax_command(&ack.header).unwrap(),
        Some(IaxCommand::Ack)
    );
    assert_eq!(ack.header.incoming_sequence, 4);
    assert_eq!(ack.header.timestamp, 10880);
    let mut voice = make_full_voice(REMOTE_CALL, LOCAL_CALL, 4, &[0xff; 160]);
    voice[8] = 4;
    voice[9] = 2;
    server.send_to(&voice, destination).unwrap();
    thread::sleep(Duration::from_millis(10));
    assert_eq!(peer.poll_ulaw(&mut [0.0; 160]).unwrap(), Some(160));
}

#[test]
fn interop_first_voice_bootstraps_codec_before_mini_frames() {
    let (mut peer, server) = interop_peer(false);
    peer.send_ulaw(&[0.0; 160], 20).unwrap();
    let mut bytes = [0; 1500];
    let (length, _) = server.recv_from(&mut bytes).unwrap();
    let voice = parse_full_frame_packet(&bytes[..length])
        .expect("first voice must establish the codec with a full frame");
    assert_eq!(
        (
            voice.header.frame_type,
            voice.header.subclass,
            voice.header.outgoing_sequence,
            voice.header.incoming_sequence,
            voice.header.timestamp
        ),
        (2, 4, 1, 2, 20)
    );
    assert_eq!(voice.payload, &[0xff; 160]);
    peer.send_ulaw(&[0.0; 160], 40).unwrap();
    let (length, _) = server.recv_from(&mut bytes).unwrap();
    assert!(matches!(
        parse_voice_frame(&bytes[..length], u64::from(ULAW)).unwrap(),
        VoiceFrame::Mini { .. }
    ));
    peer.send_text(b"K? * 524950 0 0").unwrap();
    let (length, _) = server.recv_from(&mut bytes).unwrap();
    assert_eq!(
        parse_full_frame_packet(&bytes[..length])
            .unwrap()
            .header
            .outgoing_sequence,
        2
    );
}

#[test]
fn interop_full_voice_is_acknowledged_and_advances_ping_sequence() {
    let (mut peer, server) = interop_peer(false);
    let mut voice = make_full_voice(REMOTE_CALL, LOCAL_CALL, 4, &[0xff; 160]);
    voice[8] = 2;
    voice[9] = 1;
    let destination =
        std::net::SocketAddr::from(([127, 0, 0, 1], peer.local_addr().unwrap().port()));
    server.send_to(&voice, destination).unwrap();
    let mut pcm = [1.0; 160];
    let deadline = std::time::Instant::now() + Duration::from_secs(1);
    while peer.poll_ulaw(&mut pcm).unwrap().is_none() {
        assert!(std::time::Instant::now() < deadline);
        thread::yield_now();
    }
    assert_eq!(pcm, [0.0; 160]);
    let mut bytes = [0; 1500];
    let (length, _) = server
        .recv_from(&mut bytes)
        .expect("full voice must be ACKed");
    let ack = parse_full_frame_packet(&bytes[..length]).unwrap();
    assert_eq!(
        decode_iax_command(&ack.header).unwrap(),
        Some(IaxCommand::Ack)
    );
    assert_eq!(ack.header.incoming_sequence, 3);
    voice[2] |= 0x80;
    server.send_to(&voice, destination).unwrap();
    thread::sleep(Duration::from_millis(10));
    assert_eq!(peer.poll_ulaw(&mut pcm).unwrap(), None);
    server.recv_from(&mut bytes).unwrap();
    server
        .send_to(
            &frame(REMOTE_CALL, LOCAL_CALL, 3, 1, IaxCommand::Ping, &[]),
            destination,
        )
        .unwrap();
    thread::sleep(Duration::from_millis(10));
    assert_eq!(peer.poll_ulaw(&mut pcm).unwrap(), None);
    let (length, _) = server.recv_from(&mut bytes).unwrap();
    let pong = parse_full_frame_packet(&bytes[..length]).unwrap();
    assert_eq!(
        decode_iax_command(&pong.header).unwrap(),
        Some(IaxCommand::Pong)
    );
    assert_eq!(pong.header.incoming_sequence, 4);
    server.send_to(&voice, destination).unwrap();
    thread::sleep(Duration::from_millis(10));
    assert_eq!(peer.poll_ulaw(&mut pcm).unwrap(), None);
    let (length, _) = server.recv_from(&mut bytes).unwrap();
    assert_eq!(
        parse_full_frame_packet(&bytes[..length])
            .unwrap()
            .header
            .incoming_sequence,
        4
    );
}

#[test]
fn interop_crossed_voice_allows_outstanding_cumulative_ack() {
    let (mut peer, server) = interop_peer(false);
    peer.send_ulaw(&[0.0; 160], 20).unwrap();
    let mut bytes = [0; 1500];
    let (_, destination) = server.recv_from(&mut bytes).unwrap();
    let mut voice = make_full_voice(REMOTE_CALL, LOCAL_CALL, 4, &[0xff; 160]);
    voice[8] = 2;
    voice[9] = 1;
    server.send_to(&voice, destination).unwrap();
    thread::sleep(Duration::from_millis(10));
    assert_eq!(peer.poll_ulaw(&mut [0.0; 160]).unwrap(), Some(160));
    server.recv_from(&mut bytes).unwrap();
    server
        .send_to(
            &frame(REMOTE_CALL, LOCAL_CALL, 3, 1, IaxCommand::Ping, &[]),
            destination,
        )
        .unwrap();
    thread::sleep(Duration::from_millis(10));
    assert_eq!(peer.poll_ulaw(&mut [0.0; 160]).unwrap(), None);
    let (length, _) = server.recv_from(&mut bytes).unwrap();
    assert_eq!(
        decode_iax_command(&parse_full_frame_packet(&bytes[..length]).unwrap().header).unwrap(),
        Some(IaxCommand::Pong)
    );
    voice[8] = 4;
    voice[9] = 4;
    server.send_to(&voice, destination).unwrap();
    thread::sleep(Duration::from_millis(10));
    assert!(matches!(
        peer.poll_ulaw(&mut [0.0; 160]),
        Err(DialError::Protocol(
            crate::session::CallSetupError::SequenceMismatch { .. }
        ))
    ));
}

#[test]
fn interop_ack_overtaking_earlier_voice_keeps_audio_and_control_deliverable() {
    let (mut peer, server) = interop_peer(false);
    peer.send_ulaw(&[0.0; 160], 20).unwrap();
    let mut bytes = [0; 1500];
    let (_, destination) = server.recv_from(&mut bytes).unwrap();
    server
        .send_to(
            &frame(REMOTE_CALL, LOCAL_CALL, 2, 2, IaxCommand::Ack, &[]),
            destination,
        )
        .unwrap();
    thread::sleep(Duration::from_millis(10));
    assert_eq!(peer.poll_ulaw(&mut [0.0; 160]).unwrap(), None);
    let mut voice = make_full_voice(REMOTE_CALL, LOCAL_CALL, 4, &[0xff; 160]);
    voice[8] = 2;
    voice[9] = 1;
    server.send_to(&voice, destination).unwrap();
    thread::sleep(Duration::from_millis(10));
    assert_eq!(peer.poll_ulaw(&mut [0.0; 160]).unwrap(), Some(160));
    server.recv_from(&mut bytes).unwrap();
    server
        .send_to(
            &frame(REMOTE_CALL, LOCAL_CALL, 3, 1, IaxCommand::Ping, &[]),
            destination,
        )
        .unwrap();
    thread::sleep(Duration::from_millis(10));
    assert_eq!(peer.poll_ulaw(&mut [0.0; 160]).unwrap(), None);
    let (length, _) = server.recv_from(&mut bytes).unwrap();
    assert_eq!(
        decode_iax_command(&parse_full_frame_packet(&bytes[..length]).unwrap().header).unwrap(),
        Some(IaxCommand::Pong)
    );
}

fn send_answer(socket: &UdpSocket, client: std::net::SocketAddr, oseq: u8, iseq: u8) {
    let mut answer = frame(REMOTE_CALL, LOCAL_CALL, oseq, iseq, IaxCommand::Ack, &[]);
    answer[10] = 4;
    answer[11] = 4;
    socket.send_to(&answer, client).unwrap();
    let mut bytes = [0; 1500];
    let (length, _) = socket.recv_from(&mut bytes).unwrap();
    let ack = parse_full_frame_packet(&bytes[..length]).unwrap();
    assert_eq!(
        decode_iax_command(&ack.header).unwrap(),
        Some(IaxCommand::Ack)
    );
    assert_eq!(ack.header.incoming_sequence, oseq.wrapping_add(1));
}

fn frame(
    source: u16,
    destination: u16,
    oseq: u8,
    iseq: u8,
    command: IaxCommand,
    payload: &[u8],
) -> Vec<u8> {
    serialize_full_frame(
        &FullFrameHeader {
            source_call_number: source,
            retransmission: false,
            destination_call_number: destination,
            timestamp: 0,
            outgoing_sequence: oseq,
            incoming_sequence: iseq,
            frame_type: 6,
            subclass: encode_subclass(command.subclass_value()).unwrap(),
            subclass_is_log: false,
        },
        payload,
    )
    .unwrap()
}

fn send_ie(
    socket: &UdpSocket,
    peer: std::net::SocketAddr,
    header: (u16, u16, u8, u8, IaxCommand),
    ies: &[InformationElement<'_>],
) {
    let payload = serialize_information_elements(ies).unwrap();
    socket
        .send_to(
            &frame(header.0, header.1, header.2, header.3, header.4, &payload),
            peer,
        )
        .unwrap();
}

fn make_full_voice(source: u16, destination: u16, format: u8, payload: &[u8]) -> Vec<u8> {
    serialize_full_frame(
        &FullFrameHeader {
            source_call_number: source,
            retransmission: false,
            destination_call_number: destination,
            timestamp: 20,
            outgoing_sequence: 0,
            incoming_sequence: 0,
            frame_type: 2,
            subclass: format,
            subclass_is_log: false,
        },
        payload,
    )
    .unwrap()
}

#[test]
fn retries_new_as_retransmission_when_setup_response_is_lost() {
    let server = UdpSocket::bind("127.0.0.1:0").unwrap();
    server
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let remote = server.local_addr().unwrap();
    let responder = thread::spawn(move || {
        let mut bytes = [0_u8; 1500];
        let (length, client) = server.recv_from(&mut bytes).unwrap();
        let first = parse_full_frame_packet(&bytes[..length]).unwrap();
        assert_eq!(
            decode_iax_command(&first.header).unwrap(),
            Some(IaxCommand::New)
        );
        assert!(!first.header.retransmission);
        let first_header = first.header;
        let first_payload = first.payload.to_vec();

        let (length, _) = server.recv_from(&mut bytes).unwrap();
        let retry = parse_full_frame_packet(&bytes[..length]).unwrap();
        assert!(retry.header.retransmission);
        assert_eq!(
            retry.header.source_call_number,
            first_header.source_call_number
        );
        assert_eq!(
            retry.header.destination_call_number,
            first_header.destination_call_number
        );
        assert_eq!(
            retry.header.outgoing_sequence,
            first_header.outgoing_sequence
        );
        assert_eq!(retry.header.incoming_sequence, 0);
        assert_eq!(retry.payload, first_payload);

        let rejected = frame(REMOTE_CALL, LOCAL_CALL, 0, 1, IaxCommand::Reject, &[]);
        server.send_to(&rejected, client).unwrap();
        let (length, _) = server.recv_from(&mut bytes).unwrap();
        let acknowledgement = parse_full_frame_packet(&bytes[..length]).unwrap();
        assert_eq!(
            decode_iax_command(&acknowledgement.header).unwrap(),
            Some(IaxCommand::Ack)
        );
    });

    let result = dial_ulaw(DialOptions {
        remote,
        local_call: LOCAL_CALL,
        local_node: "524950",
        remote_node: "506315",
        secret: "",
        timeout: Duration::from_millis(800),
    });
    assert!(matches!(result, Err(DialError::Rejected)));
    responder.join().unwrap();
}

#[test]
fn retries_linked_text_as_retransmission_when_ack_is_lost() {
    let server = UdpSocket::bind("127.0.0.1:0").unwrap();
    server
        .set_read_timeout(Some(Duration::from_millis(25)))
        .unwrap();
    let address = server.local_addr().unwrap();
    let handshake = server.try_clone().unwrap();
    let responder = thread::spawn(move || {
        let mut bytes = [0_u8; 1500];
        let (length, client) = handshake.recv_from(&mut bytes).unwrap();
        let initial = parse_full_frame_packet(&bytes[..length]).unwrap();
        assert_eq!(
            decode_iax_command(&initial.header).unwrap(),
            Some(IaxCommand::New)
        );
        let format = ULAW.to_be_bytes();
        send_ie(
            &handshake,
            client,
            (REMOTE_CALL, LOCAL_CALL, 0, 1, IaxCommand::Accept),
            &[InformationElement {
                kind: 9,
                data: &format,
            }],
        );
        let (length, _) = handshake.recv_from(&mut bytes).unwrap();
        assert_eq!(
            decode_iax_command(&parse_full_frame_packet(&bytes[..length]).unwrap().header).unwrap(),
            Some(IaxCommand::Ack)
        );
        send_answer(&handshake, client, 1, 1);
    });

    let mut peer = dial_ulaw(DialOptions {
        remote: address,
        local_call: LOCAL_CALL,
        local_node: "524950",
        remote_node: "506315",
        secret: "",
        timeout: Duration::from_secs(1),
    })
    .unwrap();
    responder.join().unwrap();
    peer.send_text(b"status").unwrap();

    let mut bytes = [0_u8; 1500];
    let (length, client) = server.recv_from(&mut bytes).unwrap();
    let original = parse_full_frame_packet(&bytes[..length]).unwrap();
    let original_header = original.header;
    let original_payload = original.payload.to_vec();
    assert_eq!(original_header.frame_type, 7);
    assert!(!original_header.retransmission);
    assert_eq!(original_payload, b"status");

    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    let mut retried = None;
    while std::time::Instant::now() < deadline {
        assert_eq!(
            peer.poll_event(&mut [], &mut []).unwrap(),
            IaxPeerEvent::None
        );
        match server.recv_from(&mut bytes) {
            Ok((length, _)) => {
                retried = Some(parse_full_frame_packet(&bytes[..length]).unwrap());
                break;
            }
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(error) => panic!("unexpected UDP receive failure: {error}"),
        }
    }

    let retry = retried.expect("linked text must be retransmitted after a lost ACK");
    assert!(retry.header.retransmission);
    assert_eq!(
        retry.header.outgoing_sequence,
        original_header.outgoing_sequence
    );
    assert_eq!(retry.payload, original_payload);

    let acknowledgement = frame(
        REMOTE_CALL,
        LOCAL_CALL,
        2,
        original_header.outgoing_sequence.wrapping_add(1),
        IaxCommand::Ack,
        &[],
    );
    server.send_to(&acknowledgement, client).unwrap();
    assert_eq!(
        peer.poll_event(&mut [], &mut []).unwrap(),
        IaxPeerEvent::None
    );

    let deadline = std::time::Instant::now() + Duration::from_millis(2200);
    while std::time::Instant::now() < deadline {
        assert_eq!(
            peer.poll_event(&mut [], &mut []).unwrap(),
            IaxPeerEvent::None
        );
        match server.recv_from(&mut bytes) {
            Ok(_) => panic!("acknowledged text must not be retransmitted"),
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(error) => panic!("unexpected UDP receive failure: {error}"),
        }
    }
}

#[test]
fn dials_an_8khz_ulaw_call_through_calltoken_and_md5_authentication() {
    let server = UdpSocket::bind("127.0.0.1:0").unwrap();
    server
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let address = server.local_addr().unwrap();
    let responder = thread::spawn(move || {
        let mut bytes = [0_u8; 1500];
        let (length, client) = server.recv_from(&mut bytes).unwrap();
        let initial = parse_full_frame_packet(&bytes[..length]).unwrap();
        assert_eq!(
            decode_iax_command(&initial.header).unwrap(),
            Some(IaxCommand::New)
        );
        let initial_ies =
            crate::information_elements::parse_information_elements(initial.payload).unwrap();
        assert!(
            initial_ies
                .iter()
                .any(|ie| ie.kind == 9 && ie.data == ULAW.to_be_bytes())
        );
        assert!(
            initial_ies
                .iter()
                .any(|ie| ie.kind == 8 && ie.data == ULAW.to_be_bytes())
        );
        assert!(
            initial_ies
                .iter()
                .any(|ie| ie.kind == 6 && ie.data == b"radio")
        );

        let unexpected_sender = UdpSocket::bind("127.0.0.1:0").unwrap();
        unexpected_sender.send_to(b"noise", client).unwrap();

        // Modern ASL endpoints first return a call token for the empty CALLTOKEN IE.
        let methods = 2_u16.to_be_bytes();
        send_ie(
            &server,
            client,
            (0, LOCAL_CALL, 0, 0, IaxCommand::CallToken),
            &[InformationElement {
                kind: 54,
                data: b"token-123",
            }],
        );
        let (length, _) = server.recv_from(&mut bytes).unwrap();
        let retried = parse_full_frame_packet(&bytes[..length]).unwrap();
        let retried_ies =
            crate::information_elements::parse_information_elements(retried.payload).unwrap();
        assert!(
            retried_ies
                .iter()
                .any(|ie| ie.kind == 54 && ie.data == b"token-123")
        );

        send_ie(
            &server,
            client,
            (REMOTE_CALL, LOCAL_CALL, 0, 1, IaxCommand::AuthReq),
            &[
                InformationElement {
                    kind: 14,
                    data: &methods,
                },
                InformationElement {
                    kind: 15,
                    data: b"challenge",
                },
            ],
        );
        let (length, _) = server.recv_from(&mut bytes).unwrap();
        let auth = parse_full_frame_packet(&bytes[..length]).unwrap();
        assert_eq!(
            decode_iax_command(&auth.header).unwrap(),
            Some(IaxCommand::AuthRep)
        );
        let auth_payload = auth.payload.to_vec();
        let auth_outgoing_sequence = auth.header.outgoing_sequence;
        let auth_incoming_sequence = auth.header.incoming_sequence;

        let (length, _) = server.recv_from(&mut bytes).unwrap();
        let auth_retry = parse_full_frame_packet(&bytes[..length]).unwrap();
        assert!(auth_retry.header.retransmission);
        assert_eq!(auth_retry.header.outgoing_sequence, auth_outgoing_sequence);
        assert_eq!(auth_retry.header.incoming_sequence, auth_incoming_sequence);
        assert_eq!(auth_retry.header.incoming_sequence, 1);
        assert_eq!(auth_retry.payload, auth_payload);

        let accepted_format = ULAW.to_be_bytes();
        send_ie(
            &server,
            client,
            (REMOTE_CALL, LOCAL_CALL, 1, 2, IaxCommand::Accept),
            &[InformationElement {
                kind: 9,
                data: &accepted_format,
            }],
        );
        let (length, _) = server.recv_from(&mut bytes).unwrap();
        let ack = parse_full_frame_packet(&bytes[..length]).unwrap();
        assert_eq!(
            decode_iax_command(&ack.header).unwrap(),
            Some(IaxCommand::Ack)
        );
        assert_eq!(ack.header.source_call_number, LOCAL_CALL);
        assert_eq!(ack.header.destination_call_number, REMOTE_CALL);
        send_answer(&server, client, 2, 2);

        let (length, _) = server.recv_from(&mut bytes).unwrap();
        let outbound = parse_voice_frame(&bytes[..length], u64::from(ULAW)).unwrap();
        let VoiceFrame::Full {
            header, payload, ..
        } = outbound
        else {
            panic!("first outbound audio must establish the ULAW format");
        };
        assert_eq!(header.source_call_number, LOCAL_CALL);
        let mut decoded = [0.0; 160];
        assert_eq!(
            G711Ulaw.decode(payload, &mut decoded).unwrap(),
            decoded.len()
        );
        assert!(decoded.iter().all(|sample| (*sample - 0.25).abs() < 0.02));

        let remote_pcm = [0.125_f32; 160];
        let mut encoded = [0; 160];
        G711Ulaw.encode(&remote_pcm, &mut encoded).unwrap();
        let mut voice = [0; 164];
        voice[..2].copy_from_slice(&REMOTE_CALL.to_be_bytes());
        voice[2..4].copy_from_slice(&20_u16.to_be_bytes());
        voice[4..].copy_from_slice(&encoded);
        let unexpected_sender = UdpSocket::bind("127.0.0.1:0").unwrap();
        unexpected_sender.send_to(b"noise", client).unwrap();
        server.send_to(&voice, client).unwrap();

        let mut text_header = parse_full_frame_packet(&frame(
            REMOTE_CALL,
            LOCAL_CALL,
            3,
            3,
            IaxCommand::Accept,
            &[],
        ))
        .unwrap()
        .header;
        text_header.frame_type = 7;
        text_header.subclass = 0;
        text_header.subclass_is_log = false;
        let text_frame = serialize_full_frame(&text_header, b"!KEY! 506315 524950 1").unwrap();
        server.send_to(&text_frame, client).unwrap();
        let (length, _) = server.recv_from(&mut bytes).unwrap();
        let ack = parse_full_frame_packet(&bytes[..length]).unwrap();
        assert_eq!(
            decode_iax_command(&ack.header).unwrap(),
            Some(IaxCommand::Ack)
        );
        assert_eq!(
            (ack.header.outgoing_sequence, ack.header.incoming_sequence),
            (3, 4)
        );

        let (length, _) = server.recv_from(&mut bytes).unwrap();
        let sent_text = parse_full_frame_packet(&bytes[..length]).unwrap();
        assert_eq!(sent_text.header.frame_type, 7);
        assert_eq!(sent_text.payload, b"!KEY! 524950 506315 1");

        let (length, _) = server.recv_from(&mut bytes).unwrap();
        let sent_digit = parse_full_frame_packet(&bytes[..length]).unwrap();
        assert_eq!(sent_digit.header.frame_type, 1);
        assert_eq!(sent_digit.header.subclass, b'7');
        assert!(sent_digit.payload.is_empty());

        let (length, _) = server.recv_from(&mut bytes).unwrap();
        let hangup = parse_full_frame_packet(&bytes[..length]).unwrap();
        assert_eq!(
            decode_iax_command(&hangup.header).unwrap(),
            Some(IaxCommand::Hangup)
        );
    });

    let remote_address = address.to_string();
    let local_node = b"524950";
    let remote_node = b"506315";
    let secret = b"test-secret";
    let options = rptadv_iax2_dial_options_v2 {
        struct_size: std::mem::size_of::<rptadv_iax2_dial_options_v2>() as u32,
        abi_version: RPTADV_IAX2_CLIENT_ABI_VERSION,
        remote_address: remote_address.as_ptr(),
        remote_address_length: remote_address.len(),
        local_call_number: LOCAL_CALL,
        reserved: 0,
        local_node: local_node.as_ptr(),
        local_node_length: local_node.len(),
        remote_node: remote_node.as_ptr(),
        remote_node_length: remote_node.len(),
        secret: secret.as_ptr(),
        secret_length: secret.len(),
        timeout_ms: 1000,
        catalog: crate::ffi::test_catalog(),
    };
    let descriptor = unsafe { &*rptadv_iax2_client_descriptor_v2() };
    let mut peer: *mut c_void = ptr::null_mut();
    assert_eq!(unsafe { descriptor.dial.unwrap()(&options, &mut peer) }, 0);
    assert!(!peer.is_null());
    assert_eq!(unsafe { descriptor.sample_rate_hz.unwrap()(peer) }, 8_000);

    let outbound = [0.25_f32; 160];
    let mut encoded = [0; 160];
    let mut result = crate::codec::providers::EncodeResultRaw {
        struct_size: std::mem::size_of::<crate::codec::providers::EncodeResultRaw>() as u32,
        ..Default::default()
    };
    assert_eq!(
        unsafe {
            descriptor.prepare_audio.unwrap()(
                peer,
                outbound.as_ptr(),
                outbound.len(),
                encoded.as_mut_ptr(),
                encoded.len(),
                0,
                &mut result,
            )
        },
        0
    );
    assert_eq!(result.consumed_frames, outbound.len());
    assert_eq!(
        unsafe {
            descriptor.send_prepared_audio.unwrap()(
                peer,
                encoded.as_ptr(),
                result.encoded_bytes,
                result.packet_frames,
                0,
            )
        },
        0
    );
    let mut received = [0.0; 160];
    let mut text = [0; 64];
    let mut event_kind = RPTADV_IAX2_EVENT_NONE;
    let mut event_length = 0;
    while event_kind == RPTADV_IAX2_EVENT_NONE {
        assert_eq!(
            unsafe {
                descriptor.poll.unwrap()(
                    peer,
                    received.as_mut_ptr(),
                    received.len(),
                    text.as_mut_ptr(),
                    text.len(),
                    &mut event_kind,
                    &mut event_length,
                )
            },
            0
        );
        if event_kind == RPTADV_IAX2_EVENT_NONE {
            thread::sleep(Duration::from_millis(1));
        }
    }
    assert_eq!(event_kind, RPTADV_IAX2_EVENT_AUDIO);
    assert_eq!(event_length, received.len());
    assert!(
        received
            .iter()
            .all(|sample| (*sample - 0.125_f32).abs() < 0.02)
    );

    event_kind = RPTADV_IAX2_EVENT_NONE;
    while event_kind == RPTADV_IAX2_EVENT_NONE {
        assert_eq!(
            unsafe {
                descriptor.poll.unwrap()(
                    peer,
                    received.as_mut_ptr(),
                    received.len(),
                    text.as_mut_ptr(),
                    text.len(),
                    &mut event_kind,
                    &mut event_length,
                )
            },
            0
        );
        if event_kind == RPTADV_IAX2_EVENT_NONE {
            thread::sleep(Duration::from_millis(1));
        }
    }
    assert_eq!(event_kind, RPTADV_IAX2_EVENT_TEXT);
    assert_eq!(&text[..event_length], b"!KEY! 506315 524950 1");
    let sent_text = b"!KEY! 524950 506315 1";
    assert_eq!(
        unsafe { descriptor.send_text.unwrap()(peer, sent_text.as_ptr(), sent_text.len()) },
        0
    );
    assert_eq!(unsafe { descriptor.send_digit.unwrap()(peer, b'7') }, 0);
    assert_eq!(unsafe { descriptor.hangup.unwrap()(peer) }, 0);
    unsafe { descriptor.destroy.unwrap()(peer) };
    responder.join().unwrap();
}

#[test]
fn direct_peer_api_reports_metadata_and_sends_ulaw() {
    let server = UdpSocket::bind("127.0.0.1:0").unwrap();
    server
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let address = server.local_addr().unwrap();
    let responder = thread::spawn(move || {
        let mut bytes = [0_u8; 1500];
        let (length, client_addr) = server.recv_from(&mut bytes).unwrap();
        let initial = parse_full_frame_packet(&bytes[..length]).unwrap();
        assert_eq!(
            decode_iax_command(&initial.header).unwrap(),
            Some(IaxCommand::New)
        );

        let format = (IAX_FORMAT_ULAW as u32).to_be_bytes();
        send_ie(
            &server,
            client_addr,
            (REMOTE_CALL, LOCAL_CALL, 0, 1, IaxCommand::Accept),
            &[InformationElement {
                kind: 9,
                data: &format,
            }],
        );
        let (length, _) = server.recv_from(&mut bytes).unwrap();
        let acknowledgement = parse_full_frame_packet(&bytes[..length]).unwrap();
        assert_eq!(
            decode_iax_command(&acknowledgement.header).unwrap(),
            Some(IaxCommand::Ack)
        );
        send_answer(&server, client_addr, 1, 1);

        let (length, audio_source) = server.recv_from(&mut bytes).unwrap();
        assert_eq!(audio_source, client_addr);
        let outbound = parse_voice_frame(&bytes[..length], IAX_FORMAT_ULAW).unwrap();
        let VoiceFrame::Full { payload, .. } = outbound else {
            panic!("direct ULAW client should establish the codec with a full frame");
        };
        let mut decoded = [0.0; 160];
        G711Ulaw.decode(payload, &mut decoded).unwrap();
        assert!(decoded.iter().all(|sample| (*sample - 0.25).abs() < 0.02));

        send_ie(
            &server,
            client_addr,
            (REMOTE_CALL, LOCAL_CALL, 2, 2, IaxCommand::Ack),
            &[],
        );
        send_ie(
            &server,
            client_addr,
            (REMOTE_CALL, LOCAL_CALL, 2, 2, IaxCommand::Ping),
            &[],
        );
        let (length, _) = server.recv_from(&mut bytes).unwrap();
        assert_eq!(
            decode_iax_command(&parse_full_frame_packet(&bytes[..length]).unwrap().header).unwrap(),
            Some(IaxCommand::Pong)
        );

        let pong = frame(REMOTE_CALL, LOCAL_CALL, 3, 3, IaxCommand::Pong, &[]);
        let mut duplicate_pong_header = parse_full_frame_packet(&pong).unwrap().header;
        duplicate_pong_header.retransmission = true;
        let duplicate_pong = serialize_full_frame(&duplicate_pong_header, &[]).unwrap();
        server.send_to(&pong, client_addr).unwrap();
        let (length, _) = server.recv_from(&mut bytes).unwrap();
        assert_eq!(
            decode_iax_command(&parse_full_frame_packet(&bytes[..length]).unwrap().header).unwrap(),
            Some(IaxCommand::Ack)
        );
        server.send_to(&duplicate_pong, client_addr).unwrap();
        let (length, _) = server.recv_from(&mut bytes).unwrap();
        assert_eq!(
            decode_iax_command(&parse_full_frame_packet(&bytes[..length]).unwrap().header).unwrap(),
            Some(IaxCommand::Ack)
        );

        let mut text_header = parse_full_frame_packet(&frame(
            REMOTE_CALL,
            LOCAL_CALL,
            4,
            3,
            IaxCommand::Accept,
            &[],
        ))
        .unwrap()
        .header;
        text_header.frame_type = 7;
        text_header.subclass = 0;
        text_header.subclass_is_log = false;
        let text_frame = serialize_full_frame(&text_header, b"ok").unwrap();
        let mut duplicate_text_header = parse_full_frame_packet(&text_frame).unwrap().header;
        duplicate_text_header.retransmission = true;
        let duplicate_text = serialize_full_frame(&duplicate_text_header, b"ok").unwrap();
        server.send_to(&text_frame, client_addr).unwrap();
        let (length, _) = server.recv_from(&mut bytes).unwrap();
        assert_eq!(
            decode_iax_command(&parse_full_frame_packet(&bytes[..length]).unwrap().header).unwrap(),
            Some(IaxCommand::Ack)
        );
        server.send_to(&duplicate_text, client_addr).unwrap();
        let (length, _) = server.recv_from(&mut bytes).unwrap();
        assert_eq!(
            decode_iax_command(&parse_full_frame_packet(&bytes[..length]).unwrap().header).unwrap(),
            Some(IaxCommand::Ack)
        );
        text_header.outgoing_sequence = 5;
        let oversized_text = serialize_full_frame(&text_header, b"too large").unwrap();
        server.send_to(&oversized_text, client_addr).unwrap();
        let (length, _) = server.recv_from(&mut bytes).unwrap();
        assert_eq!(
            decode_iax_command(&parse_full_frame_packet(&bytes[..length]).unwrap().header).unwrap(),
            Some(IaxCommand::Ack)
        );

        let encoded = {
            let mut encoded = [0; 160];
            G711Ulaw.encode(&[0.125; 160], &mut encoded).unwrap();
            encoded
        };
        let full_voice = serialize_full_frame(
            &FullFrameHeader {
                source_call_number: REMOTE_CALL,
                retransmission: false,
                destination_call_number: LOCAL_CALL,
                timestamp: 40,
                outgoing_sequence: 6,
                incoming_sequence: 3,
                frame_type: 2,
                subclass: ULAW as u8,
                subclass_is_log: false,
            },
            &encoded,
        )
        .unwrap();
        server.send_to(&full_voice, client_addr).unwrap();
        let (length, _) = server.recv_from(&mut bytes).unwrap();
        assert_eq!(
            parse_full_frame_packet(&bytes[..length])
                .unwrap()
                .header
                .incoming_sequence,
            7
        );

        let wrong_full_source = make_full_voice(REMOTE_CALL + 1, LOCAL_CALL, ULAW as u8, &encoded);
        server.send_to(&wrong_full_source, client_addr).unwrap();
        let wrong_full_destination =
            make_full_voice(REMOTE_CALL, LOCAL_CALL + 1, ULAW as u8, &encoded);
        server
            .send_to(&wrong_full_destination, client_addr)
            .unwrap();
        let wrong_full_format = make_full_voice(REMOTE_CALL, LOCAL_CALL, 0x08, &encoded);
        server.send_to(&wrong_full_format, client_addr).unwrap();
        let wrong_mini_source = crate::protocol::serialize_mini_frame(
            &crate::protocol::MiniFrameHeader {
                source_call_number: REMOTE_CALL + 1,
                timestamp: 60,
            },
            &encoded,
        )
        .unwrap();
        server.send_to(&wrong_mini_source, client_addr).unwrap();

        send_ie(
            &server,
            client_addr,
            (REMOTE_CALL, LOCAL_CALL, 7, 3, IaxCommand::Hangup),
            &[],
        );
        let (length, _) = server.recv_from(&mut bytes).unwrap();
        let acknowledgement = parse_full_frame_packet(&bytes[..length]).unwrap();
        assert_eq!(
            decode_iax_command(&acknowledgement.header).unwrap(),
            Some(IaxCommand::Ack)
        );
    });

    let local_node = "524950";
    let remote_node = "506315";
    let mut peer = dial_ulaw(DialOptions {
        remote: address,
        local_call: LOCAL_CALL,
        local_node,
        remote_node,
        secret: "",
        timeout: Duration::from_secs(1),
    })
    .unwrap();
    assert_eq!(peer.format(), IAX_FORMAT_ULAW);
    assert_eq!(peer.sample_rate_hz(), ULAW_SAMPLE_RATE_HZ);
    assert_eq!(peer.local_call_number(), LOCAL_CALL);
    assert_eq!(peer.remote_call_number(), REMOTE_CALL);
    assert_eq!(peer.remote_addr(), address);
    assert!(peer.local_addr().unwrap().port() != 0);
    let _ = peer.elapsed_ms();

    let jitter = crate::jitter::fixture::Fixture::new();
    assert!(matches!(
        unsafe { peer.configure_private_jitter(jitter.descriptor(), [20, 40, 100]) },
        Err(DialError::InvalidOptions)
    ));
    assert!(matches!(
        peer.set_private_jitter([20, 40, 100]),
        Err(DialError::InvalidOptions)
    ));

    let mut incoming = [0.0; 160];
    assert_eq!(
        peer.poll_event(&mut incoming, &mut []).unwrap(),
        IaxPeerEvent::None
    );

    let pcm = [0.25_f32; 160];
    peer.send_ulaw(&pcm, 20).unwrap();

    assert_eq!(peer.poll_ulaw(&mut incoming).unwrap(), None);

    let mut text = [0; 2];
    let mut event = IaxPeerEvent::None;
    while event == IaxPeerEvent::None {
        event = peer.poll_event(&mut incoming, &mut text).unwrap();
        if event == IaxPeerEvent::None {
            thread::sleep(Duration::from_millis(1));
        }
    }
    assert_eq!(event, IaxPeerEvent::Text(2));
    assert_eq!(&text, b"ok");
    assert_eq!(
        peer.poll_event(&mut incoming, &mut text).unwrap(),
        IaxPeerEvent::None
    );
    loop {
        match peer.poll_event(&mut incoming, &mut [0]) {
            Err(crate::client::DialError::InvalidOptions) => break,
            Ok(IaxPeerEvent::None) => thread::sleep(Duration::from_millis(1)),
            other => panic!("oversized text should fail, got {other:?}"),
        }
    }

    let decoded = loop {
        match peer.poll_ulaw(&mut incoming) {
            Ok(Some(count)) => break count,
            Ok(None) => thread::sleep(Duration::from_millis(1)),
            Err(error) => panic!("unexpected ULAW receive error: {error:?}"),
        }
    };
    assert_eq!(decoded, incoming.len());
    assert!(incoming.iter().all(|sample| (*sample - 0.125).abs() < 0.02));

    for _ in 0..4 {
        let result = loop {
            match peer.poll_ulaw(&mut incoming) {
                Ok(None) => thread::sleep(Duration::from_millis(1)),
                result => break result,
            }
        };
        assert!(matches!(
            result,
            Err(DialError::Voice(
                crate::media::VoiceFrameError::NotVoiceFrame
            ))
        ));
    }

    assert!(matches!(
        peer.send_ulaw(&vec![0.25; crate::ingress::MAX_DATAGRAM_SIZE], 80),
        Err(crate::client::DialError::Encode(_))
    ));
    assert!(matches!(
        peer.poll_ulaw(&mut incoming),
        Err(DialError::Hangup)
    ));
    assert!(matches!(
        peer.send_text(b"late"),
        Err(crate::client::DialError::Protocol(_))
    ));
    responder.join().unwrap();
}

#[test]
fn direct_peer_reports_radio_key_control_frames() {
    let server = UdpSocket::bind("127.0.0.1:0").unwrap();
    server
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let address = server.local_addr().unwrap();
    let responder = server.try_clone().unwrap();
    let setup = thread::spawn(move || {
        let mut bytes = [0_u8; 1500];
        let (length, client) = responder.recv_from(&mut bytes).unwrap();
        let new = parse_full_frame_packet(&bytes[..length]).unwrap();
        assert_eq!(
            decode_iax_command(&new.header).unwrap(),
            Some(IaxCommand::New)
        );
        let format = (IAX_FORMAT_ULAW as u32).to_be_bytes();
        send_ie(
            &responder,
            client,
            (REMOTE_CALL, LOCAL_CALL, 0, 1, IaxCommand::Accept),
            &[InformationElement {
                kind: 9,
                data: &format,
            }],
        );
        let (length, _) = responder.recv_from(&mut bytes).unwrap();
        assert_eq!(
            decode_iax_command(&parse_full_frame_packet(&bytes[..length]).unwrap().header).unwrap(),
            Some(IaxCommand::Ack)
        );
        send_answer(&responder, client, 1, 1);
        client
    });
    let mut peer = dial_ulaw(DialOptions {
        remote: address,
        local_call: LOCAL_CALL,
        local_node: "524950",
        remote_node: "506315",
        secret: "",
        timeout: Duration::from_secs(1),
    })
    .unwrap();
    let client = setup.join().unwrap();
    let control = |subclass, outgoing_sequence| {
        serialize_full_frame(
            &FullFrameHeader {
                source_call_number: REMOTE_CALL,
                retransmission: false,
                destination_call_number: LOCAL_CALL,
                timestamp: 20,
                outgoing_sequence,
                incoming_sequence: 1,
                frame_type: 4,
                subclass,
                subclass_is_log: false,
            },
            &[],
        )
        .unwrap()
    };
    let mut samples = [0.0; 160];
    for (subclass, expected, sequence) in [(12, "RadioKey", 2), (13, "RadioUnkey", 3)] {
        server
            .send_to(&control(subclass, sequence), client)
            .unwrap();
        assert_eq!(
            format!("{:?}", peer.poll_event(&mut samples, &mut [])),
            format!("Ok({expected})")
        );
    }
}

#[test]
fn delayed_text_retry_is_acknowledged_without_redelivery_or_disconnect() {
    let (mut peer, server) = interop_peer(false);
    let client = std::net::SocketAddr::from(([127, 0, 0, 1], peer.local_addr().unwrap().port()));
    let mut bytes = [0; 1500];
    let mut samples = [0.0; 160];
    let mut text = [0; 16];
    let mut header = FullFrameHeader {
        source_call_number: REMOTE_CALL,
        retransmission: false,
        destination_call_number: LOCAL_CALL,
        timestamp: 28403,
        outgoing_sequence: 2,
        incoming_sequence: 1,
        frame_type: 7,
        subclass: 0,
        subclass_is_log: false,
    };
    // Replay the captured ordering: three newer text frames precede a retry
    // of the first. The cumulative ACK must not redeliver its keying text.
    for (sequence, retry, payload, expected, acknowledged) in [
        (2, false, &b"!KEY!"[..], IaxPeerEvent::Text(5), 3),
        (3, false, &b"L "[..], IaxPeerEvent::Text(2), 4),
        (4, false, &b"L "[..], IaxPeerEvent::Text(2), 5),
        (5, false, &b"L "[..], IaxPeerEvent::Text(2), 6),
        (2, true, &b"!KEY!"[..], IaxPeerEvent::None, 6),
        (6, false, &b"fresh"[..], IaxPeerEvent::Text(5), 7),
    ] {
        header.outgoing_sequence = sequence;
        header.retransmission = retry;
        server
            .send_to(&serialize_full_frame(&header, payload).unwrap(), client)
            .unwrap();
        assert_eq!(peer.poll_event(&mut samples, &mut text).unwrap(), expected);
        let (length, _) = server.recv_from(&mut bytes).unwrap();
        let ack = parse_full_frame_packet(&bytes[..length]).unwrap().header;
        assert_eq!(decode_iax_command(&ack).unwrap(), Some(IaxCommand::Ack));
        assert_eq!(ack.incoming_sequence, acknowledged);
        assert_eq!(ack.timestamp, header.timestamp);
    }
    assert_eq!(&text[..5], b"fresh");
}

#[test]
fn comfort_noise_after_unkey_is_acknowledged_without_ending_the_call() {
    let (mut peer, server) = interop_peer(false);
    let mut bytes = [0; 1500];
    let client = std::net::SocketAddr::from(([127, 0, 0, 1], peer.local_addr().unwrap().port()));
    let mut samples = [0.0; 160];
    let mut text = [0; 16];
    let mut header = FullFrameHeader {
        source_call_number: REMOTE_CALL,
        retransmission: false,
        destination_call_number: LOCAL_CALL,
        timestamp: 1003,
        outgoing_sequence: 2,
        incoming_sequence: 1,
        frame_type: 4,
        subclass: 13,
        subclass_is_log: false,
    };
    // The captured peer sends CNG immediately after RADIO_UNKEY. Its retry
    // must be acknowledged without consuming another sequence or keying audio.
    for (frame_type, subclass, sequence, retry, payload, expected, next_sequence) in [
        (4, 13, 2, false, &b""[..], IaxPeerEvent::RadioUnkey, 3),
        (10, 0, 3, false, &b""[..], IaxPeerEvent::None, 4),
        (10, 0, 3, true, &b""[..], IaxPeerEvent::None, 4),
        (10, 20, 4, false, &b""[..], IaxPeerEvent::None, 5),
        (7, 0, 5, false, &b"L "[..], IaxPeerEvent::Text(2), 6),
        (4, 12, 6, false, &b""[..], IaxPeerEvent::RadioKey, 7),
    ] {
        header.frame_type = frame_type;
        header.subclass = subclass;
        header.outgoing_sequence = sequence;
        header.retransmission = retry;
        header.timestamp = 1003 + u32::from(sequence);
        server
            .send_to(&serialize_full_frame(&header, payload).unwrap(), client)
            .unwrap();
        assert_eq!(peer.poll_event(&mut samples, &mut text).unwrap(), expected);
        let (length, _) = server.recv_from(&mut bytes).unwrap();
        let ack = parse_full_frame_packet(&bytes[..length]).unwrap().header;
        assert_eq!(decode_iax_command(&ack).unwrap(), Some(IaxCommand::Ack));
        assert_eq!(ack.incoming_sequence, next_sequence);
        assert_eq!(ack.timestamp, header.timestamp);
    }
    assert_eq!(&text[..2], b"L ");
    header.frame_type = 10;
    header.outgoing_sequence = 7;
    server
        .send_to(&serialize_full_frame(&header, b"invalid").unwrap(), client)
        .unwrap();
    assert!(matches!(
        peer.poll_event(&mut samples, &mut text),
        Err(DialError::Protocol(
            crate::session::CallSetupError::InvalidFrame
        ))
    ));
    server
        .send_to(&serialize_full_frame(&header, &[]).unwrap(), client)
        .unwrap();
    assert_eq!(
        peer.poll_event(&mut samples, &mut text).unwrap(),
        IaxPeerEvent::None
    );
    let (length, _) = server.recv_from(&mut bytes).unwrap();
    assert_eq!(
        parse_full_frame_packet(&bytes[..length])
            .unwrap()
            .header
            .incoming_sequence,
        8
    );
}

#[test]
fn dial_rejects_each_invalid_option_without_opening_a_socket() {
    let remote = "127.0.0.1:4569".parse().unwrap();
    let too_long = "1".repeat(32);
    for (local_call, local_node, remote_node, timeout) in [
        (0, "524950", "506315", Duration::from_millis(1)),
        (0x8000, "524950", "506315", Duration::from_millis(1)),
        (1, "", "506315", Duration::from_millis(1)),
        (1, "52A950", "506315", Duration::from_millis(1)),
        (1, too_long.as_str(), "506315", Duration::from_millis(1)),
        (1, "524950", "", Duration::from_millis(1)),
        (1, "524950", "50631X", Duration::from_millis(1)),
        (1, "524950", too_long.as_str(), Duration::from_millis(1)),
        (1, "524950", "506315", Duration::ZERO),
    ] {
        assert!(matches!(
            dial_ulaw(DialOptions {
                remote,
                local_call,
                local_node,
                remote_node,
                secret: "",
                timeout,
            }),
            Err(DialError::InvalidOptions)
        ));
    }
}

#[test]
fn dial_times_out_when_the_peer_does_not_answer() {
    let server = UdpSocket::bind("127.0.0.1:0").unwrap();
    server
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let remote = server.local_addr().unwrap();
    let responder = thread::spawn(move || {
        let mut packet = [0; 1500];
        assert!(server.recv_from(&mut packet).is_ok());
    });

    assert!(matches!(
        dial_ulaw(DialOptions {
            remote,
            local_call: LOCAL_CALL,
            local_node: "524950",
            remote_node: "506315",
            secret: "",
            timeout: Duration::from_millis(10),
        }),
        Err(DialError::Timeout)
    ));
    responder.join().unwrap();
}

#[test]
fn dial_stops_retransmitting_after_the_transmission_limit() {
    let server = UdpSocket::bind("127.0.0.1:0").unwrap();
    let remote = server.local_addr().unwrap();
    assert!(matches!(
        dial_ulaw(DialOptions {
            remote,
            local_call: LOCAL_CALL,
            local_node: "524950",
            remote_node: "506315",
            secret: "",
            timeout: Duration::from_secs(60),
        }),
        Err(DialError::Timeout)
    ));

    server.set_nonblocking(true).unwrap();
    let mut packet = [0; 1500];
    let mut transmissions = 0;
    while server.recv_from(&mut packet).is_ok() {
        transmissions += 1;
    }
    assert_eq!(transmissions, 4);
}

#[test]
fn dial_rejects_a_multibit_accepted_format() {
    let server = UdpSocket::bind("127.0.0.1:0").unwrap();
    server
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let remote = server.local_addr().unwrap();
    let responder = thread::spawn(move || {
        let mut packet = [0; 1500];
        let (length, client) = server.recv_from(&mut packet).unwrap();
        let new = parse_full_frame_packet(&packet[..length]).unwrap();
        assert_eq!(
            decode_iax_command(&new.header).unwrap(),
            Some(IaxCommand::New)
        );
        send_ie(
            &server,
            client,
            (REMOTE_CALL, LOCAL_CALL, 0, 1, IaxCommand::Accept),
            &[InformationElement {
                kind: 9,
                data: &(ULAW | 0x08).to_be_bytes(),
            }],
        );
    });

    let error = dial_ulaw(DialOptions {
        remote,
        local_call: LOCAL_CALL,
        local_node: "524950",
        remote_node: "506315",
        secret: "",
        timeout: Duration::from_secs(1),
    })
    .err();
    assert!(
        matches!(
            error,
            Some(DialError::Protocol(CallSetupError::UnacceptedFormat {
                format: 12
            }))
        ),
        "{error:?}"
    );
    responder.join().unwrap();
}

#[test]
fn dial_acknowledges_a_rejected_call() {
    let server = UdpSocket::bind("127.0.0.1:0").unwrap();
    server
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let remote = server.local_addr().unwrap();
    let responder = thread::spawn(move || {
        let mut packet = [0; 1500];
        let (length, client) = server.recv_from(&mut packet).unwrap();
        let new = parse_full_frame_packet(&packet[..length]).unwrap();
        assert_eq!(
            decode_iax_command(&new.header).unwrap(),
            Some(IaxCommand::New)
        );
        send_ie(
            &server,
            client,
            (REMOTE_CALL, LOCAL_CALL, 0, 1, IaxCommand::Reject),
            &[],
        );
        let (length, _) = server.recv_from(&mut packet).unwrap();
        assert_eq!(
            decode_iax_command(&parse_full_frame_packet(&packet[..length]).unwrap().header)
                .unwrap(),
            Some(IaxCommand::Ack)
        );
    });

    assert!(matches!(
        dial_ulaw(DialOptions {
            remote,
            local_call: LOCAL_CALL,
            local_node: "524950",
            remote_node: "506315",
            secret: "",
            timeout: Duration::from_secs(1),
        }),
        Err(DialError::Rejected)
    ));
    responder.join().unwrap();
}
