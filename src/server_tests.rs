use crate::{
    call_token::retry_new_call_with_token,
    codec::G711Ulaw,
    information_elements::{InformationElement, serialize_information_elements},
    ingress::PeerIngressRouter,
    media::encode_mini_voice_frame,
    network::UdpEndpoint,
    protocol::{
        FullFrameHeader, IaxCommand, MiniFrameHeader, decode_iax_command, parse_full_frame_packet,
        serialize_full_frame, serialize_mini_frame,
    },
    server::{
        InboundIaxListener, InboundRoute, ListenerError, ListenerEvent, called_node,
        check_reply_send, make_call_token_authority, valid_local_nodes,
    },
    session::OutboundCallSetup,
};
use std::{
    io,
    net::SocketAddr,
    sync::{Arc, atomic::AtomicBool},
    thread,
    time::{Duration, Instant},
};

#[test]
fn formats_inbound_listener_uses_the_same_verified_catalog() {
    use crate::{
        codec::providers::{CodecCatalog, ProfileId, ProviderSelection},
        formats::FormatCatalog,
    };
    let directory =
        std::path::PathBuf::from(std::env::var_os("RPTADV_CODEC_DIR").unwrap_or_default());
    let codecs = Arc::new(
        CodecCatalog::load(&[ProviderSelection {
            path: directory.join("librptadv_codec_opus.so.1"),
            profiles: vec![ProfileId::Opus],
        }])
        .unwrap(),
    );
    let catalog = Arc::new(FormatCatalog::new(codecs, &[ProfileId::Opus]).unwrap());
    let mut listener = InboundIaxListener::bind_with_catalog(
        "127.0.0.1:0".parse().unwrap(),
        &["524950".to_owned()],
        catalog,
    )
    .unwrap();
    let server = listener.local_addr().unwrap();
    let (client, initial) = initial_new("127.0.0.1:0".parse().unwrap(), server);
    let first = parse_full_frame_packet(&initial).unwrap();
    let mut payload = first.payload.to_vec();
    assert!(payload.ends_with(&[54, 0]));
    payload.truncate(payload.len() - 2);
    crate::formats::append_formats(&mut payload, 1u64 << 34, Some(1u64 << 34));
    payload.extend_from_slice(&[54, 0]);
    let initial = serialize_full_frame(&first.header, &payload).unwrap();
    let ListenerEvent::Accepted(accepted) =
        finish_inbound_handshake(&mut listener, &client, &initial, server)
    else {
        panic!("token-valid Opus call not admitted");
    };
    assert_eq!(
        (accepted.format, accepted.into_peer().sample_rate_hz()),
        (1u64 << 34, 48000)
    );
}

#[test]
fn linear_extension_connects_both_directions_and_can_fall_back_to_opus() {
    thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(check_linear_extension_loopback)
        .unwrap()
        .join()
        .unwrap();
}

fn check_linear_extension_loopback() {
    use crate::{
        client::{DialOptions, IaxPeerEvent, MediaSend, dial},
        codec::providers::{CodecCatalog, ProfileId, ProviderSelection},
        formats::{FormatCatalog, IaxFormat, LinearRate},
    };
    use std::path::PathBuf;

    let directory = PathBuf::from(std::env::var_os("RPTADV_CODEC_DIR").unwrap_or_default());
    let codecs = CodecCatalog::load(&[
        ProviderSelection {
            path: directory.join("librptadv_codec_pcm.so.1"),
            profiles: vec![ProfileId::Pcm16],
        },
        ProviderSelection {
            path: directory.join("librptadv_codec_opus.so.1"),
            profiles: vec![ProfileId::Opus],
        },
    ])
    .unwrap();
    let base = FormatCatalog::new(Arc::new(codecs), &[ProfileId::Pcm16, ProfileId::Opus]).unwrap();
    for (rate, offer_opus) in [
        (48000, true),
        (12345, true),
        (7999, true),
        (187, true),
        (1, true),
        (0, true),
        (48000, false),
    ] {
        let configured = (rate != 0)
            .then_some(LinearRate {
                rate_hz: rate,
                before_standard: 0,
            })
            .into_iter()
            .collect();
        let listener_catalog = Arc::new(
            base.select_with_linear_rates(&[ProfileId::Opus], configured)
                .unwrap(),
        );
        let mut listener = InboundIaxListener::bind_with_catalog(
            "127.0.0.1:0".parse().unwrap(),
            &["524950".to_owned()],
            listener_catalog,
        )
        .unwrap();
        let remote = listener.local_addr().unwrap();
        let standard = if offer_opus {
            &[ProfileId::Opus][..]
        } else {
            &[]
        };
        let caller_catalog = Arc::new(
            base.select_with_linear_rates(
                standard,
                vec![
                    LinearRate {
                        rate_hz: 48000,
                        before_standard: 0,
                    },
                    LinearRate {
                        rate_hz: 12345,
                        before_standard: 0,
                    },
                    LinearRate {
                        rate_hz: 7999,
                        before_standard: 0,
                    },
                    LinearRate {
                        rate_hz: 187,
                        before_standard: 0,
                    },
                    LinearRate {
                        rate_hz: 1,
                        before_standard: 0,
                    },
                ],
            )
            .unwrap(),
        );
        let caller = thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(move || {
                dial(
                    DialOptions {
                        remote,
                        local_call: 123,
                        local_node: "524951",
                        remote_node: "524950",
                        secret: "",
                        timeout: Duration::from_secs(2),
                    },
                    caller_catalog,
                )
            })
            .unwrap();
        let mut inbound = send_until_event(|| match listener.poll(100, |_| true).unwrap() {
            ListenerEvent::Accepted(peer) => Some(peer.into_peer()),
            _ => None,
        });
        let mut outbound = caller.join().unwrap().unwrap();
        let format = if rate == 0 {
            IaxFormat::for_profile(ProfileId::Opus).0
        } else {
            crate::linear::FORMAT
        };
        for peer in [&inbound, &outbound] {
            assert_eq!(peer.format(), format);
            assert_eq!(peer.negotiated_linear_rate_hz(), rate);
            assert_eq!(
                peer.sample_rate_hz(),
                if rate == 0 { 48000 } else { rate.max(8000) }
            );
        }
        if rate == 0 {
            continue;
        }
        let mut frame = [0; 960];
        let mut pcm = [0.0; 480];
        let interval = crate::linear::packet_interval_ms(rate);
        for index in 0..3 {
            let wire_first = index * rate * interval / 1000;
            let wire_end = (index + 1) * rate * interval / 1000;
            let wire_frames = wire_end - wire_first;
            let (host_input, host_output) = if rate < 8000 {
                (
                    interval * 8,
                    wire_end * 8000 / rate - wire_first * 8000 / rate,
                )
            } else {
                (wire_frames, wire_frames)
            };
            for forward in [true, false] {
                let (send, receive) = if forward {
                    (&mut outbound, &mut inbound)
                } else {
                    (&mut inbound, &mut outbound)
                };
                let encoded = send
                    .prepare_audio(&vec![0.25; host_input as usize], &mut frame, false)
                    .unwrap();
                assert_eq!(
                    (encoded.packet_frames, encoded.source_frames),
                    (host_input, host_input)
                );
                assert_eq!(encoded.encoded_bytes, wire_frames as usize * 2);
                assert_eq!(
                    send.send_prepared_audio(
                        &frame[..encoded.encoded_bytes],
                        host_input,
                        100 + index * interval
                    )
                    .unwrap(),
                    MediaSend::Accepted
                );
                let mut remaining = host_output as usize;
                while remaining != 0 {
                    let decoded = send_until_event(|| {
                        listener.poll(100, |_| true).unwrap();
                        if let IaxPeerEvent::Audio(count) =
                            receive.poll_event(&mut pcm, &mut []).unwrap()
                        {
                            Some(count)
                        } else {
                            None
                        }
                    });
                    if rate < 8000 {
                        assert!(decoded <= 160);
                    }
                    assert!(pcm[..decoded].iter().all(|&sample| sample == 0.25));
                    remaining = remaining.checked_sub(decoded).unwrap();
                }
            }
        }
    }
}

#[test]
fn local_node_configuration_requires_unique_decimal_nodes() {
    assert!(valid_local_nodes(&[
        "524950".to_owned(),
        "508422".to_owned()
    ]));
    for nodes in [
        Vec::new(),
        vec![String::new()],
        vec!["52x950".to_owned()],
        vec!["524950".to_owned(), "524950".to_owned()],
    ] {
        assert!(!valid_local_nodes(&nodes));
    }
    assert!(matches!(
        InboundIaxListener::bind_many("127.0.0.1:0".parse().unwrap(), &[]),
        Err(ListenerError::InvalidFrame)
    ));
}

#[test]
fn async_listener_routes_established_traffic_during_slow_authorization() {
    use std::{sync::mpsc, time::Instant};
    let runtime = Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap(),
    );
    let mut listener = InboundIaxListener::bind("127.0.0.1:0".parse().unwrap(), "524950").unwrap();
    let server = listener.local_addr().unwrap();
    let established = UdpEndpoint::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let mut consumer = listener
        .router
        .register_call(established.local_addr().unwrap(), 22, 42, 7)
        .unwrap();
    assert_eq!(listener.ingress_stats().active_routes, 1);
    assert_eq!(listener.ingress_stats().admission.capacity_packets, 0);
    listener.enable_async(runtime.clone()).unwrap();
    listener.enable_async(runtime.clone()).unwrap();
    assert_eq!(listener.ingress_stats().active_routes, 1);
    assert_eq!(listener.ingress_stats().admission.capacity_packets, 64);

    let (new_peer, initial) = initial_new("127.0.0.1:0".parse().unwrap(), server);
    assert!(matches!(
        send_until_event(|| match listener.poll(100, |_| true).unwrap() {
            ListenerEvent::None => None,
            event => Some(event),
        }),
        ListenerEvent::Replied
    ));
    let mut response = [0; 1500];
    let (length, _) = send_until_event(|| new_peer.try_receive(&mut response).unwrap());
    let retry = retry_new_call_with_token(&initial, &response[..length], 8).unwrap();
    new_peer.send_to(&retry, server).unwrap();
    let (entered, waiting) = mpsc::sync_channel(1);
    let (release, released) = mpsc::sync_channel(1);
    let control = thread::spawn(move || {
        let event = send_until_event(|| {
            match listener
                .poll(100, |_| {
                    entered.send(()).unwrap();
                    released.recv_timeout(Duration::from_secs(2)).unwrap();
                    false
                })
                .unwrap()
            {
                ListenerEvent::None => None,
                event => Some(event),
            }
        });
        assert!(matches!(event, ListenerEvent::Replied));
        listener
    });
    waiting.recv_timeout(Duration::from_secs(2)).unwrap();
    let before = Instant::now();
    let packet = full_packet(42, 22, IaxCommand::Ack.subclass_value() as u8);
    established.send_to(&packet, server).unwrap();
    let received = runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(1), consumer.receive())
            .await
            .unwrap()
            .unwrap()
    });
    let observed = Instant::now();
    assert_eq!(received.payload(), packet);
    assert!((before..=observed).contains(&received.arrived_at()));
    release.send(()).unwrap();
    let listener = control.join().unwrap();
    drop(listener);
    assert!(
        consumer.failed(),
        "listener shutdown wakes established peers as terminal failure"
    );
}

#[test]
fn async_listener_accepts_and_routes_newly_installed_call_without_polling() {
    let runtime = Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap(),
    );
    let mut listener = InboundIaxListener::bind("127.0.0.1:0".parse().unwrap(), "524950").unwrap();
    listener.enable_async(runtime.clone()).unwrap();
    let server = listener.local_addr().unwrap();
    let (client, initial) = initial_new("127.0.0.1:0".parse().unwrap(), server);
    let ListenerEvent::Accepted(accepted) =
        finish_inbound_handshake(&mut listener, &client, &initial, server)
    else {
        panic!("async listener must admit a token-valid call");
    };
    let local_call = accepted.local_call;
    let remote_call = accepted.remote_call;
    let mut peer = accepted.into_peer();
    assert_eq!(listener.ingress_stats().active_routes, 1);
    let text = crate::protocol::serialize_full_frame(
        &FullFrameHeader {
            source_call_number: remote_call,
            retransmission: false,
            destination_call_number: local_call,
            timestamp: 30,
            outgoing_sequence: 1,
            incoming_sequence: 1,
            frame_type: 7,
            subclass: 0,
            subclass_is_log: false,
        },
        b"async route",
    )
    .unwrap();
    client.send_to(&text, server).unwrap();
    let mut audio = [0.0; 160];
    let mut bytes = [0; 64];
    let event = send_until_event(|| match peer.poll_event(&mut audio, &mut bytes).unwrap() {
        crate::client::IaxPeerEvent::None => None,
        event => Some(event),
    });
    assert_eq!(event, crate::client::IaxPeerEvent::Text(11));
    assert_eq!(&bytes[..11], b"async route");
    drop(peer);
    assert!(matches!(
        listener.poll(100, |_| true).unwrap(),
        ListenerEvent::None
    ));
    assert!(listener.routes.is_empty());
    send_until_event(|| (listener.ingress_stats().active_routes == 0).then_some(()));
}

#[test]
fn listener_errors_have_actionable_messages() {
    assert_eq!(
        ListenerError::Network(io::Error::other("offline")).to_string(),
        "IAX2 listener network error: offline"
    );
    assert_eq!(
        ListenerError::InvalidFrame.to_string(),
        "invalid inbound IAX2 frame"
    );
    assert_eq!(
        ListenerError::ShortSend.to_string(),
        "incomplete inbound IAX2 response send"
    );
    let Err(error) = make_call_token_authority(|_| Err(io::Error::other("random source failed")))
    else {
        panic!("failed random source must prevent listener startup");
    };
    assert_eq!(
        error.to_string(),
        "IAX2 listener network error: secure call-token seed unavailable"
    );
    assert!(check_reply_send(Ok(4), 4).is_ok());
    assert!(matches!(
        check_reply_send(Ok(3), 4),
        Err(ListenerError::ShortSend)
    ));
    assert_eq!(
        check_reply_send(Err(io::Error::other("send failed")), 4)
            .unwrap_err()
            .to_string(),
        "IAX2 listener network error: send failed"
    );
}

#[test]
fn inbound_peer_error_mapping_preserves_network_diagnostics() {
    use crate::client::DialError;
    use crate::server::map_inbound_peer_error;
    use crate::session::CallSetupError;

    let ListenerError::Network(error) =
        map_inbound_peer_error(DialError::Network(io::Error::from_raw_os_error(13)))
    else {
        panic!("network error must retain its original category");
    };
    assert_eq!(error.raw_os_error(), Some(13));
    for error in [
        DialError::Protocol(CallSetupError::InvalidFrame),
        DialError::ReliableWindowFull,
    ] {
        assert!(matches!(
            map_inbound_peer_error(error),
            ListenerError::InvalidFrame
        ));
    }
}

#[test]
fn listener_updates_local_nodes_and_returns_none_when_socket_is_empty() {
    let mut listener = InboundIaxListener::bind("127.0.0.1:0".parse().unwrap(), "524950").unwrap();
    assert!(listener.set_local_nodes(&["508422".to_owned()]).is_ok());
    assert_eq!(listener.local_nodes, ["508422"]);
    assert!(matches!(
        listener.poll(0, |_| true),
        Ok(ListenerEvent::None)
    ));

    let invalid = ["508422".to_owned(), "508422".to_owned()];
    assert!(matches!(
        listener.set_local_nodes(&invalid),
        Err(ListenerError::InvalidFrame)
    ));
    assert_eq!(listener.local_nodes, ["508422"]);
}

#[test]
fn called_node_accepts_only_a_single_numeric_called_number() {
    let (_client, packet) = initial_new(
        "127.0.0.1:0".parse().unwrap(),
        "127.0.0.1:9".parse().unwrap(),
    );
    assert_eq!(called_node(&packet), Some("524950"));
    assert_eq!(called_node(&[]), None);
}

#[test]
fn called_node_rejects_duplicate_empty_and_nonnumeric_called_elements() {
    let encode = |values: &[&[u8]]| {
        let elements = values
            .iter()
            .map(|value| InformationElement {
                kind: 1,
                data: value,
            })
            .collect::<Vec<_>>();
        let payload = serialize_information_elements(&elements).unwrap();
        serialize_full_frame(
            &FullFrameHeader {
                source_call_number: 42,
                retransmission: false,
                destination_call_number: 0,
                timestamp: 20,
                outgoing_sequence: 0,
                incoming_sequence: 0,
                frame_type: 6,
                subclass: IaxCommand::New.subclass_value() as u8,
                subclass_is_log: false,
            },
            &payload,
        )
        .unwrap()
    };

    assert_eq!(called_node(&encode(&[b"524950", b"508422"])), None);
    assert_eq!(called_node(&encode(&[b""])), None);
    assert_eq!(called_node(&encode(&[b"52x950"])), None);
}

#[test]
fn reaping_keeps_an_unreleased_call_route_untouched() {
    let remote = "127.0.0.1:4568".parse().unwrap();
    let mut listener = InboundIaxListener::bind("127.0.0.1:0".parse().unwrap(), "524950").unwrap();
    let _consumer = listener.router.register_call(remote, 22, 42, 7).unwrap();
    listener.routes.push(InboundRoute {
        remote,
        local_call: 22,
        remote_call: 42,
        generation: 7,
        released: Arc::new(AtomicBool::new(false)),
        cleanup: Arc::new(std::sync::atomic::AtomicU8::new(0)),
        provider: false,
        new_call: None,
    });

    listener
        .poll(100, |_| panic!("no admission datagram"))
        .unwrap();

    assert_eq!(listener.routes.len(), 1);
    assert!(listener.router.call_stats(remote, 22, 42).is_some());
}

#[test]
fn poll_routes_established_frames_before_new_call_admission() {
    let mut listener = InboundIaxListener::bind("127.0.0.1:0".parse().unwrap(), "524950").unwrap();
    let client = UdpEndpoint::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let remote = client.local_addr().unwrap();
    let mut owner = listener.router.register_call(remote, 22, 42, 7).unwrap();
    listener.routes.push(InboundRoute {
        remote,
        local_call: 22,
        remote_call: 42,
        generation: 7,
        released: Arc::new(AtomicBool::new(false)),
        cleanup: Arc::new(std::sync::atomic::AtomicU8::new(0)),
        provider: false,
        new_call: None,
    });
    client
        .send_to(
            &full_packet(42, 22, IaxCommand::Ack.subclass_value() as u8),
            listener.local_addr().unwrap(),
        )
        .unwrap();

    for _ in 0..100 {
        assert!(matches!(
            listener.poll(1, |_| panic!("existing calls need no authorization")),
            Ok(ListenerEvent::None)
        ));
        if let Some(packet) = owner.try_pop() {
            assert_eq!(packet.payload(), full_packet(42, 22, 4));
            return;
        }
        thread::sleep(Duration::from_millis(1));
    }
    panic!("listener did not route the established frame");
}

#[test]
fn egress_admission_exhausted_call_numbers_do_not_panic_or_reuse_live_calls() {
    let mut listener = InboundIaxListener::bind("127.0.0.1:0".parse().unwrap(), "524950").unwrap();
    listener.router = PeerIngressRouter::new(1).unwrap();
    let remote = "127.0.0.1:4568".parse().unwrap();
    let mut owners = Vec::new();
    for call in 16384..=32767 {
        owners.push(
            listener
                .router
                .register_call(remote, call, call, 1)
                .unwrap(),
        );
    }
    assert_eq!(listener.next_available_call(), None);
    // Exhaustion must reject a new call without invoking authorization or
    // disturbing the established call routes; non-NEW traffic is ignored.
    let server = listener.local_addr().unwrap();
    let (client, _) = initial_new("127.0.0.1:0".parse().unwrap(), server);
    assert!(matches!(
        send_until_event(
            || match listener.poll(100, |_| panic!("no free call")).unwrap() {
                ListenerEvent::None => None,
                event => Some(event),
            }
        ),
        ListenerEvent::Replied
    ));
    let mut bytes = [0; 1500];
    let (length, _) = send_until_event(|| client.try_receive(&mut bytes).unwrap());
    assert_eq!(
        decode_iax_command(&parse_full_frame_packet(&bytes[..length]).unwrap().header),
        Ok(Some(IaxCommand::Reject))
    );
    client.send_to(&full_packet(42, 0, 2), server).unwrap();
    assert!(matches!(
        send_until_event(
            || match listener.poll(100, |_| panic!("not NEW")).unwrap() {
                ListenerEvent::None => None,
                event => Some(event),
            }
        ),
        ListenerEvent::Ignored
    ));
    assert_eq!(listener.router.route_count(), 16384);
    assert!(listener.router.unregister_call(remote, 20000, 20000, 1));
    assert_eq!(listener.next_available_call(), Some(20000));
    assert!(listener.router.contains_local_call(20001));
}

#[test]
fn egress_admission_listener_reservation_failure_keeps_existing_peers() {
    let mut listener = InboundIaxListener::bind("127.0.0.1:0".parse().unwrap(), "524950").unwrap();
    listener.router = PeerIngressRouter::new(16).unwrap();
    let server = listener.local_addr().unwrap();

    let (first_client, first_initial) = initial_new("127.0.0.1:0".parse().unwrap(), server);
    let first = finish_inbound_handshake(&mut listener, &first_client, &first_initial, server);
    listener.fail_next_reserve = true;
    let (second_client, second_initial) = initial_new("127.0.0.1:0".parse().unwrap(), server);
    assert!(matches!(
        finish_inbound_handshake(&mut listener, &second_client, &second_initial, server),
        ListenerEvent::Replied
    ));
    let mut response = [0_u8; 1500];
    let (length, _) = send_until_event(|| second_client.try_receive(&mut response).unwrap());
    assert_eq!(
        decode_iax_command(&parse_full_frame_packet(&response[..length]).unwrap().header),
        Ok(Some(IaxCommand::Reject))
    );
    assert_eq!(listener.routes.len(), 1);
    assert_eq!(listener.router.route_count(), 1);
    drop(first);
}

fn finish_inbound_handshake(
    listener: &mut InboundIaxListener,
    client: &UdpEndpoint,
    initial: &[u8],
    server: SocketAddr,
) -> ListenerEvent {
    assert!(matches!(
        send_until_event(|| match listener.poll(100, |_| true).unwrap() {
            ListenerEvent::None => None,
            event => Some(event),
        }),
        ListenerEvent::Replied
    ));
    let mut response = [0_u8; 1500];
    let (length, _) = send_until_event(|| client.try_receive(&mut response).unwrap());
    let retry = retry_new_call_with_token(initial, &response[..length], 8).unwrap();
    client.send_to(&retry, server).unwrap();
    send_until_event(|| match listener.poll(100, |_| true).unwrap() {
        ListenerEvent::None => None,
        event => Some(event),
    })
}

#[test]
fn abandoned_owned_completion_hangs_up_the_actual_answered_peer() {
    let mut listener = InboundIaxListener::bind("127.0.0.1:0".parse().unwrap(), "524950").unwrap();
    let server = listener.local_addr().unwrap();
    let (client, initial) = initial_new("127.0.0.1:0".parse().unwrap(), server);
    assert!(matches!(
        send_until_event(|| match listener.poll(100, |_| true).unwrap() {
            ListenerEvent::None => None,
            event => Some(event),
        }),
        ListenerEvent::Replied
    ));
    let mut bytes = [0; 1500];
    let (length, _) = send_until_event(|| client.try_receive(&mut bytes).unwrap());
    let retry = retry_new_call_with_token(&initial, &bytes[..length], 8).unwrap();
    client.send_to(&retry, server).unwrap();
    let completed = listener
        .prepare_poll(100)
        .unwrap()
        .run(|_, _, _| true, |_| false)
        .unwrap();
    let (length, _) = send_until_event(|| client.try_receive(&mut bytes).unwrap());
    let accepted = parse_full_frame_packet(&bytes[..length]).unwrap();
    assert_eq!(
        decode_iax_command(&accepted.header),
        Ok(Some(IaxCommand::Accept))
    );
    assert_eq!(accepted.header.outgoing_sequence, 0);
    let (length, _) = send_until_event(|| client.try_receive(&mut bytes).unwrap());
    let answered = parse_full_frame_packet(&bytes[..length]).unwrap();
    assert_eq!(
        (
            answered.header.frame_type,
            answered.header.subclass,
            answered.header.outgoing_sequence
        ),
        (4, 4, 1)
    );
    // A caller can unwind or fail to reacquire its outer control mutex after
    // answer. This owned completion still owes cleanup until final transfer.
    drop(completed);
    let deadline = Instant::now() + Duration::from_millis(100);
    let hung_up = loop {
        if let Some((length, _)) = client.try_receive(&mut bytes).unwrap() {
            break parse_full_frame_packet(&bytes[..length]).unwrap().header;
        }
        assert!(
            Instant::now() < deadline,
            "answered completion dropped without HANGUP"
        );
        std::thread::yield_now();
    };
    assert_eq!(decode_iax_command(&hung_up), Ok(Some(IaxCommand::Hangup)));
    assert_eq!(hung_up.outgoing_sequence, 2);
    listener.poll(100, |_| false).unwrap();
    assert!(listener.routes.is_empty());
    assert_eq!(listener.ingress_stats().active_routes, 0);
}

#[test]
fn provider_generation_terminal_boundary_never_reuses_a_completed_call_identity() {
    use crate::provider::{AccountError, DialRequest};
    use crate::provider_tests::{account, catalog, reply, runtime};
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let mut config = account(socket.local_addr().unwrap());
    let mut listener = InboundIaxListener::bind_accounts(
        "127.0.0.1:0".parse().unwrap(),
        &[],
        std::slice::from_ref(&config),
        Some(catalog()),
    )
    .unwrap();
    listener.enable_async(runtime()).unwrap();
    let provider = thread::spawn(move || {
        let mut bytes = [0; 2048];
        let (length, source) = socket.recv_from(&mut bytes).unwrap();
        let initial = parse_full_frame_packet(&bytes[..length]).unwrap();
        let local = initial.header.source_call_number;
        reply(
            &socket,
            source,
            local,
            IaxCommand::Accept,
            0,
            1,
            &[9, 4, 0, 0, 0, 4],
        );
        socket.recv_from(&mut bytes).unwrap();
        let answer = serialize_full_frame(
            &FullFrameHeader {
                source_call_number: 77,
                destination_call_number: local,
                retransmission: false,
                timestamp: 1,
                outgoing_sequence: 1,
                incoming_sequence: 1,
                frame_type: 4,
                subclass: 4,
                subclass_is_log: false,
            },
            &[],
        )
        .unwrap();
        socket.send_to(&answer, source).unwrap();
        socket.recv_from(&mut bytes).unwrap();
        socket
    });
    let request = DialRequest {
        destination: "999".into(),
        caller_number: "KG0BP".into(),
        caller_name: String::new(),
        context: String::new(),
        timeout: Duration::from_secs(1),
    };
    let mut prepared = listener
        .prepare_dial("provider-one", 7, request.clone())
        .unwrap();
    let call = prepared.run().unwrap();
    assert_eq!(call.metadata.call_generation, 1);
    let mut peer = call.into_peer();
    let socket = provider.join().unwrap();
    peer.hangup().unwrap();
    drop(peer);
    drop(prepared);
    let mut bytes = [0; 2048];
    let (length, _) = socket.recv_from(&mut bytes).unwrap();
    assert_eq!(
        decode_iax_command(&parse_full_frame_packet(&bytes[..length]).unwrap().header),
        Ok(Some(IaxCommand::Hangup))
    );
    listener
        .poll_accounts(100, |_, _, _| false, |_| false)
        .unwrap();
    assert!(listener.routes.is_empty());
    // Isolated actual counter boundary, after a genuine configured call. No
    // admission permission, route registry, or account lifetime is fabricated.
    listener.generation = u64::MAX;
    assert!(matches!(
        listener.prepare_dial("provider-one", 7, request.clone()),
        Err(AccountError::Busy)
    ));
    config.generation = 8;
    listener.configure_accounts(&[config]).unwrap();
    assert!(matches!(
        listener.prepare_dial("provider-one", 8, request),
        Err(AccountError::Busy)
    ));
    assert_eq!(listener.generation, u64::MAX);
    assert_eq!(listener.ingress_stats().active_routes, 0);
    socket.set_nonblocking(true).unwrap();
    assert_eq!(
        socket.recv_from(&mut bytes).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
}

fn full_packet(source: u16, destination: u16, subclass: u8) -> Vec<u8> {
    serialize_full_frame(
        &FullFrameHeader {
            source_call_number: source,
            retransmission: false,
            destination_call_number: destination,
            timestamp: 30,
            outgoing_sequence: 1,
            incoming_sequence: 1,
            frame_type: 6,
            subclass,
            subclass_is_log: false,
        },
        &[],
    )
    .unwrap()
}

fn mini_packet(source: u16) -> Vec<u8> {
    serialize_mini_frame(
        &MiniFrameHeader {
            source_call_number: source,
            timestamp: 5,
        },
        &[1],
    )
    .unwrap()
}

fn malformed_new_packet(payload: &[u8]) -> Vec<u8> {
    serialize_full_frame(
        &FullFrameHeader {
            source_call_number: 42,
            retransmission: false,
            destination_call_number: 0,
            timestamp: 20,
            outgoing_sequence: 0,
            incoming_sequence: 0,
            frame_type: 6,
            subclass: IaxCommand::New.subclass_value() as u8,
            subclass_is_log: false,
        },
        payload,
    )
    .unwrap()
}

#[test]
fn listener_ignores_malformed_full_frames_and_new_information_elements() {
    let mut listener = InboundIaxListener::bind("127.0.0.1:0".parse().unwrap(), "524950").unwrap();
    let server = listener.local_addr().unwrap();
    let client = UdpEndpoint::bind("127.0.0.1:0".parse().unwrap()).unwrap();

    for packet in [&[0x80, 0][..], &malformed_new_packet(&[1])] {
        client.send_to(packet, server).unwrap();
        assert!(matches!(
            send_until_event(|| match listener.poll(1, |_| true).unwrap() {
                ListenerEvent::None => None,
                event => Some(event),
            }),
            ListenerEvent::Ignored
        ));
    }
}

#[test]
fn full_queue_hangup_keeps_route_for_retransmission_until_peer_release() {
    for asynchronous in [false, true] {
        let runtime = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap(),
        );
        let mut listener =
            InboundIaxListener::bind("127.0.0.1:0".parse().unwrap(), "524950").unwrap();
        listener.router = PeerIngressRouter::new(1).unwrap();
        let client = UdpEndpoint::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let remote = client.local_addr().unwrap();
        let mut consumer = listener.router.register_call(remote, 22, 42, 7).unwrap();
        let released = Arc::new(AtomicBool::new(false));
        listener.routes.push(InboundRoute {
            remote,
            local_call: 22,
            remote_call: 42,
            generation: 7,
            released: released.clone(),
            cleanup: Arc::new(std::sync::atomic::AtomicU8::new(0)),
            provider: false,
            new_call: None,
        });
        let ack = full_packet(42, 22, IaxCommand::Ack.subclass_value() as u8);
        listener.router.route_call(remote, 22, 42, &ack).unwrap();
        if asynchronous {
            listener.enable_async(runtime.clone()).unwrap();
        }
        let hangup = full_packet(42, 22, IaxCommand::Hangup.subclass_value() as u8);
        if asynchronous {
            client
                .send_to(&hangup, listener.local_addr().unwrap())
                .unwrap();
            send_until_event(|| (consumer.stats().dropped_packets == 1).then_some(()));
        } else {
            assert!(listener.route_existing(remote, &hangup));
        }
        assert_eq!(
            listener.ingress_stats().active_routes,
            1,
            "dropped HANGUP is not validated"
        );
        assert_eq!(listener.routes.len(), 1);
        assert_eq!(consumer.try_pop().unwrap().payload(), ack);
        let mut retry_header = parse_full_frame_packet(&hangup).unwrap().header;
        retry_header.retransmission = true;
        let retry = serialize_full_frame(&retry_header, &[]).unwrap();
        if asynchronous {
            client
                .send_to(&retry, listener.local_addr().unwrap())
                .unwrap();
        } else {
            assert!(listener.route_existing(remote, &retry));
        }
        let packet = send_until_event(|| consumer.try_pop());
        assert_eq!(packet.payload(), retry);
        let mut protocol = OutboundCallSetup::for_inbound_call(22, 42).unwrap();
        assert!(matches!(
            protocol.receive_linked(packet.payload()).unwrap(),
            crate::session::LinkedCallResponse::Ended { .. }
        ));
        assert_eq!(listener.ingress_stats().active_routes, 1);
        released.store(true, std::sync::atomic::Ordering::Release);
        listener
            .poll(100, |_| panic!("no admission datagram"))
            .unwrap();
        send_until_event(|| (listener.ingress_stats().active_routes == 0).then_some(()));
        assert!(listener.routes.is_empty());
    }
}

#[test]
fn future_sequence_hangup_cannot_retire_an_unreleased_peer_route() {
    let remote = "127.0.0.1:4568".parse().unwrap();
    let mut listener = InboundIaxListener::bind("127.0.0.1:0".parse().unwrap(), "524950").unwrap();
    let mut consumer = listener.router.register_call(remote, 22, 42, 7).unwrap();
    listener.routes.push(InboundRoute {
        remote,
        local_call: 22,
        remote_call: 42,
        generation: 7,
        released: Arc::new(AtomicBool::new(false)),
        cleanup: Arc::new(std::sync::atomic::AtomicU8::new(0)),
        provider: false,
        new_call: None,
    });
    let hangup = full_packet(42, 22, IaxCommand::Hangup.subclass_value() as u8);
    let mut header = parse_full_frame_packet(&hangup).unwrap().header;
    header.outgoing_sequence = 20;
    let future = serialize_full_frame(&header, &[]).unwrap();
    assert!(listener.route_existing(remote, &future));
    let packet = consumer.try_pop().unwrap();
    let mut protocol = OutboundCallSetup::for_inbound_call(22, 42).unwrap();
    let crate::session::LinkedCallResponse::Send(reply) =
        protocol.receive_linked(packet.payload()).unwrap()
    else {
        panic!("future hangup must request recovery, not terminate")
    };
    assert_eq!(
        decode_iax_command(&parse_full_frame_packet(&reply).unwrap().header),
        Ok(Some(IaxCommand::Vnak))
    );
    listener
        .poll(100, |_| panic!("no admission datagram"))
        .unwrap();
    assert_eq!(listener.ingress_stats().active_routes, 1);
    assert_eq!(listener.routes.len(), 1);
    let ping = full_packet(42, 22, IaxCommand::Ping.subclass_value() as u8);
    assert!(listener.route_existing(remote, &ping));
    assert!(matches!(
        protocol
            .receive_linked(consumer.try_pop().unwrap().payload())
            .unwrap(),
        crate::session::LinkedCallResponse::SendReliable(_)
    ));
}

#[test]
fn existing_full_frame_and_hangup_are_routed_until_peer_release() {
    let remote: SocketAddr = "127.0.0.1:4568".parse().unwrap();
    let mut listener = InboundIaxListener::bind("127.0.0.1:0".parse().unwrap(), "524950").unwrap();
    let mut consumer = listener.router.register_call(remote, 22, 42, 7).unwrap();
    listener.routes.push(InboundRoute {
        remote,
        local_call: 22,
        remote_call: 42,
        generation: 7,
        released: Arc::new(AtomicBool::new(false)),
        cleanup: Arc::new(std::sync::atomic::AtomicU8::new(0)),
        provider: false,
        new_call: None,
    });

    let ack = full_packet(42, 22, IaxCommand::Ack.subclass_value() as u8);
    assert!(listener.route_existing(remote, &ack));
    assert_eq!(consumer.try_pop().unwrap().payload(), ack);

    let hangup = full_packet(42, 22, IaxCommand::Hangup.subclass_value() as u8);
    assert!(listener.route_existing(remote, &hangup));
    assert_eq!(consumer.try_pop().unwrap().payload(), hangup);
    assert_eq!(listener.routes.len(), 1);
    assert!(listener.router.call_stats(remote, 22, 42).is_some());
}

#[test]
fn existing_routes_ignore_malformed_and_unknown_call_frames() {
    let remote: SocketAddr = "127.0.0.1:4568".parse().unwrap();
    let mut listener = InboundIaxListener::bind("127.0.0.1:0".parse().unwrap(), "524950").unwrap();
    assert!(!listener.route_existing(remote, &[0x80, 0x01]));
    assert!(!listener.route_existing(remote, &full_packet(42, 22, 4)));
    let mut oversized = full_packet(42, 22, 4);
    oversized.resize(crate::ingress::MAX_DATAGRAM_SIZE + 1, 0);
    let mut routed = InboundIaxListener::bind("127.0.0.1:0".parse().unwrap(), "524950").unwrap();
    let _consumer = routed.router.register_call(remote, 22, 42, 7).unwrap();
    assert!(routed.route_existing(remote, &oversized));
    assert!(!listener.route_existing(remote, &mini_packet(42)));
    assert!(!listener.route_existing(remote, &[0, 0]));
}

#[test]
fn listener_ignores_oversized_receive_without_losing_later_admission() {
    let mut listener = InboundIaxListener::bind("127.0.0.1:0".parse().unwrap(), "524950").unwrap();
    let server = listener.local_addr().unwrap();
    crate::network::inject_receive(
        server,
        Ok((
            crate::ingress::MAX_DATAGRAM_SIZE + 1,
            "127.0.0.1:4568".parse().unwrap(),
        )),
    );
    assert!(matches!(
        listener.poll(0, |_| false).unwrap(),
        ListenerEvent::Ignored
    ));
    let (client, initial) = initial_new("127.0.0.1:0".parse().unwrap(), server);
    assert!(matches!(
        finish_inbound_handshake(&mut listener, &client, &initial, server),
        ListenerEvent::Accepted(_)
    ));
}

#[test]
fn existing_mini_frame_routes_only_unique_call_identity() {
    let remote: SocketAddr = "127.0.0.1:4568".parse().unwrap();
    let mut listener = InboundIaxListener::bind("127.0.0.1:0".parse().unwrap(), "524950").unwrap();
    let mut consumer = listener.router.register_call(remote, 22, 42, 7).unwrap();
    let packet = mini_packet(42);
    assert!(listener.route_existing(remote, &packet));
    assert_eq!(consumer.try_pop().unwrap().payload(), packet);

    let mut ambiguous = InboundIaxListener::bind("127.0.0.1:0".parse().unwrap(), "524950").unwrap();
    let _first = ambiguous.router.register_call(remote, 22, 42, 7).unwrap();
    let _second = ambiguous.router.register_call(remote, 23, 42, 8).unwrap();
    assert!(ambiguous.route_existing(remote, &packet));
}

#[test]
fn full_ingress_queue_keeps_existing_full_call_routed() {
    let remote: SocketAddr = "127.0.0.1:4568".parse().unwrap();
    let mut listener = InboundIaxListener::bind("127.0.0.1:0".parse().unwrap(), "524950").unwrap();
    listener.router = PeerIngressRouter::new(1).unwrap();
    let _consumer = listener.router.register_call(remote, 22, 42, 7).unwrap();
    let ack = full_packet(42, 22, IaxCommand::Ack.subclass_value() as u8);
    assert!(listener.router.route_call(remote, 22, 42, &ack).is_ok());

    assert!(listener.route_existing(remote, &ack));
    assert_eq!(
        listener
            .router
            .call_stats(remote, 22, 42)
            .unwrap()
            .dropped_packets,
        1
    );
}

fn send_until_event<T>(mut poll: impl FnMut() -> Option<T>) -> T {
    for _ in 0..100 {
        if let Some(event) = poll() {
            return event;
        }
        thread::sleep(Duration::from_millis(1));
    }
    panic!("listener did not produce the expected event");
}

fn initial_new_for_node(
    called_node: &str,
    local: SocketAddr,
    remote: SocketAddr,
) -> (UdpEndpoint, Vec<u8>) {
    let source_call = 42;
    let setup = OutboundCallSetup::new(
        source_call,
        7,
        &[
            InformationElement {
                kind: 6,
                data: b"radio",
            },
            InformationElement {
                kind: 1,
                data: called_node.as_bytes(),
            },
            InformationElement {
                kind: 2,
                data: b"506315",
            },
            InformationElement {
                kind: 8,
                data: &4_u32.to_be_bytes(),
            },
            InformationElement {
                kind: 9,
                data: &4_u32.to_be_bytes(),
            },
        ],
    )
    .unwrap();
    let client = UdpEndpoint::bind(local).unwrap();
    client.send_to(setup.initial_packet(), remote).unwrap();
    (client, setup.initial_packet().to_vec())
}

fn initial_new(local: SocketAddr, remote: SocketAddr) -> (UdpEndpoint, Vec<u8>) {
    initial_new_for_node("524950", local, remote)
}

#[test]
fn one_listener_dispatches_inbound_calls_to_any_configured_local_node() {
    let mut listener = InboundIaxListener::bind_many(
        "127.0.0.1:0".parse().unwrap(),
        &["524950".to_owned(), "508422".to_owned()],
    )
    .unwrap();
    let server = listener.local_addr().unwrap();
    let (client, initial) = initial_new_for_node("508422", "127.0.0.1:0".parse().unwrap(), server);
    let mut response = [0_u8; 1500];
    assert!(matches!(
        send_until_event(|| match listener.poll(100, |_| true).unwrap() {
            ListenerEvent::None => None,
            event => Some(event),
        }),
        ListenerEvent::Replied
    ));
    let (length, _) = send_until_event(|| client.try_receive(&mut response).unwrap());
    let retry = retry_new_call_with_token(&initial, &response[..length], 8).unwrap();
    client.send_to(&retry, server).unwrap();
    let accepted =
        match send_until_event(|| match listener.poll(100, |remote| remote == "506315") {
            Ok(ListenerEvent::None) => None,
            Ok(event) => Some(event),
            Err(error) => panic!("listener failed: {error}"),
        }) {
            ListenerEvent::Accepted(peer) => peer,
            _ => panic!("call for second local node was not accepted"),
        };
    assert_eq!(accepted.local_node, "508422");
}

#[test]
fn inbound_listener_challenges_then_accepts_authorized_ulaw_call() {
    let mut listener = InboundIaxListener::bind("127.0.0.1:0".parse().unwrap(), "524950").unwrap();
    let server = listener.local_addr().unwrap();
    let (client, initial) = initial_new("127.0.0.1:0".parse().unwrap(), server);
    let remote = client.local_addr().unwrap();

    assert!(matches!(
        send_until_event(|| {
            match listener
                .poll(100, |_| panic!("authorization before token validation"))
                .unwrap()
            {
                ListenerEvent::None => None,
                event => Some(event),
            }
        }),
        ListenerEvent::Replied
    ));
    let mut challenge_buffer = [0_u8; 1500];
    let (length, address) = send_until_event(|| client.try_receive(&mut challenge_buffer).unwrap());
    assert_eq!(address, server);
    let challenge = &challenge_buffer[..length];
    assert_eq!(
        decode_iax_command(&parse_full_frame_packet(challenge).unwrap().header),
        Ok(Some(IaxCommand::CallToken))
    );
    let retry = retry_new_call_with_token(&initial, challenge, 8).unwrap();
    client.send_to(&retry, server).unwrap();

    let accepted = match send_until_event(|| {
        match listener.poll(100, |node| {
            assert!(client.try_receive(&mut [0; 1500]).unwrap().is_none());
            node == "506315"
        }) {
            Ok(ListenerEvent::None) => None,
            Ok(event) => Some(event),
            Err(error) => panic!("listener failed: {error}"),
        }
    }) {
        ListenerEvent::Accepted(peer) => peer,
        _ => panic!("authorized call was not accepted"),
    };
    assert_eq!(accepted.remote_node, "506315");
    assert_eq!(accepted.remote, remote);
    let (length, address) = send_until_event(|| client.try_receive(&mut challenge_buffer).unwrap());
    assert_eq!(address, server);
    let accept = parse_full_frame_packet(&challenge_buffer[..length]).unwrap();
    assert_eq!(
        decode_iax_command(&accept.header),
        Ok(Some(IaxCommand::Accept))
    );
    assert_eq!(accept.header.source_call_number, accepted.local_call);
    assert_eq!(accept.header.outgoing_sequence, 0);
    let (length, address) = send_until_event(|| client.try_receive(&mut challenge_buffer).unwrap());
    assert_eq!(address, server);
    let answer = parse_full_frame_packet(&challenge_buffer[..length]).unwrap();
    assert_eq!((answer.header.frame_type, answer.header.subclass), (4, 4));
    assert_eq!(
        (
            answer.header.outgoing_sequence,
            answer.header.incoming_sequence
        ),
        (1, 1)
    );
    assert_eq!(answer.header.source_call_number, accepted.local_call);
    assert_eq!(answer.header.destination_call_number, 42);
    assert!(answer.payload.is_empty());

    let local_call = accepted.local_call;
    let mut peer = (*accepted).into_peer();
    let mut audio_packet = [0_u8; 256];
    let length = encode_mini_voice_frame(
        &G711Ulaw,
        MiniFrameHeader {
            source_call_number: 42,
            timestamp: 20,
        },
        &[0.25; 80],
        &mut audio_packet,
    )
    .unwrap();
    client.send_to(&audio_packet[..length], server).unwrap();
    let mut samples = [0.0; 80];
    let mut text = [0_u8; 32];
    let mut audio_count = None;
    for _ in 0..100 {
        listener.poll(100, |_| true).unwrap();
        if let crate::client::IaxPeerEvent::Audio(count) =
            peer.poll_event(&mut samples, &mut text).unwrap()
        {
            audio_count = Some(count);
            break;
        }
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(audio_count, Some(80));
    assert!(samples.iter().all(|sample| *sample > 0.0));
    assert_eq!(peer.local_call_number(), local_call);
}

#[test]
fn inbound_listener_rejects_a_token_valid_call_denied_by_product_policy() {
    let mut listener = InboundIaxListener::bind("127.0.0.1:0".parse().unwrap(), "524950").unwrap();
    let server = listener.local_addr().unwrap();
    let (client, initial) = initial_new("127.0.0.1:0".parse().unwrap(), server);
    let mut response = [0_u8; 1500];
    assert!(matches!(
        send_until_event(|| match listener.poll(100, |_| true).unwrap() {
            ListenerEvent::None => None,
            event => Some(event),
        }),
        ListenerEvent::Replied
    ));
    let (length, _) = send_until_event(|| client.try_receive(&mut response).unwrap());
    let retry = retry_new_call_with_token(&initial, &response[..length], 8).unwrap();
    client.send_to(&retry, server).unwrap();

    assert!(matches!(
        send_until_event(|| match listener.poll(100, |_| false).unwrap() {
            ListenerEvent::None => None,
            event => Some(event),
        }),
        ListenerEvent::Replied
    ));
    let (length, address) = send_until_event(|| client.try_receive(&mut response).unwrap());
    assert_eq!(address, server);
    assert_eq!(
        decode_iax_command(&parse_full_frame_packet(&response[..length]).unwrap().header),
        Ok(Some(IaxCommand::Reject))
    );
    assert!(client.try_receive(&mut response).unwrap().is_none());
}

#[test]
fn inbound_listener_reuses_peer_capacity_after_session_drop() {
    let mut listener = InboundIaxListener::bind("127.0.0.1:0".parse().unwrap(), "524950").unwrap();
    listener.router = PeerIngressRouter::new(16).unwrap();
    let server = listener.local_addr().unwrap();
    let (client, initial) = initial_new("127.0.0.1:0".parse().unwrap(), server);
    let mut response = [0_u8; 1500];

    assert!(matches!(
        send_until_event(|| match listener.poll(100, |_| true).unwrap() {
            ListenerEvent::None => None,
            event => Some(event),
        }),
        ListenerEvent::Replied
    ));
    let (length, _) = send_until_event(|| client.try_receive(&mut response).unwrap());
    let retry = retry_new_call_with_token(&initial, &response[..length], 8).unwrap();
    client.send_to(&retry, server).unwrap();
    let first = match send_until_event(|| match listener.poll(100, |_| true).unwrap() {
        ListenerEvent::None => None,
        event => Some(event),
    }) {
        ListenerEvent::Accepted(peer) => peer,
        _ => panic!("first authorized call was not accepted"),
    };
    let (length, address) = send_until_event(|| client.try_receive(&mut response).unwrap());
    assert_eq!(address, server);
    assert_eq!(
        decode_iax_command(&parse_full_frame_packet(&response[..length]).unwrap().header),
        Ok(Some(IaxCommand::Accept))
    );
    let (length, _) = send_until_event(|| client.try_receive(&mut response).unwrap());
    let answer = parse_full_frame_packet(&response[..length]).unwrap();
    assert_eq!((answer.header.frame_type, answer.header.subclass), (4, 4));
    drop((*first).into_peer());

    let setup = OutboundCallSetup::new(
        43,
        8,
        &[
            InformationElement {
                kind: 6,
                data: b"radio",
            },
            InformationElement {
                kind: 1,
                data: b"524950",
            },
            InformationElement {
                kind: 2,
                data: b"506315",
            },
            InformationElement {
                kind: 8,
                data: &4_u32.to_be_bytes(),
            },
            InformationElement {
                kind: 9,
                data: &4_u32.to_be_bytes(),
            },
        ],
    )
    .unwrap();
    let second_initial = setup.initial_packet().to_vec();
    client.send_to(&second_initial, server).unwrap();
    assert!(matches!(
        send_until_event(|| match listener.poll(101, |_| true).unwrap() {
            ListenerEvent::None => None,
            event => Some(event),
        }),
        ListenerEvent::Replied
    ));
    let (length, _) = send_until_event(|| client.try_receive(&mut response).unwrap());
    let retry = retry_new_call_with_token(&second_initial, &response[..length], 8).unwrap();
    client.send_to(&retry, server).unwrap();

    assert!(matches!(
        send_until_event(|| match listener.poll(101, |_| true).unwrap() {
            ListenerEvent::None => None,
            event => Some(event),
        }),
        ListenerEvent::Accepted(_)
    ));
}

#[test]
fn egress_admission_router_reservation_failure_keeps_existing_peers() {
    let mut listener = InboundIaxListener::bind("127.0.0.1:0".parse().unwrap(), "524950").unwrap();
    listener.router = PeerIngressRouter::new(16).unwrap();
    listener
        .router
        .register_call("127.0.0.1:4568".parse().unwrap(), 22, 42, 1)
        .unwrap();
    let server = listener.local_addr().unwrap();
    let (client, initial) = initial_new("127.0.0.1:0".parse().unwrap(), server);
    let mut response = [0_u8; 1500];

    assert!(matches!(
        send_until_event(|| match listener.poll(100, |_| true).unwrap() {
            ListenerEvent::None => None,
            event => Some(event),
        }),
        ListenerEvent::Replied
    ));
    let (length, _) = send_until_event(|| client.try_receive(&mut response).unwrap());
    let retry = retry_new_call_with_token(&initial, &response[..length], 8).unwrap();
    listener.router.fail_next_reserve = true;
    client.send_to(&retry, server).unwrap();

    assert!(matches!(
        send_until_event(|| match listener.poll(100, |_| true).unwrap() {
            ListenerEvent::None => None,
            event => Some(event),
        }),
        ListenerEvent::Replied
    ));
    let (length, _) = send_until_event(|| client.try_receive(&mut response).unwrap());
    assert_eq!(
        decode_iax_command(&parse_full_frame_packet(&response[..length]).unwrap().header),
        Ok(Some(IaxCommand::Reject))
    );
}

#[test]
fn original_outgoing_deadline_cannot_be_renewed_after_the_actual_route_install() {
    use crate::provider::{AccountError, DialRequest};
    let remote = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    remote.set_nonblocking(true).unwrap();
    let config = crate::provider_tests::account(remote.local_addr().unwrap());
    let mut listener = InboundIaxListener::bind_accounts(
        "127.0.0.1:0".parse().unwrap(),
        &[],
        &[config],
        Some(crate::provider_tests::catalog()),
    )
    .unwrap();
    listener
        .enable_async(crate::provider_tests::runtime())
        .unwrap();
    let mut prepared = listener
        .prepare_dial(
            "provider-one",
            7,
            DialRequest {
                destination: "999".into(),
                caller_number: "".into(),
                caller_name: "".into(),
                context: "".into(),
                timeout: Duration::from_secs(1),
            },
        )
        .unwrap();
    prepared
        .route
        .install(Instant::now() + Duration::from_secs(1))
        .unwrap();
    // This is the same legal scheduling gap between a completed route install
    // and common setup: the original absolute call deadline has already passed.
    assert!(matches!(
        prepared.route.dial(
            crate::client::CallRequest {
                remote: remote.local_addr().unwrap(),
                local_call: prepared.route.local_call,
                secret: "fixture-secret",
                timeout: Duration::from_secs(1)
            },
            &[],
            prepared.catalog.clone(),
            Instant::now() - Duration::from_secs(1),
            None,
        ),
        Err(AccountError::Call(crate::client::DialError::Timeout))
    ));
    assert_eq!(
        remote.recv_from(&mut [0; 2048]).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    drop(prepared);
    listener
        .poll_accounts(1000, |_, _, _| false, |_| false)
        .unwrap();
    assert_eq!(listener.ingress_stats().active_routes, 0);
}

type DialPublication = Box<dyn FnOnce()>;
thread_local! { static DIAL_PUBLICATION:std::cell::RefCell<Option<(std::sync::Arc<crate::provider::Life>,DialPublication)>>=const{std::cell::RefCell::new(None)}; }
pub(super) fn dial_checkpoint(ownership: &crate::provider::Ownership) {
    let action = DIAL_PUBLICATION.with(|slot| {
        let mut slot = slot.borrow_mut();
        if slot
            .as_ref()
            .is_some_and(|(operation, _)| std::sync::Arc::ptr_eq(operation, &ownership.operation))
        {
            slot.take().map(|(_, action)| action)
        } else {
            None
        }
    });
    if let Some(action) = action {
        action();
    }
}
#[test]
fn real_account_retirement_after_answer_but_before_owned_dial_return_sends_cleanup() {
    use crate::provider::{AccountError, DialRequest};
    let remote = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let config = crate::provider_tests::account(remote.local_addr().unwrap());
    let mut owner = InboundIaxListener::bind_accounts(
        "127.0.0.1:0".parse().unwrap(),
        &[],
        &[config],
        Some(crate::provider_tests::catalog()),
    )
    .unwrap();
    owner
        .enable_async(crate::provider_tests::runtime())
        .unwrap();
    let listener = std::sync::Arc::new(std::sync::Mutex::new(owner));
    let mut prepared = listener
        .lock()
        .unwrap()
        .prepare_dial(
            "provider-one",
            7,
            DialRequest {
                destination: "999".into(),
                caller_number: "".into(),
                caller_name: "".into(),
                context: "".into(),
                timeout: Duration::from_secs(3),
            },
        )
        .unwrap();
    let control = listener.clone();
    DIAL_PUBLICATION.with(|slot| {
        *slot.borrow_mut() = Some((
            prepared.route.ownership.operation.clone(),
            Box::new(move || control.lock().unwrap().configure_accounts(&[]).unwrap()),
        ))
    });
    let (answered, _) = crate::provider_tests::answer_outgoing(remote);
    assert!(matches!(prepared.run(), Err(AccountError::Retired)));
    assert!(DIAL_PUBLICATION.with(|slot| slot.borrow().is_none()));
    let socket = answered.join().unwrap();
    let mut bytes = [0; 2048];
    let (length, _) = socket.recv_from(&mut bytes).unwrap();
    assert_eq!(
        decode_iax_command(&parse_full_frame_packet(&bytes[..length]).unwrap().header),
        Ok(Some(IaxCommand::Hangup))
    );
    drop(prepared);
    listener
        .lock()
        .unwrap()
        .poll_accounts(1000, |_, _, _| false, |_| false)
        .unwrap();
    assert_eq!(listener.lock().unwrap().ingress_stats().active_routes, 0);
}
