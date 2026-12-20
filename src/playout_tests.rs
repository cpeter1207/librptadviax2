use super::*;
use crate::jitter::fixture::Fixture;
use std::time::Duration;

#[test]
fn radio_cursor_preserves_partial_overlap_and_timed_source_deadline() {
    let fixture = Fixture::new();
    let origin = Instant::now();
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    playout.enable_radio_rendered();
    let put = |playout: &mut Playout, ms: u32, timed: bool| {
        let instant = origin + Duration::from_millis(u64::from(ms));
        let receipt = Receipt { instant };
        playout
            .put_received_observed(
                MediaPosition::Iax {
                    timestamp: 1000 + ms,
                    mini: false,
                },
                instant,
                &[0x80; 160],
                None,
                timed.then_some(receipt),
                Some((receipt, 0, !timed)),
            )
            .unwrap();
    };
    let start = (0x1_0000_0000 + 1000) * 8;
    put(&mut playout, 0, false);
    put(&mut playout, 10, false);
    fixture.packet(0, start, &[0x80; 160], 0);
    fixture.packet(0, start + 80, &[0x80; 160], -80);
    let mut pcm = [0.; 160];
    let at = |ms| origin + Duration::from_millis(ms);
    assert_eq!(
        playout.poll(at(20), &mut pcm).unwrap(),
        IaxPeerEvent::Audio(160)
    );
    assert_eq!(
        playout.poll(at(30), &mut pcm).unwrap(),
        IaxPeerEvent::Audio(80)
    );
    let tail = playout.radio_rendered().unwrap();
    assert_eq!(tail.packet.receipt.instant, at(10));
    assert_eq!(tail.frames.get(), 80);

    // A subsequent timed owner retains its original expiry policy even when
    // the backend advances past an older receipt without selecting its PCM.
    put(&mut playout, 40, true);
    put(&mut playout, 60, true);
    fixture.packet(0, start + 480, &[0x80; 160], 0);
    assert_eq!(
        playout.poll(at(80), &mut pcm).unwrap(),
        IaxPeerEvent::Audio(160)
    );
    assert!(playout.radio_rendered().is_none());
    assert_eq!(playout.last_span().receipt.unwrap().instant, at(60));
    assert_eq!(playout.original_deadline(), Some(at(40)));
}

#[test]
fn accepted_original_receipts_have_a_separate_bounded_metadata_budget() {
    let (clock, receiver, sender) = crate::source_time::tests::timestamp_probe();
    let fixture = Fixture::new();
    let origin = Instant::now();
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    let ordinary = Fixture::new();
    let mut radio = Playout::new(
        unsafe { Jitter::new(ordinary.descriptor()) }.unwrap(),
        origin,
    );
    radio.enable_radio_rendered();
    // A backend may discard older packets internally. Its valid Accepted status
    // cannot grow the caller's provenance map beyond its own 64-record budget.
    for index in 0..65 {
        sender
            .send_to(&[0xff; 160], receiver.local_addr().unwrap())
            .unwrap();
        let mut payload = [0; 160];
        let (_, _, receipt) = clock.receive(&receiver, &mut payload).unwrap();
        let receipt = receipt.unwrap();
        // The same real admission can lose its optional tag without losing ordinary PCM.
        radio
            .put_received_observed(
                MediaPosition::Iax {
                    timestamp: index * 20,
                    mini: false,
                },
                receipt.instant,
                &payload,
                None,
                None,
                Some((receipt, 0, true)),
            )
            .unwrap();
        let result = playout.put_received(
            MediaPosition::Iax {
                timestamp: index * 20,
                mini: false,
            },
            receipt.instant,
            &payload,
            None,
            Some(receipt),
        );
        if index == 64 {
            assert!(matches!(result, Err(DialError::Jitter)));
        } else {
            result.unwrap();
        }
    }
    assert_eq!(playout.anchors.len(), 64);
    assert_eq!(fixture.puts().len(), 65);

    assert_eq!(radio.anchors.len(), 64);
    assert_eq!(ordinary.puts().len(), 65);
    let (timestamp, span, _, bytes) = ordinary.puts().pop().unwrap();
    assert_eq!(radio.accepted_original().unwrap().position * 8, timestamp);
    ordinary.packet(0, timestamp, &bytes, 0);
    let released_at = Instant::now();
    assert_eq!(
        radio.poll(released_at, &mut [0.; 160]).unwrap(),
        IaxPeerEvent::Audio(span as usize)
    );
    assert!(radio.radio_rendered().is_none());

    // The backend selected packet 65, leaving the 64 discarded positions behind it.
    // Packet 66 arrives one packet interval later, with no quiet reset or new KEY.
    let next = released_at + Duration::from_millis(20);
    select_radio_voice(&mut radio, &ordinary, 65 * 20, true, 0, next);
    let fresh = radio.accepted_original().unwrap();
    assert_eq!(fresh.position * 8, timestamp + u64::from(span));
    assert_eq!(fresh.receipt.instant, next);
    assert_eq!(fresh.unkey_serial, 0);
    let rendered = radio.radio_rendered().unwrap();
    assert_eq!(rendered.packet, fresh);
    assert_eq!(rendered.frames.get(), 160);
    assert_eq!(ordinary.resets(), 0);
}

#[test]
fn watchdog_observes_only_advancing_native_accepted_original_voice() {
    let fixture = Fixture::new();
    let origin = Instant::now();
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    let ingest = |playout: &mut Playout, timestamp, millis, original: bool, serial| {
        let at = origin + Duration::from_millis(millis);
        playout
            .put_received_observed(
                MediaPosition::Iax {
                    timestamp,
                    mini: false,
                },
                at,
                &[0x80; 160],
                None,
                None,
                original.then_some((Receipt { instant: at }, serial, true)),
            )
            .unwrap();
    };

    // Native reception without trusted timing may move the frontier, not liveness.
    ingest(&mut playout, 1000, 0, false, 0);
    assert!(playout.accepted_original().is_none());
    ingest(&mut playout, 1000, 1, true, 0);
    assert!(playout.accepted_original().is_none());
    ingest(&mut playout, 1020, 20, true, 0);
    let first = playout.accepted_original().unwrap();
    assert_eq!(first.position, 0x1_0000_0000 + 1020);
    assert_eq!(first.receipt.instant, origin + Duration::from_millis(20));
    assert_eq!(first.unkey_serial, 0);
    for status in [1, 2, 3] {
        fixture.admission(status);
        ingest(&mut playout, 1040, 40, true, 0);
        assert_eq!(playout.accepted_original(), Some(first));
    }

    // Native jitter can accept a replay after reset; the ingress frontier survives.
    playout.clear().unwrap();
    fixture.admission(0);
    ingest(&mut playout, 1020, 50, true, 1);
    assert_eq!(playout.accepted_original(), Some(first));
    ingest(&mut playout, 1040, 60, true, 1);
    let next = playout.accepted_original().unwrap();
    assert_eq!(next.position, 0x1_0000_0000 + 1040);
    assert_eq!(next.receipt.instant, origin + Duration::from_millis(60));
    assert_eq!(next.unkey_serial, 1);
    assert!(playout.anchors.is_empty(), "no playout provenance changes");
}

#[test]
fn real_rendered_radio_packet_retains_origin_across_partial_pcm_and_excludes_plc() {
    let fixture = Fixture::new();
    let origin = Instant::now();
    let mut codec = provider_decoder("g711", crate::codec::providers::ProfileId::G711Mu);
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    playout.enable_radio_rendered();
    let put = |playout: &mut Playout, timestamp, millis, decoder: &Decoder| {
        let at = origin + Duration::from_millis(millis);
        playout
            .put_received_observed(
                MediaPosition::Iax {
                    timestamp,
                    mini: false,
                },
                at,
                &[0x80; 160],
                Some(decoder),
                None,
                Some((Receipt { instant: at }, 0, true)),
            )
            .unwrap();
    };
    put(&mut playout, 1000, 0, &codec.decoder);
    let normalized = (0x1_0000_0000 + 1000) * 8;
    fixture.packet(0, normalized, &[0x80; 160], 0);
    assert_eq!(
        playout
            .poll_with_codec(origin, &mut [0.0; 80], Some(&mut codec.decoder))
            .unwrap(),
        IaxPeerEvent::Audio(80)
    );
    let original = playout.radio_rendered().unwrap();
    assert_eq!(original.packet.position, 0x1_0000_0000 + 1000);
    assert_eq!(original.packet.receipt.instant, origin);
    assert_eq!(original.frames.get(), 80);
    assert!(RenderedOriginal::audio(Some(original.packet), 0).is_none());

    // A newer accepted packet must not relabel the remainder of selected PCM.
    put(&mut playout, 1020, 20, &codec.decoder);
    assert_ne!(playout.accepted_original(), Some(original.packet));
    let later = origin + Duration::from_millis(20);
    assert_eq!(
        playout
            .poll_with_codec(later, &mut [0.0; 80], Some(&mut codec.decoder))
            .unwrap(),
        IaxPeerEvent::Audio(80)
    );
    assert_eq!(playout.radio_rendered(), Some(original));
    for insertion in [false, true] {
        fixture.gap(0, normalized + 160, 80, insertion);
        assert!(matches!(
            playout
                .poll_with_codec(later, &mut [0.0; 80], Some(&mut codec.decoder))
                .unwrap(),
            IaxPeerEvent::Audio(_) | IaxPeerEvent::Gap(_)
        ));
        assert!(
            playout.radio_rendered().is_none(),
            "concealment is not original"
        );
    }
}

fn select_radio_voice(
    playout: &mut Playout,
    fixture: &Fixture,
    timestamp: u32,
    mini: bool,
    serial: u64,
    at: Instant,
) {
    playout
        .put_received_observed(
            MediaPosition::Iax {
                timestamp: if mini { timestamp & 0xffff } else { timestamp },
                mini,
            },
            at,
            &[0x80; 160],
            None,
            None,
            Some((Receipt { instant: at }, serial, true)),
        )
        .unwrap();
    let (wire, span, _, bytes) = fixture.puts().pop().unwrap();
    assert_eq!(wire, (0x1_0000_0000 + u64::from(timestamp)) * 8);
    assert_eq!(span, 160);
    fixture.packet(0, wire, &bytes, 0);
    assert_eq!(
        playout.poll(at, &mut [0.; 160]).unwrap(),
        IaxPeerEvent::Audio(160)
    );
}

#[test]
fn full_voice_establishes_the_next_mini_epoch() {
    let fixture = Fixture::new();
    let origin = Instant::now();
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    playout.enable_radio_rendered();
    assert!(playout.key(65_490).unwrap());
    select_radio_voice(&mut playout, &fixture, 65_510, false, 0, origin);
    let at = |ms| origin + Duration::from_millis(ms);
    select_radio_voice(&mut playout, &fixture, 65_550, false, 0, at(40));
    let full = playout.accepted_original().unwrap();
    assert_eq!(full.position, 0x1_0000_0000 + 65_550);
    select_radio_voice(&mut playout, &fixture, 65_570, true, 0, at(60));
    let mini = playout.radio_rendered().unwrap();
    assert_eq!(mini.packet.position, full.position + 20);
    assert_eq!(mini.packet.receipt.instant, at(60));
    assert_eq!(playout.accepted_original(), Some(mini.packet));
}

#[test]
fn full_key_after_long_pause_reanchors_mini_without_requalifying_replay() {
    let fixture = Fixture::new();
    let origin = Instant::now();
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    playout.enable_radio_rendered();
    assert!(playout.key(980).unwrap());
    select_radio_voice(&mut playout, &fixture, 980, false, 0, origin);
    let previous = origin + Duration::from_millis(20);
    select_radio_voice(&mut playout, &fixture, 1000, true, 0, previous);
    let first = playout.accepted_original().unwrap();
    assert_eq!(first.unkey_serial, 0);
    assert_eq!(playout.radio_rendered().unwrap().packet, first);
    playout.unkey();
    assert_eq!(
        playout.poll(previous, &mut []).unwrap(),
        IaxPeerEvent::RadioUnkey
    );

    // Still inside the same 16-bit timestamp epoch, but over half a Mini period later.
    let later = previous + Duration::from_millis(40_020);
    assert!(playout.key(41_000).unwrap());
    assert_eq!(playout.accepted_original(), Some(first));
    // Before the next original, an old Mini could look like a packet at
    // 66536 ms. The new full KEY did not establish that next Mini epoch.
    let stale = later - Duration::from_millis(10);
    playout
        .put_received_observed(
            MediaPosition::Iax {
                timestamp: 1000,
                mini: true,
            },
            stale,
            &[0x80; 160],
            None,
            None,
            Some((Receipt { instant: stale }, 1, true)),
        )
        .unwrap();
    assert_eq!(playout.accepted_original(), Some(first));
    assert!(playout.anchors.is_empty());
    select_radio_voice(&mut playout, &fixture, 41_020, true, 1, later);
    let fresh = playout.accepted_original().unwrap();
    assert_eq!(fresh.position, 0x1_0000_0000 + 41_020);
    assert_eq!(fresh.receipt.instant, later);
    assert_eq!(fresh.unkey_serial, 1);
    let rendered = playout.radio_rendered().unwrap();
    assert_eq!(rendered.packet, fresh);
    assert_eq!(rendered.frames.get(), 160);

    // A KEY with an older timestamp must not rewind the accepted voice frontier.
    playout.unkey();
    assert_eq!(
        playout.poll(later, &mut []).unwrap(),
        IaxPeerEvent::RadioUnkey
    );
    assert!(playout.key(40_980).unwrap());
    assert_eq!(playout.accepted_original(), Some(fresh));
    let retry = later + Duration::from_millis(20);
    select_radio_voice(&mut playout, &fixture, 41_020, true, 2, retry);
    assert_eq!(playout.accepted_original(), Some(fresh));
    assert!(playout.radio_rendered().is_none());
}

#[test]
fn native_reset_replay_stays_untagged_but_next_keyed_epoch_can_render_original() {
    let fixture = Fixture::new();
    let origin = Instant::now();
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    playout.enable_radio_rendered();
    let ingest = |playout: &mut Playout, timestamp, serial, at| {
        playout
            .put_received_observed(
                MediaPosition::Iax {
                    timestamp,
                    mini: false,
                },
                at,
                &[0x80; 160],
                None,
                None,
                Some((Receipt { instant: at }, serial, true)),
            )
            .unwrap();
        fixture.packet(
            0,
            (0x1_0000_0000 + u64::from(timestamp)) * 8,
            &[0x80; 160],
            0,
        );
    };
    ingest(&mut playout, 1000, 0, origin);
    assert_eq!(
        playout.poll(origin, &mut [0.0; 160]).unwrap(),
        IaxPeerEvent::Audio(160)
    );
    assert_eq!(playout.radio_rendered().unwrap().packet.unkey_serial, 0);
    playout.unkey();
    assert_eq!(
        playout.poll(origin, &mut []).unwrap(),
        IaxPeerEvent::RadioUnkey
    );
    assert_eq!(fixture.resets(), 1);

    assert!(playout.key(1020).unwrap());
    let later = origin + Duration::from_millis(50);
    // The newly empty backend accepts this same old coordinate again. Legacy
    // media semantics stay intact; it cannot qualify the authoritative epoch.
    ingest(&mut playout, 1000, 1, later);
    assert_eq!(
        playout.poll(later, &mut [0.0; 160]).unwrap(),
        IaxPeerEvent::Audio(160)
    );
    assert!(playout.radio_rendered().is_none());
    ingest(&mut playout, 1020, 1, later);
    assert_eq!(
        playout.poll(later, &mut [0.0; 160]).unwrap(),
        IaxPeerEvent::Audio(160)
    );
    let resumed = playout.radio_rendered().unwrap();
    assert_eq!(resumed.packet.position, 0x1_0000_0000 + 1020);
    assert_eq!(resumed.packet.unkey_serial, 1);
    assert_eq!(resumed.packet.receipt.instant, later);
    assert_eq!(resumed.frames.get(), 160);

    playout.unkey();
    ingest(&mut playout, 1040, 2, later);
    assert_eq!(
        playout.poll(later, &mut [0.0; 160]).unwrap(),
        IaxPeerEvent::Audio(160),
        "legacy queued ending media still drains"
    );
    assert!(playout.radio_rendered().is_none());
}

fn provider_decoder(
    backend: &str,
    id: crate::codec::providers::ProfileId,
) -> crate::codec::stream::Stream {
    use crate::codec::providers::{CodecCatalog, ProviderSelection};
    let directory =
        std::path::PathBuf::from(std::env::var_os("RPTADV_CODEC_DIR").unwrap_or_default());
    let catalog = CodecCatalog::load(&[ProviderSelection {
        path: directory.join(format!("librptadv_codec_{backend}.so.1")),
        profiles: vec![id],
    }])
    .unwrap();
    crate::codec::stream::Stream::open(&catalog, id).unwrap()
}

#[test]
fn extended_linear_sample_cursor_retains_packet_positions_across_a_lost_wrap_packet() {
    let fixture = Fixture::new();
    let origin = Instant::now();
    let jitter = unsafe { Jitter::new_at_rate(fixture.descriptor(), 12345, 123) }.unwrap();
    let mut playout = Playout::new_at_rate(jitter, origin, 12345);
    let stream = provider_decoder("pcm", crate::codec::providers::ProfileId::Pcm16);
    let pcm = [0; 246];
    for position in [u32::MAX - 122, 124, 0] {
        playout
            .put_received(
                MediaPosition::Linear(position),
                origin,
                &pcm,
                Some(&stream.decoder),
                None,
            )
            .unwrap();
    }
    let packets = fixture.puts();
    assert_eq!(packets[0].1, 123);
    assert_eq!(packets[1].0 - packets[0].0, 247);
    assert_eq!(packets[1].0 - packets[2].0, 124);
}

#[test]
fn playout_fractional_codec_timestamps_retain_every_source_sample() {
    let mut stream = provider_decoder("spandsp", crate::codec::providers::ProfileId::Lpc10);
    let fixture = Fixture::new();
    let origin = Instant::now();
    let mut playout = Playout::new_at_rate(
        unsafe { Jitter::new_at_rate(fixture.descriptor(), stream.rate, stream.loss_unit) }
            .unwrap(),
        origin,
        stream.rate,
    );
    for timestamp in [1000, 1022, 1045, 1067] {
        let mut packet = [0; 7];
        stream
            .encoder
            .encode(&[0.1; 180], &mut packet, false)
            .unwrap();
        playout
            .put_with_codec(timestamp, false, origin, &packet, Some(&stream.decoder))
            .unwrap();
    }
    let packets = fixture.puts();
    let first = packets[0].0;
    assert_eq!(
        packets
            .iter()
            .map(|packet| packet.0 - first)
            .collect::<Vec<_>>(),
        [0, 180, 360, 540]
    );
}

#[test]
fn playout_codec_requests_whole_natural_loss_units() {
    for (backend, id) in [
        ("ffmpeg", crate::codec::providers::ProfileId::G723),
        ("spandsp", crate::codec::providers::ProfileId::Lpc10),
        ("ilbc", crate::codec::providers::ProfileId::Ilbc),
    ] {
        let mut stream = provider_decoder(backend, id);
        let fixture = Fixture::new();
        let mut playout = Playout::new_at_rate(
            unsafe { Jitter::new_at_rate(fixture.descriptor(), stream.rate, stream.loss_unit) }
                .unwrap(),
            Instant::now(),
            stream.rate,
        );
        assert_eq!(
            playout
                .poll_with_codec(Instant::now(), &mut [0.0; 960], Some(&mut stream.decoder))
                .unwrap(),
            IaxPeerEvent::None
        );
    }
}

#[test]
fn playout_codec_native_plc_precedes_ring_fallback_and_never_double_conceals() {
    let mut stream = provider_decoder("speex", crate::codec::providers::ProfileId::Speex);
    let mut encoded = [0; 1024];
    let result = stream
        .encoder
        .encode(&[0.1; 160], &mut encoded, false)
        .unwrap();
    let payload = &encoded[..result.encoded_bytes];
    let fixture = Fixture::new();
    let origin = Instant::now();
    let timestamp = (0x1_0000_0000 + 1000) * 8;
    fixture.packet(60_000_000, timestamp, payload, 0);
    fixture.last_packet_span(160);
    fixture.gap(80_000_000, timestamp + 160, 160, false);
    fixture.gap(100_000_000, timestamp + 320, 160, true);
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    playout
        .put_with_codec(1000, false, origin, payload, Some(&stream.decoder))
        .unwrap();
    playout
        .put_with_codec(1040, false, origin, payload, Some(&stream.decoder))
        .unwrap();
    assert_eq!(fixture.puts()[0].1, 160);
    let mut pcm = [0.75; 160];
    for millis in [60, 80] {
        assert_eq!(
            playout
                .poll_with_codec(
                    origin + Duration::from_millis(millis),
                    &mut pcm,
                    Some(&mut stream.decoder)
                )
                .unwrap(),
            IaxPeerEvent::Audio(160)
        );
        assert_ne!(pcm, [0.75; 160]);
        pcm.fill(0.75);
    }
    assert_eq!(
        playout
            .poll_with_codec(
                origin + Duration::from_millis(100),
                &mut pcm,
                Some(&mut stream.decoder)
            )
            .unwrap(),
        IaxPeerEvent::Gap(160)
    );
    assert_eq!(pcm, [0.75; 160]);
}

#[test]
fn playout_compressed_overlap_is_trimmed_only_after_whole_decode() {
    let mut stream = provider_decoder("gsm", crate::codec::providers::ProfileId::GsmFr);
    let mut encoded = [0; 33];
    stream
        .encoder
        .encode(&[0.1; 160], &mut encoded, false)
        .unwrap();
    let mut reference = provider_decoder("gsm", crate::codec::providers::ProfileId::GsmFr);
    let mut expected = [0.0; 160];
    reference.decoder.decode(&encoded, &mut expected).unwrap();
    let fixture = Fixture::new();
    fixture.packet(0, 8000, &encoded, -80);
    fixture.last_packet_span(160);
    let origin = Instant::now();
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    let mut pcm = [0.0; 160];
    assert_eq!(
        playout
            .poll_with_codec(origin, &mut pcm, Some(&mut stream.decoder))
            .unwrap(),
        IaxPeerEvent::Audio(80)
    );
    assert_eq!(pcm[..80], expected[80..]);
}

#[test]
fn playout_source_clock_and_native_gap_retry_preserve_the_prefix() {
    let mut stream = provider_decoder("opus", crate::codec::providers::ProfileId::Opus);
    let mut encoded = [0; 4000];
    let result = stream
        .encoder
        .encode(&[0.1; 960], &mut encoded, false)
        .unwrap();
    let payload = &encoded[..result.encoded_bytes];
    let fixture = Fixture::new();
    let origin = Instant::now();
    let timestamp = (0x1_0000_0000 + 1000) * 48;
    fixture.packet(0, timestamp, payload, 960);
    fixture.last_packet_span(960);
    let mut playout = Playout::new_at_rate(
        unsafe { Jitter::new_at_rate(fixture.descriptor(), 48000, 480) }.unwrap(),
        origin,
        48000,
    );
    playout
        .put_with_codec(1000, false, origin, payload, Some(&stream.decoder))
        .unwrap();
    assert_eq!((fixture.puts()[0].0, fixture.puts()[0].1), (timestamp, 960));
    assert!(matches!(
        playout.poll_with_codec(origin, &mut [0.75; 959], Some(&mut stream.decoder)),
        Err(DialError::Provider(_))
    ));
    assert!(fixture.advances().is_empty());
    let mut pcm = [0.75; 960];
    assert_eq!(
        playout
            .poll_with_codec(origin, &mut pcm, Some(&mut stream.decoder))
            .unwrap(),
        IaxPeerEvent::Audio(960)
    );
    assert!(fixture.advances().is_empty());
    assert_eq!(
        playout
            .poll_with_codec(origin, &mut pcm, Some(&mut stream.decoder))
            .unwrap(),
        IaxPeerEvent::Audio(960)
    );
    assert_eq!(fixture.advances().len(), 1);
}

#[test]
fn playout_aggregated_packet_decodes_once_and_releases_bounded_pcm_chunks() {
    let mut stream = provider_decoder("gsm", crate::codec::providers::ProfileId::GsmFr);
    let mut packet = Vec::new();
    let mut unit = [0; 33];
    for _ in 0..30 {
        stream
            .encoder
            .encode(&[0.1; 160], &mut unit, false)
            .unwrap();
        packet.extend_from_slice(&unit);
    }
    let mut reference = provider_decoder("gsm", crate::codec::providers::ProfileId::GsmFr);
    let mut expected = vec![0.0; 4800];
    reference.decoder.decode(&packet, &mut expected).unwrap();
    let fixture = Fixture::new();
    fixture.packet(0, 8000, &packet, 0);
    fixture.last_packet_span(4800);
    let origin = Instant::now();
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    let mut pcm = [0.0; 160];
    assert!(matches!(
        playout.poll_with_codec(origin, &mut [], Some(&mut stream.decoder)),
        Err(DialError::Decode(_))
    ));
    assert!(fixture.advances().is_empty());
    for part in expected.chunks_exact(160) {
        assert_eq!(
            playout
                .poll_with_codec(origin, &mut pcm, Some(&mut stream.decoder))
                .unwrap(),
            IaxPeerEvent::Audio(160)
        );
        assert_eq!(pcm, part);
    }
    assert_eq!(fixture.advances().len(), 1);
    assert!(!playout.blocks_transport());
}

#[test]
fn playout_malformed_media_uses_native_recovery_without_ending_the_call() {
    let mut stream = provider_decoder("opus", crate::codec::providers::ProfileId::Opus);
    let fixture = Fixture::new();
    fixture.packet(0, 48000, &[0x02, 0xff], 0);
    fixture.last_packet_span(960);
    let origin = Instant::now();
    let mut playout = Playout::new_at_rate(
        unsafe { Jitter::new_at_rate(fixture.descriptor(), 48000, 960) }.unwrap(),
        origin,
        48000,
    );
    let mut pcm = [0.75; 960];
    assert_eq!(
        playout
            .poll_with_codec(origin, &mut pcm, Some(&mut stream.decoder))
            .unwrap(),
        IaxPeerEvent::Audio(960)
    );
    assert_ne!(pcm, [0.75; 960]);
    assert_eq!(fixture.advances().len(), 1);
    assert!(!playout.blocks_transport());
}

#[test]
fn playout_invalid_framing_cannot_reactivate_or_advance_the_source_clock() {
    let stream = provider_decoder("gsm", crate::codec::providers::ProfileId::GsmFr);
    let fixture = Fixture::new();
    let origin = Instant::now();
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    playout.unkey();
    assert_eq!(
        playout.poll(origin, &mut []).unwrap(),
        IaxPeerEvent::RadioUnkey
    );
    playout
        .put_with_codec(u32::MAX, false, origin, &[0], Some(&stream.decoder))
        .unwrap();
    assert!(!playout.active);
    assert_eq!(playout.highest_ms, None);
    assert!(fixture.puts().is_empty());
}

#[test]
fn playout_codec_without_native_plc_returns_only_the_ordered_ring_gap() {
    let mut stream = provider_decoder("gsm", crate::codec::providers::ProfileId::GsmFr);
    let fixture = Fixture::new();
    let origin = Instant::now();
    fixture.gap(0, 8000, 160, false);
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    let mut pcm = [0.75; 160];
    assert_eq!(
        playout
            .poll_with_codec(origin, &mut pcm, Some(&mut stream.decoder))
            .unwrap(),
        IaxPeerEvent::Gap(160)
    );
    assert_eq!(pcm, [0.75; 160]);
    assert_eq!(fixture.advances().len(), 1);
    assert!(!playout.blocks_transport());
}

#[test]
fn key_does_not_discard_voice_that_arrived_ahead_of_its_control_sequence() {
    let fixture = Fixture::new();
    let origin = Instant::now();
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    playout.put(1020, false, origin, &[0x80; 160]).unwrap();
    fixture.packet(60_000_000, (0x1_0000_0000 + 1020) * 8, &[0x80; 160], 0);
    assert!(playout.key(1000).unwrap());
    assert_eq!(
        playout
            .poll(origin + Duration::from_millis(60), &mut [0.0; 160])
            .unwrap(),
        IaxPeerEvent::Audio(160)
    );
}

#[test]
fn packet_is_decoded_only_when_due_and_keeps_original_receive_time() {
    let fixture = Fixture::new();
    fixture.packet(60_000_000, (0x1_0000_0000 + 1000) * 8, &[0x80, 0x00], 0);
    let origin = Instant::now();
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    playout
        .put(
            1000,
            false,
            origin + Duration::from_millis(3),
            &[0x80, 0x00],
        )
        .unwrap();
    let mut pcm = [9.0; 160];
    assert_eq!(
        playout
            .poll(origin + Duration::from_millis(59), &mut pcm)
            .unwrap(),
        IaxPeerEvent::None
    );
    assert_eq!(pcm, [9.0; 160]);
    assert_eq!(
        playout.deadline(origin),
        Some(origin + Duration::from_millis(60))
    );
    assert_eq!(
        playout
            .poll(origin + Duration::from_millis(60), &mut pcm)
            .unwrap(),
        IaxPeerEvent::Audio(2)
    );
    assert_eq!(&pcm[..2], &[32124.0 / 32768.0, -32124.0 / 32768.0]);
    assert_eq!(
        playout.deadline(origin),
        Some(origin + Duration::from_millis(120))
    );
    assert_eq!(
        fixture.puts(),
        vec![((0x1_0000_0000 + 1000) * 8, 2, 3_000_000, vec![0x80, 0x00])]
    );
    assert_eq!(fixture.advances(), vec![(60_000_000, 0)]);
}

#[test]
fn missing_and_insertion_keep_gap_position_and_never_write_silence_into_pcm() {
    for insertion in [false, true] {
        let fixture = Fixture::new();
        fixture.packet(60_000_000, 8000, &[0x80; 160], 0);
        fixture.gap(80_000_000, 8160, 160, insertion);
        fixture.packet(
            100_000_000,
            if insertion { 8160 } else { 8320 },
            &[0x00; 160],
            0,
        );
        let origin = Instant::now();
        let mut playout = Playout::new(
            unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
            origin,
        );
        let mut pcm = [9.0; 160];
        assert_eq!(
            playout
                .poll(origin + Duration::from_millis(60), &mut pcm)
                .unwrap(),
            IaxPeerEvent::Audio(160)
        );
        assert!(pcm.iter().all(|sample| *sample > 0.9));
        assert_eq!(
            playout
                .poll(origin + Duration::from_millis(80), &mut pcm)
                .unwrap(),
            IaxPeerEvent::Gap(160)
        );
        assert!(pcm.iter().all(|sample| *sample > 0.9));
        assert_eq!(
            playout
                .poll(origin + Duration::from_millis(100), &mut pcm)
                .unwrap(),
            IaxPeerEvent::Audio(160)
        );
        assert!(pcm.iter().all(|sample| *sample < -0.9));
        assert_eq!(fixture.advances().len(), 3);
    }
}

#[test]
fn signed_partial_offsets_deliver_prefix_gap_before_audio_and_skip_overlap() {
    let fixture = Fixture::new();
    fixture.packet(60_000_000, 8000, &[0x80, 0x00], 40);
    fixture.packet(80_000_000, 8001, &[0x80, 0x00], -1);
    let origin = Instant::now();
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    let mut pcm = [9.0; 160];
    let now = origin + Duration::from_millis(60);
    assert_eq!(playout.poll(now, &mut pcm).unwrap(), IaxPeerEvent::Gap(40));
    assert_eq!(playout.deadline(now), Some(now));
    assert_eq!(pcm, [9.0; 160]);
    assert!(fixture.advances().is_empty());
    assert_eq!(playout.poll(now, &mut pcm).unwrap(), IaxPeerEvent::Audio(2));
    assert_eq!(
        playout
            .poll(origin + Duration::from_millis(80), &mut pcm)
            .unwrap(),
        IaxPeerEvent::Audio(1)
    );
    assert_eq!(pcm[0], -32124.0 / 32768.0);
    assert_eq!(fixture.advances().len(), 2);
}

#[test]
fn egress_unkey_deadline_drains_accepted_tail_before_releasing_control() {
    for with_tail in [false, true] {
        let fixture = Fixture::new();
        let origin = Instant::now();
        let mut playout = Playout::new(
            unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
            origin,
        );
        if with_tail {
            playout.put(1000, false, origin, &[0x80; 160]).unwrap();
            fixture.packet(60_000_000, (0x1_0000_0000 + 1000) * 8, &[0x80; 160], 0);
            assert_eq!(
                playout.poll(origin, &mut [0.0; 160]).unwrap(),
                IaxPeerEvent::None
            );
        }
        playout.unkey();
        let due = origin + Duration::from_millis(60);
        if with_tail {
            assert_eq!(playout.deadline(origin), Some(due));
            assert_eq!(
                playout.poll(due, &mut [0.0; 160]).unwrap(),
                IaxPeerEvent::Audio(160)
            );
        }
        assert_eq!(playout.deadline(due), Some(due));
        assert_eq!(
            playout.poll(due, &mut []).unwrap(),
            IaxPeerEvent::RadioUnkey
        );
        assert_eq!(playout.deadline(due), None);
    }
}

#[test]
fn full_and_mini_timestamps_unwrap_without_reversing_reference_on_reordering() {
    let fixture = Fixture::new();
    let origin = Instant::now();
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    for (timestamp, mini) in [
        (0xffff_fff0, false),
        (4, true),
        (16, false),
        (0xfff8, true),
        (20, true),
    ] {
        playout.put(timestamp, mini, origin, &[0xff; 160]).unwrap();
    }
    assert_eq!(
        fixture.puts().iter().map(|put| put.0).collect::<Vec<_>>(),
        [
            0x1_ffff_fff0 * 8,
            0x2_0000_0004 * 8,
            0x2_0000_0010 * 8,
            0x1_ffff_fff8 * 8,
            0x2_0000_0014 * 8
        ]
    );
}

#[test]
fn unkey_drains_valid_tail_before_a_deferred_next_key_and_cannot_leak_old_audio() {
    let fixture = Fixture::new();
    let origin = Instant::now();
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    let first = (0x1_0000_0000 + 1000) * 8;
    fixture.packet(60_000_000, first, &[0x80; 160], 0);
    fixture.packet(80_000_000, first + 160, &[0x00; 160], 0);
    playout.put(1000, false, origin, &[0x80; 160]).unwrap();
    playout
        .put(1020, true, origin + Duration::from_millis(20), &[0x00; 160])
        .unwrap();
    playout.unkey();
    assert!(!playout.key(1040).unwrap());
    assert!(playout.blocks_transport());
    let mut pcm = [0.0; 160];
    assert_eq!(
        playout
            .poll(origin + Duration::from_millis(60), &mut pcm)
            .unwrap(),
        IaxPeerEvent::Audio(160)
    );
    assert_eq!(
        playout
            .poll(origin + Duration::from_millis(79), &mut pcm)
            .unwrap(),
        IaxPeerEvent::None
    );
    assert_eq!(
        playout
            .poll(origin + Duration::from_millis(80), &mut pcm)
            .unwrap(),
        IaxPeerEvent::Audio(160)
    );
    assert_eq!(
        playout
            .poll(origin + Duration::from_millis(80), &mut pcm)
            .unwrap(),
        IaxPeerEvent::RadioUnkey
    );
    assert_eq!(
        playout
            .poll(origin + Duration::from_millis(80), &mut pcm)
            .unwrap(),
        IaxPeerEvent::RadioKey
    );
    assert_eq!(
        playout
            .poll(origin + Duration::from_millis(200), &mut pcm)
            .unwrap(),
        IaxPeerEvent::None
    );
    assert!(!playout.blocks_transport());
}

#[test]
fn short_pcm_output_preserves_the_fetched_packet_until_retry() {
    let fixture = Fixture::new();
    fixture.packet(60_000_000, 8000, &[0x80, 0x00], 0);
    let origin = Instant::now();
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    let now = origin + Duration::from_millis(60);
    assert!(matches!(
        playout.poll(now, &mut [9.0]),
        Err(DialError::Decode(_))
    ));
    assert!(fixture.advances().is_empty());
    assert!(playout.blocks_transport());
    assert_eq!(
        playout.poll(now, &mut [0.0; 2]).unwrap(),
        IaxPeerEvent::Audio(2)
    );
    assert_eq!(fixture.advances(), [(60_000_000, 0)]);
}

#[test]
fn empty_unkey_releases_without_manufacturing_gap() {
    let fixture = Fixture::new();
    let origin = Instant::now();
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    playout.unkey();
    assert_eq!(
        playout.poll(origin, &mut []).unwrap(),
        IaxPeerEvent::RadioUnkey
    );
    assert_eq!(
        playout
            .poll(origin + Duration::from_secs(1), &mut [])
            .unwrap(),
        IaxPeerEvent::None
    );
}

#[test]
fn voice_after_unkey_resumes_without_requiring_another_radio_key() {
    for (mini, delayed_key) in [(false, false), (false, true), (true, false), (true, true)] {
        let fixture = Fixture::new();
        let origin = Instant::now();
        let mut playout = Playout::new(
            unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
            origin,
        );
        playout.unkey();
        assert_eq!(
            playout.poll(origin, &mut []).unwrap(),
            IaxPeerEvent::RadioUnkey
        );
        // ASL media can continue after UNKEY without another explicit KEY.
        playout.put(1000, mini, origin, &[0x80; 160]).unwrap();
        assert_eq!(fixture.puts().len(), 1);
        fixture.packet(60_000_000, (0x1_0000_0000 + 1000) * 8, &[0x80; 160], 0);
        if delayed_key {
            assert!(playout.key(1000).unwrap());
        }
        let mut pcm = [0.0; 160];
        assert_eq!(
            playout
                .poll(origin + Duration::from_millis(60), &mut pcm)
                .unwrap(),
            IaxPeerEvent::Audio(160)
        );
        assert!(pcm.iter().all(|sample| *sample == 32124.0 / 32768.0));
    }
}

#[test]
fn pcm_only_quiet_tail_stops_missing_and_restarts_with_a_fresh_arrival_epoch() {
    let fixture = Fixture::new();
    let origin = Instant::now();
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    let first = (0x1_0000_0000 + 1000) * 8;
    playout.put(1000, false, origin, &[0x80; 160]).unwrap();
    fixture.packet(60_000_000, first, &[0x80; 160], 0);
    fixture.gap(80_000_000, first + 160, 80, false);
    let mut pcm = [0.0; 160];
    assert_eq!(
        playout
            .poll(origin + Duration::from_millis(60), &mut pcm)
            .unwrap(),
        IaxPeerEvent::Audio(160)
    );
    for milliseconds in [80, 120, 1000] {
        assert_eq!(
            playout
                .poll(origin + Duration::from_millis(milliseconds), &mut pcm)
                .unwrap(),
            IaxPeerEvent::None
        );
    }
    playout
        .put(
            3000,
            false,
            origin + Duration::from_millis(2000),
            &[0x00; 160],
        )
        .unwrap();
    fixture.packet(2_060_000_000, first + 16000, &[0x00; 160], 0);
    assert_eq!(
        playout
            .poll(origin + Duration::from_millis(2059), &mut pcm)
            .unwrap(),
        IaxPeerEvent::None
    );
    assert_eq!(
        playout
            .poll(origin + Duration::from_millis(2060), &mut pcm)
            .unwrap(),
        IaxPeerEvent::Audio(160)
    );
    assert_eq!(fixture.advances().len(), 2);
}

#[test]
fn captured_arrival_before_quiet_deadline_preserves_tail_despite_late_handler() {
    let fixture = Fixture::new();
    let origin = Instant::now();
    let first = (0x1_0000_0000 + 1000) * 8;
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    playout.put(1000, false, origin, &[0x80; 160]).unwrap();
    fixture.packet(60_000_000, first, &[0x80; 160], 0);
    let mut pcm = [0.0; 160];
    playout
        .poll(origin + Duration::from_millis(60), &mut pcm)
        .unwrap();
    fixture.packet(80_000_000, first + 160, &[0x00; 160], 0);
    playout
        .put(
            1020,
            true,
            origin + Duration::from_millis(100),
            &[0x00; 160],
        )
        .unwrap();
    assert_eq!(
        playout
            .poll(origin + Duration::from_millis(500), &mut pcm)
            .unwrap(),
        IaxPeerEvent::Audio(160)
    );
    assert_eq!(fixture.advances().len(), 2);
}

#[test]
fn accepted_future_tail_prevents_quiet_reset_before_its_deadline() {
    let fixture = Fixture::new();
    let origin = Instant::now();
    let first = (0x1_0000_0000 + 1000) * 8;
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    for timestamp in [1000, 1020] {
        playout.put(timestamp, false, origin, &[0x80; 160]).unwrap();
    }
    fixture.packet(60_000_000, first, &[0x80; 160], 0);
    fixture.packet(500_000_000, first + 160, &[0x00; 160], 0);
    let mut pcm = [0.0; 160];
    playout
        .poll(origin + Duration::from_millis(60), &mut pcm)
        .unwrap();
    assert_eq!(
        playout
            .poll(origin + Duration::from_millis(200), &mut pcm)
            .unwrap(),
        IaxPeerEvent::None
    );
    assert_eq!(
        playout
            .poll(origin + Duration::from_millis(500), &mut pcm)
            .unwrap(),
        IaxPeerEvent::Audio(160)
    );
}

#[test]
fn resumed_packet_after_true_quiet_expiry_resets_before_admission_without_a_timer_poll() {
    let fixture = Fixture::new();
    let origin = Instant::now();
    let first = (0x1_0000_0000 + 1000) * 8;
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    playout.put(1000, false, origin, &[0x80; 160]).unwrap();
    fixture.packet(60_000_000, first, &[0x80; 160], 0);
    let mut pcm = [0.0; 160];
    playout
        .poll(origin + Duration::from_millis(60), &mut pcm)
        .unwrap();
    fixture.gap(80_000_000, first + 160, 80, false);
    playout
        .put(
            3000,
            false,
            origin + Duration::from_millis(2000),
            &[0x00; 160],
        )
        .unwrap();
    fixture.packet(2_060_000_000, first + 16000, &[0x00; 160], 0);
    assert_eq!(
        playout
            .poll(origin + Duration::from_millis(2060), &mut pcm)
            .unwrap(),
        IaxPeerEvent::Audio(160)
    );
}

#[test]
fn observations_preserve_cumulative_counters_across_burst_resets_not_old_gauges() {
    let fixture = Fixture::new();
    let origin = Instant::now();
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    fixture.observation(Observation {
        queued_packets: 2,
        buffered_span: 320,
        duplicate_drops: 1,
        late_drops: 2,
        full_drops: 3,
        missing_span: 4,
        insertion_span: 5,
        skipped_span: 6,
        limit_resets: 7,
        overload_drops: 8,
        overload_span: 9,
        ..Observation::default()
    });
    playout.unkey();
    assert_eq!(
        playout.poll(origin, &mut []).unwrap(),
        IaxPeerEvent::RadioUnkey
    );
    fixture.observation(Observation {
        duplicate_drops: 10,
        ..Observation::default()
    });
    for _ in 0..2 {
        let observation = playout.observe().unwrap();
        assert_eq!(
            (observation.queued_packets, observation.buffered_span),
            (0, 0)
        );
        assert_eq!(
            [
                observation.duplicate_drops,
                observation.late_drops,
                observation.full_drops,
                observation.missing_span,
                observation.insertion_span,
                observation.skipped_span,
                observation.limit_resets,
                observation.overload_drops,
                observation.overload_span
            ],
            [11, 2, 3, 4, 5, 6, 7, 8, 9]
        );
    }
}

#[test]
fn rejected_late_tail_cannot_extend_unkey_drainage() {
    for admission in [1, 2, 3] {
        let fixture = Fixture::new();
        let origin = Instant::now();
        let first = (0x1_0000_0000 + 1000) * 8;
        let mut playout = Playout::new(
            unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
            origin,
        );
        playout.put(1000, false, origin, &[0x80; 160]).unwrap();
        fixture.packet(60_000_000, first, &[0x80; 160], 0);
        let now = origin + Duration::from_millis(60);
        assert_eq!(
            playout.poll(now, &mut [0.0; 160]).unwrap(),
            IaxPeerEvent::Audio(160)
        );
        playout.unkey();
        fixture.admission(admission);
        playout.put(1020, false, now, &[0x00; 160]).unwrap();
        assert_eq!(
            playout.poll(now, &mut []).unwrap(),
            IaxPeerEvent::RadioUnkey
        );
        assert_eq!(fixture.advances(), [(60_000_000, 0)]);
    }
}

#[test]
fn overload_empty_timeline_completes_unkey_without_a_fabricated_gap() {
    let fixture = Fixture::new();
    let origin = Instant::now();
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    playout.put(1000, false, origin, &[0x80; 160]).unwrap();
    fixture.observation(Observation {
        limit_resets: 1,
        overload_drops: 1,
        overload_span: 160,
        ..Observation::default()
    });
    playout.unkey();
    assert_eq!(
        playout.poll(origin, &mut []).unwrap(),
        IaxPeerEvent::RadioUnkey
    );
    assert!(fixture.advances().is_empty());
    assert_eq!(playout.observe().unwrap().overload_span, 160);
}

#[test]
fn packet_span_must_match_the_ulaw_payload_before_decode() {
    let fixture = Fixture::new();
    let origin = Instant::now();
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    fixture.packet(0, 8000, &[0x80; 160], 0);
    fixture.last_packet_span(80);
    let mut pcm = [9.0; 160];
    assert!(matches!(
        playout.poll(origin, &mut pcm),
        Err(DialError::Jitter)
    ));
    assert_eq!(pcm, [9.0; 160]);
    assert!(fixture.advances().is_empty());
}

#[test]
fn unkey_keeps_missing_media_before_tail_but_never_emits_gaps_past_it() {
    for insertion in [false, true] {
        let fixture = Fixture::new();
        let origin = Instant::now();
        let first = (0x1_0000_0000 + 1000) * 8;
        let mut playout = Playout::new(
            unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
            origin,
        );
        playout.put(1000, false, origin, &[0x80; 160]).unwrap();
        fixture.gap(0, first, 80, insertion);
        fixture.gap(0, first + 160, 80, insertion);
        playout.unkey();
        let mut pcm = [9.0; 160];
        assert_eq!(
            playout.poll(origin, &mut pcm).unwrap(),
            IaxPeerEvent::Gap(80)
        );
        assert_eq!(
            playout.poll(origin, &mut pcm).unwrap(),
            IaxPeerEvent::RadioUnkey
        );
        assert_eq!(pcm, [9.0; 160]);
        assert_eq!(fixture.advances(), [(0, 0)]);
    }
}

#[test]
fn private_profile_checks_real_pending_and_decoded_generic_media() {
    let fixture = Fixture::new();
    let origin = Instant::now();
    let mut playout = Playout::new(
        unsafe { Jitter::new(fixture.descriptor()) }.unwrap(),
        origin,
    );
    assert!(playout.private_profile_ready(false));
    fixture.observation(Observation {
        queued_packets: 1,
        ..Observation::default()
    });
    assert!(!playout.private_profile_ready(false));
    assert!(playout.private_profile_ready(true));
    fixture.observation(Observation::default());

    let mut codec = provider_decoder("g711", crate::codec::providers::ProfileId::G711Mu);
    let payload = [0x80; 320];
    playout
        .put_with_codec(20, false, origin, &payload, Some(&codec.decoder))
        .unwrap();
    fixture.packet(0, (0x1_0000_0000 + 20) * 8, &payload, 0);
    assert!(matches!(
        playout.poll_with_codec(origin, &mut [], Some(&mut codec.decoder)),
        Err(DialError::Decode(_))
    ));
    assert!(
        !playout.private_profile_ready(true),
        "pending encoded packet is oversized"
    );
    assert_eq!(
        playout
            .poll_with_codec(origin, &mut [0.0; 40], Some(&mut codec.decoder))
            .unwrap(),
        IaxPeerEvent::Audio(40)
    );
    assert_eq!(
        playout
            .poll_with_codec(origin, &mut [0.0; 280], Some(&mut codec.decoder))
            .unwrap(),
        IaxPeerEvent::Audio(280)
    );
    assert!(playout.pending.is_none());
    assert_eq!(playout.decoded.capacity(), 320);
    assert!(
        !playout.private_profile_ready(true),
        "retained decoded allocation is oversized even after the packet drains"
    );
}
