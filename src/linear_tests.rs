use super::*;
use crate::{
    codec::providers::ProviderSelection, information_elements::parse_information_elements,
    source_time::Receipt,
};
use std::path::PathBuf;

fn codec_catalog(library: &str, profile: ProfileId) -> CodecCatalog {
    let directory = PathBuf::from(std::env::var_os("RPTADV_CODEC_DIR").unwrap_or_default());
    CodecCatalog::load(&[ProviderSelection {
        path: directory.join(library),
        profiles: vec![profile],
    }])
    .unwrap()
}

#[test]
fn the_extension_is_opt_in_and_preserves_the_order_of_valid_rates() {
    let rate = 12345u16.to_be_bytes();
    let legacy = [InformationElement {
        kind: SAMPLING_RATE_IE,
        data: &rate,
    }];
    assert_eq!(parse(&legacy, Exchange::Offer).unwrap(), None);
    assert!(parse_offer(&legacy).unwrap().is_empty());

    let mut offer = Vec::new();
    append(&mut offer, Exchange::Offer, 12345);
    append_alternates(&mut offer, &alternate_rates([48000, 1].into_iter()));
    let elements = parse_information_elements(&offer).unwrap();
    assert_eq!(parse_offer(&elements).unwrap(), [12345, 48000, 1]);
    assert!(parse(&elements, Exchange::Accept).is_err());

    let mut answer = Vec::new();
    append(&mut answer, Exchange::Accept, 48000);
    assert_eq!(
        parse(
            &parse_information_elements(&answer).unwrap(),
            Exchange::Accept
        )
        .unwrap(),
        Some(48000),
    );
    let before = answer.len();
    append_alternates(&mut answer, &alternate_rates(std::iter::empty()));
    assert_eq!(answer.len(), before);
}

#[test]
fn ambiguous_or_out_of_range_rate_advertisements_are_rejected() {
    let mut valid = Vec::new();
    append(&mut valid, Exchange::Offer, 12345);
    let mut duplicate_rate = valid.clone();
    duplicate_rate.extend_from_slice(&[SAMPLING_RATE_IE, 2, 0x10, 0x00]);
    let mut duplicate_offer = valid.clone();
    duplicate_offer.extend_from_slice(&valid);
    let mut wrong_length = valid[4..].to_vec();
    wrong_length.extend_from_slice(&[SAMPLING_RATE_IE, 1, 0]);
    for payload in [duplicate_rate, duplicate_offer, wrong_length] {
        assert!(parse_offer(&parse_information_elements(&payload).unwrap()).is_err());
    }
    for invalid in [0, 48001] {
        let mut payload = Vec::new();
        append(&mut payload, Exchange::Offer, invalid);
        assert!(parse_offer(&parse_information_elements(&payload).unwrap()).is_err());
    }
    for invalid in ["none", "+3800", "0", "48001", "12345", "48000,48000"] {
        let mut payload = valid.clone();
        append_alternates(&mut payload, &format!("{ALTERNATES}{invalid}"));
        assert!(parse_offer(&parse_information_elements(&payload).unwrap()).is_err());
    }
    let mut duplicate_alternates = valid.clone();
    append_alternates(
        &mut duplicate_alternates,
        &alternate_rates([48000].into_iter()),
    );
    append_alternates(
        &mut duplicate_alternates,
        &alternate_rates([24000].into_iter()),
    );
    assert!(parse_offer(&parse_information_elements(&duplicate_alternates).unwrap()).is_err());

    let mut malformed_utf8 = ALTERNATES.as_bytes().to_vec();
    malformed_utf8.push(0xff);
    let mut elements = parse_information_elements(&valid).unwrap();
    elements.push(InformationElement {
        kind: VARIABLE_IE,
        data: &malformed_utf8,
    });
    assert!(parse_offer(&elements).is_err());
}

#[test]
fn fractional_pcm_checks_frame_sizes_and_preserves_the_wire_cursor() {
    let catalog = codec_catalog("librptadv_codec_pcm.so.1", ProfileId::Pcm16);
    let (_, mut media) = Media::open(&catalog, 12345).unwrap();
    assert!(!media.bridged());
    assert!(media.valid_prepared_frames(123, 123));
    assert!(media.valid_prepared_frames(124, 124));
    assert!(!media.valid_prepared_frames(123, 124));
    assert!(!media.valid_prepared_frames(122, 122));

    let first = media.sample_start(100);
    assert_eq!(first, 1234);
    media.sent(100, first, 124);
    assert_eq!(media.sample_start(109), 1358);
    assert_eq!(media.sample_start(111), 1358);
    assert_eq!(media.sample_start(112), 1382);
    media.sent(u32::MAX - 9, u32::MAX - 100, 123);
    assert_eq!(media.sample_start(0), 22);
    media.reset().unwrap();
    media.reset_receive();
    assert_eq!(media.sample_start(0), 0);

    let mut packet = vec![0; 4 + 123 * 2];
    packet[..4].copy_from_slice(&u32::MAX.to_be_bytes());
    assert_eq!(media.split(&packet), Some((u32::MAX, &packet[4..])));
    assert!(media.split(&packet[..3]).is_none());
    assert!(media.split(&packet[..packet.len() - 1]).is_none());
    assert!(media.split(&packet[..packet.len() - 2]).is_none());
}

#[test]
fn low_rate_receive_keeps_capture_time_and_reports_bounded_gaps() {
    let catalog = codec_catalog("librptadv_codec_pcm.so.1", ProfileId::Pcm16);
    let (_, mut media) = Media::open(&catalog, 4000).unwrap();
    assert!(media.valid_prepared_frames(40, 80));
    assert!(!media.valid_prepared_frames(40, 79));
    assert!(media.pull_receive(&mut []).unwrap().is_none());

    let receipt = Receipt {
        instant: Instant::now(),
    };
    let radio = crate::playout::AcceptedOriginal {
        position: 12_345,
        receipt,
        unkey_serial: 7,
    };
    media.receive_audio(&[0.25, -0.25], Span::new(Some(receipt)), Some(radio));
    assert!(media.has_pending_receive());
    assert_eq!(media.pending_receipt(), Some(receipt.instant));
    assert!(matches!(
        media.pull_receive(&mut []),
        Err(DialError::InvalidOptions)
    ));
    let mut first = [0.0];
    let (event, time, observed) = media.pull_receive(&mut first).unwrap().unwrap();
    assert_eq!(observed, Some(radio));
    assert!(matches!(event, IaxPeerEvent::Audio(1)));
    assert_eq!(first, [0.25]);
    assert_eq!(time.receipt, Some(receipt));
    let mut rest = [0.0; 4];
    let (event, time, observed) = media.pull_receive(&mut rest).unwrap().unwrap();
    assert_eq!(observed, Some(radio));
    assert!(matches!(event, IaxPeerEvent::Audio(3)));
    assert_eq!(&rest[..3], &[0.25, -0.25, -0.25]);
    assert_eq!(time.receipt, Some(receipt));
    assert!(!media.has_pending_receive());

    media.receive_gap(90);
    assert!(media.has_pending_receive());
    for count in [160, 20] {
        let (event, time, observed) = media.pull_receive(&mut []).unwrap().unwrap();
        assert!(observed.is_none());
        assert!(matches!(event, IaxPeerEvent::Gap(frames) if frames == count));
        assert!(time.receipt.is_none());
    }
    assert!(media.pull_receive(&mut []).unwrap().is_none());
    media.receive_audio(&[1.0], Span::new(Some(receipt)), Some(radio));
    media.reset_receive();
    assert!(media.pending_receipt().is_none());
    assert!(media.pull_receive(&mut []).unwrap().is_none());
}

#[test]
fn a_low_rate_flush_preserves_buffered_samples_on_an_output_retry() {
    let catalog = codec_catalog("librptadv_codec_pcm.so.1", ProfileId::Pcm16);
    let (mut stream, mut media) = Media::open(&catalog, 4000).unwrap();
    let mut encoded = [0; 80];
    let queued = media
        .encode(
            &mut stream.encoder,
            &[f32::NAN, f32::NAN, 0.25, 0.25],
            &mut encoded,
            false,
        )
        .unwrap();
    assert!(matches!(queued.status, Status::NeedInput));
    assert_eq!((queued.consumed_frames, queued.encoded_bytes), (4, 0));
    let error = media
        .encode(&mut stream.encoder, &[], &mut encoded[..79], true)
        .unwrap_err();
    assert!(matches!(error.status, Status::OutputFull));
    assert_eq!(error.required_capacity, 80);
    let flushed = media
        .encode(&mut stream.encoder, &[], &mut encoded, true)
        .unwrap();
    assert_eq!((flushed.source_start_frames, flushed.source_frames), (0, 4));
    assert_eq!((flushed.encoded_bytes, flushed.packet_frames), (80, 80));
    assert_eq!(&encoded[..2], &[0, 0]);
    assert_ne!(&encoded[2..4], &[0, 0]);
    assert!(encoded[4..].iter().all(|&byte| byte == 0));
    let drained = media
        .encode(&mut stream.encoder, &[], &mut encoded, true)
        .unwrap();
    assert!(matches!(drained.status, Status::Complete));
    assert_eq!((drained.source_start_frames, drained.encoded_bytes), (4, 0));
    media
        .encode(&mut stream.encoder, &[1.0, 1.0], &mut encoded, false)
        .unwrap();
    media.reset().unwrap();
    let reset = media
        .encode(&mut stream.encoder, &[0.0; 80], &mut encoded, false)
        .unwrap();
    assert_eq!((reset.source_start_frames, reset.source_frames), (0, 80));
    assert!(encoded.iter().all(|&byte| byte == 0));
}
