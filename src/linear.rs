//! Explicit extended signed-linear negotiation over registered IAX elements.

use crate::{
    client::{DialError, IaxPeerEvent},
    codec::{
        providers::{CodecCatalog, EncodeResult, Encoder, Error, ProfileId, Status},
        stream::Stream,
    },
    information_elements::InformationElement,
    playout::AcceptedOriginal,
    source_time::Span,
};
use std::time::Instant;

#[path = "linear_bridge.rs"]
mod bridge;
use bridge::{HOST_RATE, Receive, Transmit};

#[cfg(test)]
#[path = "linear_tests.rs"]
mod tests;

const SAMPLING_RATE_IE: u8 = 41;
const VARIABLE_IE: u8 = 52;
const NAMESPACE: &[u8] = b"RPTADV_SLIN_V1=";
const ALTERNATES: &str = "RPTADV_SLIN_RATES_V1=";
const OFFER: &[u8] = b"RPTADV_SLIN_V1=offer";
const ACCEPT: &[u8] = b"RPTADV_SLIN_V1=accept";
pub(crate) const FORMAT: u64 = 1 << 15;
pub(crate) const MAX_MEDIA_BYTES: usize = 4 + 480 * 2;

pub(crate) const fn packet_interval_ms(rate: u32) -> u32 {
    let minimum = 1000u32.div_ceil(rate);
    if minimum > 10 { minimum } else { 10 }
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum Exchange {
    Offer,
    Accept,
}

impl Exchange {
    fn variable(self) -> &'static [u8] {
        match self {
            Self::Offer => OFFER,
            Self::Accept => ACCEPT,
        }
    }
}

pub(crate) fn append(payload: &mut Vec<u8>, exchange: Exchange, rate: u16) {
    payload.extend_from_slice(&[SAMPLING_RATE_IE, 2]);
    payload.extend_from_slice(&rate.to_be_bytes());
    let variable = exchange.variable();
    payload.extend_from_slice(&[VARIABLE_IE, variable.len() as u8]);
    payload.extend_from_slice(variable);
}

pub(crate) fn alternate_rates(rates: impl Iterator<Item = u32>) -> String {
    use std::fmt::Write;
    let mut body = ALTERNATES.to_owned();
    for rate in rates {
        if body.len() != ALTERNATES.len() {
            body.push(',');
        }
        write!(&mut body, "{rate}").expect("writing a String does not fail");
    }
    body
}

pub(crate) fn append_alternates(payload: &mut Vec<u8>, alternatives: &str) {
    if alternatives.len() > ALTERNATES.len() {
        payload.extend_from_slice(&[VARIABLE_IE, alternatives.len() as u8]);
        payload.extend_from_slice(alternatives.as_bytes());
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct InvalidRate;

pub(crate) fn parse_offer(elements: &[InformationElement<'_>]) -> Result<Vec<u16>, InvalidRate> {
    let Some(primary) = parse(elements, Exchange::Offer)? else {
        return Ok(Vec::new());
    };
    let mut rates = vec![primary];
    let mut alternatives = elements.iter().filter_map(|ie| {
        (ie.kind == VARIABLE_IE)
            .then(|| ie.data.strip_prefix(ALTERNATES.as_bytes()))
            .flatten()
    });
    if let Some(body) = alternatives.next() {
        if alternatives.next().is_some() {
            return Err(InvalidRate);
        }
        let values = std::str::from_utf8(body).map_err(|_| InvalidRate)?;
        for value in values.split(',') {
            let rate: u16 = value.parse().map_err(|_| InvalidRate)?;
            if !value.bytes().all(|byte| byte.is_ascii_digit())
                || !(1..=48000).contains(&rate)
                || rates.contains(&rate)
            {
                return Err(InvalidRate);
            }
            rates.push(rate);
        }
    }
    Ok(rates)
}

pub(crate) fn parse(
    elements: &[InformationElement<'_>],
    exchange: Exchange,
) -> Result<Option<u16>, InvalidRate> {
    let mut markers = elements
        .iter()
        .filter(|ie| ie.kind == VARIABLE_IE && ie.data.starts_with(NAMESPACE));
    let Some(marker) = markers.next() else {
        return Ok(None);
    };
    if marker.data != exchange.variable() || markers.next().is_some() {
        return Err(InvalidRate);
    }
    let mut rates = elements.iter().filter(|ie| ie.kind == SAMPLING_RATE_IE);
    let Some([high, low]) = rates.next().map(|ie| ie.data) else {
        return Err(InvalidRate);
    };
    let rate = u16::from_be_bytes([*high, *low]);
    if !(1..=48000).contains(&rate) || rates.next().is_some() {
        return Err(InvalidRate);
    }
    Ok(Some(rate))
}

/// State separate from legacy codecs, sharing their existing linear conversion.
pub(crate) struct Media {
    rate: u32,
    alternate: Option<Encoder>,
    phase: u32,
    source_position: u64,
    sent: Option<(u32, u32)>,
    bridge: Option<Box<(Transmit, Receive)>>,
}

impl Media {
    pub(crate) fn open(catalog: &CodecCatalog, rate: u16) -> Result<(Stream, Self), Error> {
        let rate = u32::from(rate);
        let profile = catalog.profile(ProfileId::Pcm16).ok_or(Error {
            status: Status::Failed,
            required_capacity: 0,
            operation: "unselected linear PCM profile",
        })?;
        let mode = profile.modes[0].id;
        let cadence = rate * packet_interval_ms(rate);
        let lower = cadence / 1000;
        let upper = cadence.div_ceil(1000);
        let encoder = catalog.encoder(ProfileId::Pcm16, mode, lower, 960)?;
        let alternate = if upper != lower {
            Some(catalog.encoder(ProfileId::Pcm16, mode, upper, 960)?)
        } else {
            None
        };
        let decoder = catalog.decoder(ProfileId::Pcm16, mode, upper, 960)?;
        Ok((
            Stream {
                rate,
                packet_frames: upper,
                loss_unit: lower,
                encoder,
                decoder,
            },
            Self {
                rate,
                alternate,
                phase: 0,
                source_position: 0,
                sent: None,
                bridge: (rate < HOST_RATE).then(|| {
                    Box::new((
                        Transmit::new(rate, packet_interval_ms(rate)),
                        Receive::new(rate),
                    ))
                }),
            },
        ))
    }

    pub(crate) fn rate(&self) -> u32 {
        self.rate
    }

    pub(crate) fn bridged(&self) -> bool {
        self.bridge.is_some()
    }

    pub(crate) fn has_pending_receive(&self) -> bool {
        self.bridge.as_ref().is_some_and(|bridge| bridge.1.ready())
    }

    pub(crate) fn receive_audio(
        &mut self,
        decoded: &[f32],
        span: Span,
        radio: Option<AcceptedOriginal>,
    ) {
        self.bridge
            .as_mut()
            .expect("low-rate bridge")
            .1
            .audio(decoded, span, radio);
    }

    pub(crate) fn receive_gap(&mut self, count: usize) {
        self.bridge.as_mut().expect("low-rate bridge").1.gap(count);
    }

    pub(crate) fn pull_receive(
        &mut self,
        output: &mut [f32],
    ) -> Result<Option<(IaxPeerEvent, Span, Option<AcceptedOriginal>)>, DialError> {
        let receive = &mut self.bridge.as_mut().expect("low-rate bridge").1;
        Ok(receive
            .pull(output)?
            .map(|event| (event, receive.span.clone(), receive.radio)))
    }

    pub(crate) fn reset_receive(&mut self) {
        if let Some(bridge) = &mut self.bridge {
            bridge.1 = Receive::new(self.rate);
        }
    }

    pub(crate) fn pending_receipt(&self) -> Option<Instant> {
        self.bridge.as_ref().and_then(|bridge| {
            bridge
                .1
                .ready()
                .then_some(bridge.1.span.receipt)
                .flatten()
                .map(|receipt| receipt.instant)
        })
    }

    pub(crate) fn encode(
        &mut self,
        encoder: &mut Encoder,
        pcm: &[f32],
        encoded: &mut [u8],
        flush: bool,
    ) -> Result<EncodeResult, Error> {
        let cadence = self.rate * packet_interval_ms(self.rate);
        let end = self.phase + cadence;
        let encoder = if end / 1000 > cadence / 1000 {
            self.alternate.as_mut().expect("fractional-rate encoder")
        } else {
            encoder
        };
        let mut result = if let Some(bridge) = &mut self.bridge {
            bridge
                .0
                .encode(encoder, (end / 1000) as usize, pcm, encoded, flush)?
        } else {
            encoder.encode(pcm, encoded, flush)?
        };
        result.source_start_frames = self.source_position;
        if result.encoded_bytes != 0 {
            self.phase = end % 1000;
            self.source_position += u64::from(result.source_frames);
        }
        Ok(result)
    }

    pub(crate) fn reset(&mut self) -> Result<(), Error> {
        if let Some(alternate) = &mut self.alternate {
            alternate.reset()?;
        }
        self.phase = 0;
        self.source_position = 0;
        self.sent = None;
        if let Some(bridge) = &mut self.bridge {
            bridge.0 = Transmit::new(self.rate, packet_interval_ms(self.rate));
        }
        Ok(())
    }

    pub(crate) fn valid_frames(&self, frames: u32) -> bool {
        let cadence = self.rate * packet_interval_ms(self.rate);
        (cadence / 1000..=cadence.div_ceil(1000)).contains(&frames)
    }

    pub(crate) fn valid_prepared_frames(&self, source_span: u32, packet_frames: u32) -> bool {
        self.valid_frames(source_span)
            && if self.bridged() {
                packet_frames == HOST_RATE * packet_interval_ms(self.rate) / 1000
            } else {
                source_span == packet_frames
            }
    }

    pub(crate) fn sample_start(&self, timestamp_ms: u32) -> u32 {
        let interval = packet_interval_ms(self.rate);
        if let Some((_, next_sample)) = self.sent.filter(|(last, _)| {
            (interval - 1..=interval + 1).contains(&timestamp_ms.wrapping_sub(*last))
        }) {
            return next_sample;
        }
        (u64::from(timestamp_ms) * u64::from(self.rate) / 1000) as u32
    }

    pub(crate) fn sent(&mut self, timestamp_ms: u32, sample: u32, frames: u32) {
        self.sent = Some((timestamp_ms, sample.wrapping_add(frames)));
    }

    pub(crate) fn split<'a>(&self, payload: &'a [u8]) -> Option<(u32, &'a [u8])> {
        let (cursor, pcm) = payload.split_at_checked(4)?;
        if pcm.len() % 2 != 0 || !self.valid_frames((pcm.len() / 2) as u32) {
            return None;
        }
        Some((u32::from_be_bytes(cursor.try_into().ok()?), pcm))
    }
}
