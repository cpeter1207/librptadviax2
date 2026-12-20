//! IAX timestamp translation and ordered codec/gap delivery around the jitter capability.

use crate::source_time::{Receipt, Span};
use crate::{
    client::{DialError, IaxPeerEvent},
    codec::{
        CodecAdapter, G711Ulaw,
        providers::{Decoder, Status},
    },
    jitter::{Admission, Decision, Jitter, Kind, MAX_PAYLOAD, Observation},
};
use std::{collections::VecDeque, num::NonZeroUsize, time::Instant};

pub(crate) enum MediaPosition {
    Iax { timestamp: u32, mini: bool },
    Linear(u32),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct AcceptedOriginal {
    pub position: u64,
    pub receipt: Receipt,
    pub unkey_serial: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RenderedOriginal {
    pub packet: AcceptedOriginal,
    pub frames: NonZeroUsize,
}

impl RenderedOriginal {
    fn audio(packet: Option<AcceptedOriginal>, frames: usize) -> Option<Self> {
        packet
            .zip(NonZeroUsize::new(frames))
            .map(|(packet, frames)| Self { packet, frames })
    }
}

struct PacketAnchor {
    timestamp: u64,
    end: u64,
    span: Span,
    radio: Option<AcceptedOriginal>,
}

/// One connection's exclusive packet-release state; no PCM queue or PLC lives here.
pub(crate) struct Playout {
    jitter: Jitter,
    origin: Instant,
    highest_ms: Option<u64>,
    highest_sample: Option<u64>,
    accepted_frontier: Option<u64>,
    accepted_key_ms: Option<u64>,
    accepted_original: Option<AcceptedOriginal>,
    source_origin: Option<u64>,
    encoded: [u8; MAX_PAYLOAD],
    pending: Option<Decision>,
    pending_prefix: u32,
    rate: u32,
    decoded: Vec<f32>,
    decoded_position: usize,
    decoded_count: usize,
    tail_end: Option<u64>,
    released_to: u64,
    skipped_span: u64,
    last_release: Option<Instant>,
    active: bool,
    ending: bool,
    next_key: Option<u32>,
    completed: Observation,
    release_deadline: Option<Instant>,
    anchors: VecDeque<PacketAnchor>,
    pending_span: Span,
    last_span: Span,
    radio_rendered_enabled: bool,
    pending_radio: Option<AcceptedOriginal>,
    last_radio: Option<RenderedOriginal>,
}

impl Playout {
    pub(crate) fn deadline(&self, now: Instant) -> Option<Instant> {
        if self.blocks_transport()
            || (self.ending && self.tail_end.is_none_or(|end| self.released_to >= end))
        {
            return Some(now);
        }
        if self.tail_end.is_some_and(|end| self.released_to >= end) {
            return self
                .last_release
                .map(|last| last + std::time::Duration::from_millis(60));
        }
        self.release_deadline.or_else(|| self.tail_end.map(|_| now))
    }
    pub(crate) fn set_delays(&mut self, delays_ms: [u32; 3]) -> Result<(), DialError> {
        self.jitter
            .set_delays(delays_ms)
            .map_err(|_| DialError::InvalidOptions)
    }

    pub(crate) fn observe(&self) -> Result<Observation, DialError> {
        let mut current = self.jitter.observe().map_err(|_| DialError::Jitter)?;
        let completed = &self.completed;
        for (value, prior) in [
            (&mut current.duplicate_drops, completed.duplicate_drops),
            (&mut current.late_drops, completed.late_drops),
            (&mut current.full_drops, completed.full_drops),
            (&mut current.missing_span, completed.missing_span),
            (&mut current.insertion_span, completed.insertion_span),
            (&mut current.skipped_span, completed.skipped_span),
            (&mut current.limit_resets, completed.limit_resets),
            (&mut current.overload_drops, completed.overload_drops),
            (&mut current.overload_span, completed.overload_span),
        ] {
            *value = value.saturating_add(prior);
        }
        Ok(current)
    }

    #[cfg(test)]
    pub(crate) fn new(jitter: Jitter, origin: Instant) -> Self {
        Self::new_at_rate(jitter, origin, 8000)
    }
    pub(crate) fn new_at_rate(jitter: Jitter, origin: Instant, rate: u32) -> Self {
        Self {
            jitter,
            origin,
            highest_ms: None,
            highest_sample: None,
            accepted_frontier: None,
            accepted_key_ms: None,
            accepted_original: None,
            source_origin: None,
            encoded: [0; MAX_PAYLOAD],
            pending: None,
            pending_prefix: 0,
            rate,
            decoded: Vec::new(),
            decoded_position: 0,
            decoded_count: 0,
            tail_end: None,
            released_to: 0,
            skipped_span: 0,
            last_release: None,
            active: true,
            ending: false,
            next_key: None,
            completed: Observation::default(),
            release_deadline: None,
            anchors: VecDeque::new(),
            pending_span: Span::default(),
            last_span: Span::default(),
            radio_rendered_enabled: false,
            pending_radio: None,
            last_radio: None,
        }
    }
    #[cfg(test)]
    pub(crate) fn put(
        &mut self,
        timestamp: u32,
        mini: bool,
        arrived_at: Instant,
        payload: &[u8],
    ) -> Result<(), DialError> {
        self.put_with_codec(timestamp, mini, arrived_at, payload, None)
    }
    #[cfg(test)]
    pub(crate) fn put_with_codec(
        &mut self,
        timestamp: u32,
        mini: bool,
        arrived_at: Instant,
        payload: &[u8],
        decoder: Option<&Decoder>,
    ) -> Result<(), DialError> {
        self.put_received(
            MediaPosition::Iax { timestamp, mini },
            arrived_at,
            payload,
            decoder,
            None,
        )
    }
    #[cfg(test)]
    pub(crate) fn put_received(
        &mut self,
        position: MediaPosition,
        arrived_at: Instant,
        payload: &[u8],
        decoder: Option<&Decoder>,
        receipt: Option<Receipt>,
    ) -> Result<(), DialError> {
        self.put_received_observed(position, arrived_at, payload, decoder, receipt, None)
    }

    pub(crate) fn put_received_observed(
        &mut self,
        position: MediaPosition,
        arrived_at: Instant,
        payload: &[u8],
        decoder: Option<&Decoder>,
        receipt: Option<Receipt>,
        original: Option<(Receipt, u64, bool)>,
    ) -> Result<(), DialError> {
        let span = match decoder {
            Some(decoder) => match decoder.inspect(payload) {
                Ok(info) => info.frames,
                Err(error) if error.status == Status::Malformed => return Ok(()),
                Err(error) => return Err(DialError::Provider(error)),
            },
            None => payload.len() as u32,
        };
        // Invalid framing must not revive a burst or move its timestamp epoch.
        // Valid ASL voice may resume after UNKEY without another KEY; receive/PTT
        // qualification remains the controller's responsibility.
        self.active = true;
        self.expire_quiet(arrived_at)?;
        let (timestamp, source_position) = match position {
            MediaPosition::Iax { timestamp, mini } => (
                self.standard_position(timestamp, mini),
                self.radio_position(timestamp, mini),
            ),
            MediaPosition::Linear(sample) => (
                self.unwrap_sample(sample),
                Self::unwrap_sample_against(self.accepted_frontier, sample),
            ),
        };
        let arrival_ns = self.ns(arrived_at);
        let admission = self
            .jitter
            .put(timestamp, span, arrival_ns, payload)
            .map_err(|_| DialError::Jitter)?;
        if admission == Admission::Accepted {
            // Preserve the old timed-path capacity error. Opt-in radio
            // metadata alone must not change ordinary audio on saturation.
            if receipt.is_some() && self.anchors.len() == 64 {
                return Err(DialError::Jitter);
            }
            let mut radio = None;
            let end = timestamp + u64::from(span);
            self.tail_end = Some(self.tail_end.unwrap_or(0).max(end));
            // Legacy unwrap/retained jitter state can move on rejected packets
            // and clear after quiet. Preserve a separate accepted frontier.
            if self
                .accepted_frontier
                .is_none_or(|prior| source_position > prior)
            {
                self.accepted_frontier = Some(source_position);
                let original = original.filter(|(receipt, _, _)| {
                    self.accepted_original
                        .is_none_or(|prior| receipt.instant >= prior.receipt.instant)
                });
                if let Some((receipt, unkey_serial, keyed_at_admission)) = original {
                    let accepted = AcceptedOriginal {
                        position: source_position,
                        receipt,
                        unkey_serial,
                    };
                    self.accepted_original = Some(accepted);
                    if self.radio_rendered_enabled && keyed_at_admission && !self.ending {
                        radio = Some(accepted);
                    }
                }
            }
            if (receipt.is_some() || radio.is_some()) && self.anchors.len() < 64 {
                self.anchors.push_back(PacketAnchor {
                    timestamp,
                    end,
                    span: Span::new(receipt),
                    radio,
                });
            }
        }
        Ok(())
    }

    pub(crate) fn enable_radio_rendered(&mut self) {
        self.radio_rendered_enabled = true;
    }

    pub(crate) fn clear_radio_rendered(&mut self) {
        self.last_radio = None;
    }

    pub(crate) fn radio_rendered(&self) -> Option<RenderedOriginal> {
        self.last_radio
    }

    pub(crate) fn set_bridged_rendered(
        &mut self,
        event: IaxPeerEvent,
        radio: Option<AcceptedOriginal>,
    ) {
        self.last_radio = match event {
            IaxPeerEvent::Audio(frames) => RenderedOriginal::audio(radio, frames),
            _ => None,
        };
    }

    pub(crate) fn accepted_original(&self) -> Option<AcceptedOriginal> {
        self.accepted_original
    }

    #[cfg(test)]
    pub(crate) fn poll(
        &mut self,
        now: Instant,
        pcm: &mut [f32],
    ) -> Result<IaxPeerEvent, DialError> {
        self.poll_with_codec(now, pcm, None)
    }
    pub(crate) fn poll_with_codec(
        &mut self,
        now: Instant,
        pcm: &mut [f32],
        decoder: Option<&mut Decoder>,
    ) -> Result<IaxPeerEvent, DialError> {
        self.release_deadline = None;
        self.last_span = Span::default();
        self.last_radio = None;
        if self.pending.is_some() {
            return self.decode_pending(now, pcm, decoder);
        }
        if !self.active {
            return if let Some(timestamp) = self.next_key.take() {
                self.key(timestamp)?;
                Ok(IaxPeerEvent::RadioKey)
            } else {
                Ok(IaxPeerEvent::None)
            };
        }
        if self.ending && self.tail_end.is_none_or(|end| self.released_to >= end) {
            return self.finish();
        }
        if self.tail_end.is_some_and(|end| self.released_to >= end) {
            self.expire_quiet(now)?;
            // With no accepted future media, the ring alone supplies shortfall
            // concealment and its existing 60ms receive-activity fallback.
            return Ok(IaxPeerEvent::None);
        }
        let now_ns = self.ns(now);
        let release_span = self.jitter.release_span();
        let decision = self
            .jitter
            .get(now_ns, release_span, &mut self.encoded)
            .map_err(|_| DialError::Jitter)?;
        match decision.kind {
            Kind::NotDue => {
                if decision.deadline_ns != 0 {
                    self.release_deadline = self
                        .origin
                        .checked_add(std::time::Duration::from_nanos(decision.deadline_ns));
                }
                // A genuine overload reset has no remaining native timeline.
                if self.ending && decision.deadline_ns == 0 {
                    self.finish()
                } else {
                    Ok(IaxPeerEvent::None)
                }
            }
            Kind::Packet => {
                let frames = match &decoder {
                    Some(decoder) => {
                        decoder
                            .inspect(&self.encoded[..decision.length])
                            .map_err(DialError::Provider)?
                            .frames
                    }
                    None => decision.length as u32,
                };
                if decision.span != frames {
                    return Err(DialError::Jitter);
                }
                // The neutral ABI returns the actual packet timestamp. Its
                // signed offset is only a playout-prefix/overlap correction.
                let anchor = self
                    .anchors
                    .iter()
                    .position(|anchor| anchor.timestamp == decision.timestamp)
                    .and_then(|index| self.anchors.remove(index));
                (self.pending_span, self.pending_radio) = anchor.map_or_else(
                    || (Span::default(), None),
                    |anchor| (anchor.span, anchor.radio),
                );
                self.pending_prefix = decision.start_offset.max(0) as u32;
                self.pending = Some(decision);
                self.decode_pending(now, pcm, decoder)
            }
            Kind::Missing | Kind::Insertion => {
                self.pending_radio = None;
                if self.ending && self.tail_end.is_some_and(|end| decision.timestamp >= end) {
                    return self.finish();
                }
                self.pending = Some(decision);
                self.decode_pending(now, pcm, decoder)
            }
        }
    }
    pub(crate) fn key(&mut self, timestamp: u32) -> Result<bool, DialError> {
        if self.ending {
            self.next_key = Some(timestamp);
            return Ok(false);
        }
        // Voice may have arrived ahead of this reliable key. Only completed
        // unkey resets the previous epoch, never the key closing a sequence hole.
        self.unwrap_ms(timestamp, false);
        // A full KEY can disambiguate a Mini after more than half its 16-bit
        // clock period. It provides a time reference only, never a voice receipt.
        let reference = self.accepted_key_ms.max(self.accepted_frontier);
        let key = Self::unwrap_against(reference, timestamp, false);
        self.accepted_key_ms = self.accepted_key_ms.max(Some(key));
        self.active = true;
        Ok(true)
    }
    pub(crate) fn unkey(&mut self) {
        self.ending = true;
    }
    /// Read-only activation proof; opaque queued packets are trusted only when
    /// their existing provider admission already enforced the phone profile.
    pub(crate) fn private_profile_ready(&self, provider_profile: bool) -> bool {
        self.decoded.capacity() <= 160
            && self
                .pending
                .as_ref()
                .is_none_or(|pending| pending.length <= 160)
            && (provider_profile
                || self
                    .jitter
                    .observe()
                    .is_ok_and(|state| state.queued_packets == 0))
    }

    pub(crate) fn blocks_transport(&self) -> bool {
        self.pending.is_some() || self.next_key.is_some()
    }

    fn ns(&self, instant: Instant) -> u64 {
        instant
            .saturating_duration_since(self.origin)
            .as_nanos()
            .min(u128::from(u64::MAX)) as u64
    }

    /// Keep the nearest full/mini epoch while reordered packets cannot rewind the reference.
    fn unwrap_ms(&mut self, timestamp: u32, mini: bool) -> u64 {
        let candidate = Self::unwrap_against(self.highest_ms, timestamp, mini);
        self.highest_ms = Some(self.highest_ms.unwrap_or(candidate).max(candidate));
        candidate
    }

    fn radio_position(&self, timestamp: u32, mini: bool) -> u64 {
        let reference = self.accepted_key_ms.max(self.accepted_frontier);
        let position = Self::unwrap_against(reference, timestamp, mini);
        // Ordinary senders establish each 16-bit epoch with a full frame.
        // A delayed Mini alone cannot promote itself into the next epoch.
        // Keep this constraint independent of the jitter owner's unwrap.
        if mini && reference.is_some_and(|prior| position >> 16 > prior >> 16) {
            position - (1 << 16)
        } else {
            position
        }
    }

    fn unwrap_against(reference: Option<u64>, timestamp: u32, mini: bool) -> u64 {
        let period = if mini { 1u64 << 16 } else { 1u64 << 32 };
        let reference = reference.unwrap_or((1u64 << 32) + u64::from(timestamp));
        let mut candidate = (reference & !(period - 1)) | (u64::from(timestamp) & (period - 1));
        if candidate + period / 2 < reference {
            candidate += period;
        } else if candidate > reference + period / 2 {
            candidate -= period;
        }
        candidate
    }

    fn standard_position(&mut self, timestamp: u32, mini: bool) -> u64 {
        let timestamp = self.unwrap_ms(timestamp, mini) * u64::from(self.rate) / 1000;
        let quantum = self.jitter.release_span();
        if quantum * 1000 % self.rate == 0 {
            return timestamp;
        }
        // IAX milliseconds cannot represent LPC10's 22.5 ms coding grid.
        let origin = *self.source_origin.get_or_insert(timestamp);
        let offset = i128::from(timestamp) - i128::from(origin);
        let unit = i128::from(quantum);
        (i128::from(origin) + (offset + unit / 2).div_euclid(unit) * unit)
            .clamp(0, i128::from(u64::MAX)) as u64
    }

    fn unwrap_sample(&mut self, sample: u32) -> u64 {
        let unwrapped = Self::unwrap_sample_against(self.highest_sample, sample);
        self.highest_sample = Some(self.highest_sample.unwrap_or(unwrapped).max(unwrapped));
        unwrapped
    }

    fn unwrap_sample_against(reference: Option<u64>, sample: u32) -> u64 {
        let prior = reference.unwrap_or((1u64 << 32) + u64::from(sample));
        let delta = i64::from(sample.wrapping_sub(prior as u32) as i32);
        prior.saturating_add_signed(delta)
    }

    fn decode_pending(
        &mut self,
        now: Instant,
        pcm: &mut [f32],
        decoder: Option<&mut Decoder>,
    ) -> Result<IaxPeerEvent, DialError> {
        if self.pending_prefix != 0 {
            let event = Self::gap_event(self.pending_prefix, pcm, decoder)?;
            self.pending_prefix = 0;
            return Ok(event);
        }
        let decision = self.pending.as_ref().expect("pending packet");
        if decision.kind != Kind::Packet {
            // An adaptive delay insertion is not missing source audio: do not
            // advance codec history. Only actual loss requests native PLC.
            let event = Self::gap_event(
                decision.span,
                pcm,
                if decision.kind == Kind::Missing {
                    decoder
                } else {
                    None
                },
            )?;
            let decision = self.pending.take().expect("rendered gap");
            self.commit(now, &decision)?;
            return Ok(event);
        }
        self.last_span = self.pending_span.clone();
        let skip = decision.start_offset.saturating_neg().max(0) as usize;
        let count = match decoder {
            Some(decoder) => {
                if pcm.is_empty() {
                    return Err(DialError::Decode(crate::codec::CodecError {
                        required: 1,
                        available: 0,
                    }));
                }
                if self.decoded_count == 0 {
                    // One packet's source PCM, not another timing queue. Allocation
                    // and the whole compressed decode stay on this network owner.
                    let required = decision.span as usize;
                    self.decoded
                        .try_reserve(required.saturating_sub(self.decoded.len()))
                        .map_err(|_| DialError::InvalidOptions)?;
                    self.decoded.resize(required, 0.0);
                    self.decoded_count = decoder
                        .decode_recovering(&self.encoded[..decision.length], &mut self.decoded)
                        .map_err(DialError::Provider)?;
                    if self.decoded_count == 0 {
                        let count = decision.span as usize - skip;
                        let decision = self.pending.take().expect("unrecoverable media span");
                        self.pending_radio = None;
                        self.commit(now, &decision)?;
                        return Ok(IaxPeerEvent::Gap(count));
                    }
                    self.decoded_position = skip.min(self.decoded_count);
                }
                let count = (self.decoded_count - self.decoded_position).min(pcm.len());
                pcm[..count].copy_from_slice(
                    &self.decoded[self.decoded_position..self.decoded_position + count],
                );
                self.decoded_position += count;
                if self.decoded_position < self.decoded_count {
                    self.last_release = Some(now);
                    self.last_radio = RenderedOriginal::audio(self.pending_radio, count);
                    return Ok(IaxPeerEvent::Audio(count));
                }
                self.decoded_count = 0;
                self.decoded_position = 0;
                count
            }
            None => G711Ulaw
                .decode(&self.encoded[skip..decision.length], pcm)
                .map_err(DialError::Decode)?,
        };
        let decision = self.pending.take().expect("decoded packet");
        self.commit(now, &decision)?;
        self.last_release = Some(now);
        self.last_radio = RenderedOriginal::audio(self.pending_radio, count);
        self.pending_radio = None;
        Ok(IaxPeerEvent::Audio(count))
    }

    fn gap_event(
        span: u32,
        pcm: &mut [f32],
        decoder: Option<&mut Decoder>,
    ) -> Result<IaxPeerEvent, DialError> {
        if let Some(decoder) = decoder {
            let frames = decoder.conceal(span, pcm).map_err(DialError::Provider)?;
            if frames != 0 {
                return Ok(IaxPeerEvent::Audio(frames));
            }
        }
        Ok(IaxPeerEvent::Gap(span as usize))
    }

    fn commit(&mut self, now: Instant, decision: &Decision) -> Result<(), DialError> {
        // The caller accepts this whole event before polling again. Ring reserve is
        // deliberately not fed back as a second packet-delay controller.
        let now_ns = self.ns(now);
        self.jitter
            .advance(now_ns, 0)
            .map_err(|_| DialError::Jitter)?;
        let observation = self.jitter.observe().map_err(|_| DialError::Jitter)?;
        let media_span = if decision.kind == Kind::Insertion {
            0
        } else {
            u64::from(decision.span)
        };
        self.released_to = decision.timestamp
            + media_span
            + observation.skipped_span.saturating_sub(self.skipped_span);
        self.skipped_span = observation.skipped_span;
        // The jitter owner may have discarded older packets internally. Once
        // their entire span is behind its cursor they cannot be selected. Keep
        // partial overlaps and all timed-owner receipts for their own policy.
        if self.radio_rendered_enabled {
            self.anchors
                .retain(|anchor| anchor.span.receipt.is_some() || anchor.end > self.released_to);
        }
        Ok(())
    }

    pub(crate) fn last_span(&self) -> &Span {
        &self.last_span
    }
    pub(crate) fn original_deadline(&self) -> Option<Instant> {
        self.anchors
            .iter()
            .filter_map(|anchor| anchor.span.receipt)
            .chain(self.pending_span.receipt)
            .map(|receipt| receipt.instant)
            .min()
    }
    pub(crate) fn retained_expired(&self, now: Instant, maximum_age: std::time::Duration) -> bool {
        self.anchors
            .iter()
            .any(|anchor| anchor.span.expired_after(now, maximum_age))
            || self.pending_span.expired_after(now, maximum_age)
    }
    pub(crate) fn retire_media(&mut self) -> Result<(), DialError> {
        self.clear()?;
        self.highest_ms = None;
        self.highest_sample = None;
        self.next_key = None;
        Ok(())
    }
    fn clear(&mut self) -> Result<(), DialError> {
        self.completed = self.observe()?;
        self.jitter.reset().map_err(|_| DialError::Jitter)?;
        self.source_origin = None;
        self.anchors.clear();
        self.pending_span = Span::default();
        self.last_span = Span::default();
        self.pending_radio = None;
        self.last_radio = None;
        self.pending = None;
        self.pending_prefix = 0;
        self.decoded_count = 0;
        self.decoded_position = 0;
        self.release_deadline = None;
        self.tail_end = None;
        self.released_to = 0;
        self.skipped_span = 0;
        self.last_release = None;
        self.ending = false;
        Ok(())
    }

    fn expire_quiet(&mut self, now: Instant) -> Result<(), DialError> {
        if !self.ending
            && self.tail_end.is_some_and(|end| self.released_to >= end)
            && self.last_release.is_some_and(|released| {
                now.saturating_duration_since(released) >= std::time::Duration::from_millis(60)
            })
        {
            self.clear()?;
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<IaxPeerEvent, DialError> {
        self.clear()?;
        self.active = false;
        Ok(IaxPeerEvent::RadioUnkey)
    }
}

#[cfg(test)]
#[path = "playout_tests.rs"]
mod tests;
