//! A bounded 8 kHz product-facing bridge for confirmed sub-8 kHz wire clocks.

use crate::{
    client::{DialError, IaxPeerEvent},
    codec::providers::{EncodeResult, Encoder, Error, Status},
    playout::AcceptedOriginal,
    source_time::Span,
};

pub(super) const HOST_RATE: u32 = 8000;
const OUTPUT_CHUNK: usize = 160;

pub(super) struct Transmit {
    wire_rate: u32,
    host_packet: usize,
    pending_host: usize,
    weight: u32,
    integral: f64,
    wire: [f32; 80],
    used: usize,
}

impl Transmit {
    pub(super) fn new(wire_rate: u32, interval_ms: u32) -> Self {
        Self {
            wire_rate,
            host_packet: (HOST_RATE * interval_ms / 1000) as usize,
            pending_host: 0,
            weight: 0,
            integral: 0.0,
            wire: [0.0; 80],
            used: 0,
        }
    }

    fn integrate(&mut self, sample: f32) {
        let sample = if sample.is_finite() {
            f64::from(sample)
        } else {
            0.0
        };
        let weight = self.wire_rate.min(HOST_RATE - self.weight);
        self.weight += weight;
        self.integral += sample * f64::from(weight);
        if self.weight == HOST_RATE {
            self.wire[self.used] = (self.integral / f64::from(HOST_RATE)) as f32;
            self.used += 1;
            self.weight = self.wire_rate - weight;
            self.integral = sample * f64::from(self.weight);
        }
    }

    pub(super) fn encode(
        &mut self,
        encoder: &mut Encoder,
        wire_frames: usize,
        pcm: &[f32],
        encoded: &mut [u8],
        flush: bool,
    ) -> Result<EncodeResult, Error> {
        let consumed = pcm.len().min(self.host_packet - self.pending_host);
        let real_frames = self.pending_host + consumed;
        let emit = real_frames == self.host_packet || (flush && real_frames != 0);
        if emit && encoded.len() < wire_frames * 2 {
            return Err(Error {
                status: Status::OutputFull,
                required_capacity: wire_frames * 2,
                operation: "linear bridge encoder output",
            });
        }
        for &sample in &pcm[..consumed] {
            self.integrate(sample);
        }
        self.pending_host = real_frames;
        if !emit {
            return Ok(EncodeResult {
                status: if flush {
                    Status::Complete
                } else {
                    Status::NeedInput
                },
                consumed_frames: consumed,
                encoded_bytes: 0,
                source_start_frames: 0,
                source_frames: 0,
                packet_frames: 0,
            });
        }
        for _ in real_frames..self.host_packet {
            self.integrate(0.0);
        }
        debug_assert_eq!(self.used, wire_frames);
        let mut result = encoder.encode(&self.wire[..self.used], encoded, false)?;
        self.pending_host = 0;
        self.used = 0;
        result.consumed_frames = consumed;
        result.source_frames = real_frames as u32;
        result.packet_frames = self.host_packet as u32;
        Ok(result)
    }
}

pub(super) struct Receive {
    wire_rate: u32,
    phase: u32,
    source: [f32; 480],
    position: usize,
    length: usize,
    sample: f32,
    repeat: usize,
    gap: usize,
    pub(super) span: Span,
    pub(super) radio: Option<AcceptedOriginal>,
}

impl Receive {
    pub(super) fn new(wire_rate: u32) -> Self {
        Self {
            wire_rate,
            phase: 0,
            source: [0.0; 480],
            position: 0,
            length: 0,
            sample: 0.0,
            repeat: 0,
            gap: 0,
            span: Span::default(),
            radio: None,
        }
    }

    fn frames(&mut self, wire_frames: usize) -> usize {
        let total = u64::from(self.phase) + wire_frames as u64 * u64::from(HOST_RATE);
        self.phase = (total % u64::from(self.wire_rate)) as u32;
        (total / u64::from(self.wire_rate)) as usize
    }

    pub(super) fn ready(&self) -> bool {
        self.gap != 0 || self.repeat != 0 || self.position < self.length
    }

    pub(super) fn audio(&mut self, decoded: &[f32], span: Span, radio: Option<AcceptedOriginal>) {
        self.source[..decoded.len()].copy_from_slice(decoded);
        self.position = 0;
        self.length = decoded.len();
        self.span = span;
        self.radio = radio;
    }

    pub(super) fn gap(&mut self, frames: usize) {
        self.gap = self.frames(frames);
        self.span = Span::default();
        self.radio = None;
    }

    pub(super) fn pull(&mut self, output: &mut [f32]) -> Result<Option<IaxPeerEvent>, DialError> {
        if self.gap != 0 {
            let count = self.gap.min(OUTPUT_CHUNK);
            self.gap -= count;
            return Ok(Some(IaxPeerEvent::Gap(count)));
        }
        if !self.ready() {
            return Ok(None);
        }
        if output.is_empty() {
            return Err(DialError::InvalidOptions);
        }
        let maximum = output.len().min(OUTPUT_CHUNK);
        let mut written = 0;
        while written < maximum {
            if self.repeat == 0 {
                if self.position == self.length {
                    break;
                }
                self.sample = self.source[self.position];
                self.position += 1;
                self.repeat = self.frames(1);
            }
            let count = self.repeat.min(maximum - written);
            output[written..written + count].fill(self.sample);
            written += count;
            self.repeat -= count;
        }
        Ok(Some(IaxPeerEvent::Audio(written)))
    }
}
