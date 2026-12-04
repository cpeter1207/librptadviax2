//! IAX format bits and Asterisk-compatible legacy/extended information elements.
use crate::{
    codec::providers::{CodecCatalog, ProfileId},
    information_elements::InformationElement,
    linear::{self, Exchange},
};
use std::sync::Arc;

const CODEC_PREFERENCES_IE: u8 = 45;
// Each row has the format bit and the separate one-based position in the
// Asterisk iax2_supported_formats table used by CODEC PREFS.
pub(crate) const FORMATS: [(ProfileId, u8, u8); 16] = [
    (ProfileId::G723, 0, 1),
    (ProfileId::GsmFr, 1, 2),
    (ProfileId::G711Mu, 2, 3),
    (ProfileId::G711A, 3, 4),
    (ProfileId::G726Aal2, 4, 13),
    (ProfileId::Dialogic, 5, 6),
    (ProfileId::Pcm8, 6, 7),
    (ProfileId::Lpc10, 7, 8),
    (ProfileId::G729, 8, 9),
    (ProfileId::Speex, 9, 10),
    (ProfileId::Ilbc, 10, 12),
    (ProfileId::G726, 11, 5),
    (ProfileId::G722, 12, 14),
    (ProfileId::Pcm16, 15, 15),
    (ProfileId::Speex16, 33, 11),
    (ProfileId::Opus, 34, 37),
];

/// Protocol format bits, not neutral codec IDs. Deferred formats have no mapping.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IaxFormat(
    /// IAX 64-bit audio format mask or a selected single bit.
    pub u64,
);
impl IaxFormat {
    /// Map a verified neutral profile only at the IAX protocol boundary.
    pub fn for_profile(profile: ProfileId) -> Self {
        Self(
            1u64 << FORMATS
                .iter()
                .find(|entry| entry.0 == profile)
                .expect("all neutral profiles mapped")
                .1,
        )
    }
    /// A single supported format, never an arbitrary multibit/unknown offer.
    pub fn profile(self) -> Option<ProfileId> {
        FORMATS
            .iter()
            .find(|entry| self.0 == 1u64 << entry.1)
            .map(|entry| entry.0)
    }
}

/// Peer format/capability, preserving Asterisk's exact nonzero precedence.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct FormatOffer {
    /// Preferred or accepted single format.
    pub format: u64,
    /// Advertised supported set, possibly absent/zero in NEW.
    pub capability: u64,
}
impl FormatOffer {
    /// Ignore malformed/unknown-version format IEs like Asterisk's parser.
    /// Version-0 extended values replace the current value; legacy only fills zero.
    pub fn parse(elements: &[InformationElement<'_>]) -> Self {
        let mut offer = Self::default();
        for element in elements {
            let target = match element.kind {
                8 | 55 => &mut offer.capability,
                9 | 56 => &mut offer.format,
                _ => continue,
            };
            match (element.kind, element.data) {
                (8 | 9, [a, b, c, d]) if *target == 0 => {
                    *target = u64::from(u32::from_be_bytes([*a, *b, *c, *d]))
                }
                (55 | 56, [0, a, b, c, d, e, f, g, h]) => {
                    *target = u64::from_be_bytes([*a, *b, *c, *d, *e, *f, *g, *h])
                }
                _ => {}
            }
        }
        offer
    }
    /// Incoming NEW falls back to FORMAT when CAPABILITY is absent/zero.
    pub fn supported(self) -> u64 {
        if self.capability == 0 {
            self.format
        } else {
            self.capability
        }
    }
}

/// Append both legacy and version-0 extended IEs. ACCEPT omits capability.
pub fn append_formats(payload: &mut Vec<u8>, format: u64, capability: Option<u64>) {
    fn append(payload: &mut Vec<u8>, legacy: u8, extended: u8, value: u64) {
        payload.extend_from_slice(&[legacy, 4]);
        payload.extend_from_slice(&(value as u32).to_be_bytes());
        payload.extend_from_slice(&[extended, 9, 0]);
        payload.extend_from_slice(&value.to_be_bytes());
    }
    append(payload, 9, 56, format);
    if let Some(mask) = capability {
        append(payload, 8, 55, mask);
    }
}

/// A composition/negotiation error never silently broadens an offer.
#[derive(Debug, PartialEq, Eq)]
pub enum NegotiationError {
    /// The composition has no usable selected profiles.
    Empty,
    /// A requested profile was not verified by its provider catalog.
    Missing(ProfileId),
    /// A profile appears twice in host preference order.
    Duplicate(ProfileId),
    /// The requested signed-linear cadence or priority is invalid.
    InvalidLinearRate,
    /// Peer and host have no selected format in common.
    NoCommonFormat,
}
/// Host-ordered, bidirectional profile policy backed by retained dynamic providers.
pub struct FormatCatalog {
    codecs: Arc<CodecCatalog>,
    preference: Vec<ProfileId>,
    ordered_offer: bool,
    linear_rates: Vec<LinearRate>,
}

#[derive(Clone, Copy)]
pub(crate) struct LinearRate {
    pub(crate) rate_hz: u32,
    pub(crate) before_standard: u32,
}

impl FormatCatalog {
    /// Validate host policy off audio, retaining mu-law first when selected.
    pub fn new(codecs: Arc<CodecCatalog>, order: &[ProfileId]) -> Result<Self, NegotiationError> {
        let mut catalog = Self::ordered(codecs, order)?;
        catalog
            .preference
            .sort_by_key(|id| *id != ProfileId::G711Mu);
        catalog.ordered_offer = false;
        Ok(catalog)
    }

    pub(crate) fn select_order(&self, order: &[ProfileId]) -> Result<Self, NegotiationError> {
        self.select_with_linear_rates(order, Vec::new())
    }

    pub(crate) fn select_with_linear_rates(
        &self,
        order: &[ProfileId],
        linear_rates: Vec<LinearRate>,
    ) -> Result<Self, NegotiationError> {
        if let Some(&id) = order.iter().find(|id| !self.preference.contains(id)) {
            return Err(NegotiationError::Missing(id));
        }
        let mut catalog = if order.is_empty() && !linear_rates.is_empty() {
            Self {
                codecs: Arc::clone(&self.codecs),
                preference: Vec::new(),
                ordered_offer: true,
                linear_rates: Vec::new(),
            }
        } else {
            Self::ordered(Arc::clone(&self.codecs), order)?
        };
        if !linear_rates.is_empty() && self.codecs.profile(ProfileId::Pcm16).is_none() {
            return Err(NegotiationError::Missing(ProfileId::Pcm16));
        }
        for (position, rate) in linear_rates.iter().enumerate() {
            if !(1..=48000).contains(&rate.rate_hz)
                || rate.before_standard as usize > order.len()
                || linear_rates[..position].iter().any(|prior| {
                    rate.rate_hz == prior.rate_hz || rate.before_standard < prior.before_standard
                })
            {
                return Err(NegotiationError::InvalidLinearRate);
            }
        }
        if linear::alternate_rates(linear_rates.iter().skip(1).map(|rate| rate.rate_hz)).len()
            > u8::MAX as usize
        {
            return Err(NegotiationError::InvalidLinearRate);
        }
        catalog.linear_rates = linear_rates;
        Ok(catalog)
    }

    fn ordered(codecs: Arc<CodecCatalog>, order: &[ProfileId]) -> Result<Self, NegotiationError> {
        if order.is_empty() {
            return Err(NegotiationError::Empty);
        }
        let mut preference = Vec::with_capacity(order.len());
        for &id in order {
            if codecs.profile(id).is_none() {
                return Err(NegotiationError::Missing(id));
            }
            if preference.contains(&id) {
                return Err(NegotiationError::Duplicate(id));
            }
            preference.push(id);
        }
        Ok(Self {
            codecs,
            preference,
            ordered_offer: true,
            linear_rates: Vec::new(),
        })
    }
    /// Configured phone providers deliberately expose only PCMU/PCMA at 8 kHz.
    /// Numeric ASL and the independent generic client retain their original catalog.
    pub(crate) fn phone(&self) -> Option<Self> {
        use crate::codec::providers::ProfileId::{G711A, G711Mu};
        let preference: Vec<_> = self
            .preference
            .iter()
            .copied()
            .filter(|profile| {
                matches!(profile, G711Mu | G711A)
                    && 160
                        % self
                            .codecs
                            .profile(*profile)
                            .expect("selected verified profile")
                            .modes[0]
                            .frame_samples
                        == 0
            })
            .collect();
        (!preference.is_empty()).then(|| Self {
            codecs: self.codecs.clone(),
            preference,
            ordered_offer: false,
            linear_rates: Vec::new(),
        })
    }

    pub(crate) fn append_codec_preferences(&self, payload: &mut Vec<u8>) {
        if self.ordered_offer && !self.preference.is_empty() {
            payload.extend_from_slice(&[CODEC_PREFERENCES_IE, self.preference.len() as u8]);
            payload.extend(self.preference.iter().map(|id| {
                let position = FORMATS
                    .iter()
                    .find(|entry| entry.0 == *id)
                    .expect("validated format profile")
                    .2;
                b'A' + position
            }));
        }
    }

    pub(crate) fn append_linear_offer(&self, payload: &mut Vec<u8>) {
        if let Some(rate) = self.linear_rates.first() {
            linear::append(payload, Exchange::Offer, rate.rate_hz as u16);
            let alternatives =
                linear::alternate_rates(self.linear_rates.iter().skip(1).map(|rate| rate.rate_hz));
            linear::append_alternates(payload, &alternatives);
        }
    }

    pub(crate) fn select_inbound(&self, offered: u64, rates: &[u16]) -> Option<(u64, Option<u16>)> {
        let standard = self
            .preference
            .iter()
            .enumerate()
            .map(|(position, &id)| (position, IaxFormat::for_profile(id).0))
            .find(|(_, format)| offered & format != 0);
        if let Some(choice) = self
            .linear_rates
            .iter()
            .find(|choice| rates.contains(&(choice.rate_hz as u16)))
            .filter(|choice| {
                standard.is_none_or(|(index, _)| choice.before_standard as usize <= index)
            })
        {
            return Some((linear::FORMAT, Some(choice.rate_hz as u16)));
        }
        standard.map(|(_, format)| (format, None))
    }

    /// Retained neutral provider catalog; codec state remains per connection.
    pub fn codecs(&self) -> &CodecCatalog {
        &self.codecs
    }
    /// Only explicitly selected verified profiles, without deferred bits.
    pub fn advertised_mask(&self) -> u64 {
        self.preference
            .iter()
            .fold(0, |mask, &id| mask | IaxFormat::for_profile(id).0)
    }
    /// Select in host preference order, identically for incoming/outgoing calls.
    pub fn select(&self, offered: u64) -> Result<ProfileId, NegotiationError> {
        self.preference
            .iter()
            .find(|&&id| offered & IaxFormat::for_profile(id).0 != 0)
            .copied()
            .ok_or(NegotiationError::NoCommonFormat)
    }
}
