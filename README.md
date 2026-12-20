# librptadviax2

An independent Rust IAX2 implementation for rpt_advanced. It keeps packet
construction/parsing separate from network I/O and codec adapters. Codec
implementations belong in adapters that use released libraries where available;
this project does not implement audio codecs.

Client ABI2 callers can check the 176-byte table prefix for the optional
`select_catalog` operation. An ordered subset retains its own reference to the
source catalog's verified codec providers. Numeric calls using the selected
catalog advertise exactly its codecs and order in FORMAT, CAPABILITY, and
CODEC PREFS. Released callers using `open_catalog` keep the original µ-law-first
policy. The negotiated format query reports the peer's accepted codec.

### Extended signed-linear media

Opt-in peers can agree on exact linear PCM rates. The client catalog selection
tail takes ordered standard codec IDs and extended-rate rows. Each rate row
records its priority by the number of standard entries ahead of it. The first
extended rate travels in the two-octet, big-endian `SAMPLINGRATE` IE (41).
`VARIABLE` IE (52) contains `RPTADV_SLIN_V1=offer`. When other rates are
configured, a second variable `RPTADV_SLIN_RATES_V1=` gives the remaining
ordered decimal rates separated by commas and bounded by the IE's length.
Peers accept by returning `RPTADV_SLIN_V1=accept`, the exact chosen rate from
that offer, and the ordinary SLIN16 subclass as an anchor. A peer that omits
the extension must choose an independently offered standard codec. An
extended-only offer provides no ordinary FORMAT or CAPABILITY.

In a confirmed extended call, each nonempty full or mini voice payload begins
with a four-byte big-endian first-sample cursor modulo 2³². Mono signed 16-bit
little-endian PCM follows. Rates are integer Hz from 1 through 48,000. At rate
`r`, a packet interval `d` is `max(10, ceil(1000 / r))` milliseconds. Packet
`n` has `floor((n + 1) * r * d / 1000) - floor(n * r * d / 1000)` samples.
The cursor lets the receiver place packets on an exact sample timeline despite
millisecond timestamp quantization or packet loss. The maximum extended
payload is 964 bytes at 48 kHz. Both endpoints must implement this extension.
The negotiated linear-rate query returns zero for an ordinary IAX call.
Below 8 kHz, the host PCM API still uses 8 kHz. The bridge averages the exact
fractional input interval for each wire sample and holds received values over
the corresponding host interval. Receive audio and gaps are delivered in
chunks of at most 160 host samples. The reported negotiated wire rate stays
exact.

The standalone product loads this library for outbound and inbound audio links.
The optional `dial_account` client-descriptor tail also supports ordinary outgoing
provider calls with a separate account username, caller identity, destination and
context. Check `struct_size` through that field before access. These calls reuse
the same codec/media, async owner and teardown operations; the existing numeric
AllStarLink dial path is unchanged. Destinations retain short numbers and telephone
symbols without a second cost/emergency-number policy.

## Configured provider accounts

The optional `rptadv_iax2_provider_dial_descriptor_v1` capability starts a pending
call on the account's existing listener and lets one control owner poll and
cancel that exact attempt independently of other calls. A terminal poll consumes
the token and transfers an answered peer on success. Cancellation needs a
terminal poll before the listener or DSO can be released. The client/server ABI2
descriptors, legacy synchronous call, and `librptadviax2.so.2` remain available
unchanged.

The optional server ABI2 tail adds `configure_accounts`, `register_account`,
`poll_accounts`, and `dial_provider_account`. Check `struct_size` through each
required slot: the released 56-byte table prefix is unchanged; the complete table
was 88 bytes in alpha11. Bind options retain their 48-byte prefix and have a 64-byte complete
record. Account arrays use the exact ABI1 record stride declared in the header.

Configure an opaque account label, nonzero configuration generation, resolved
provider endpoint, username, literal secret, and local admission binding.
A binding may contain a nondecimal configured local name, up to 63 UTF-8 bytes.
Changed settings require a new generation. Validated replacements retire changed
owners atomically; unchanged accounts retain their existing lifetime. Provider
caller/display/context fields are untrusted data and never become an ASL node or
mailbox authorization. The consumer applies mailbox/PIN and command policy.

After `server_enable`, registration, refresh, authenticated REGREL, incoming
MD5 authentication, and `dial_provider_account` share the listener's source port
and existing router. The consumer refreshes using the actual granted interval;
absent REFRESH means 60 seconds. The registration primitive performs one bounded
transaction and does not schedule refresh. Provider transport uses UDP and MD5
challenge authentication; it provides no media/signaling encryption.

`poll_accounts` applies configured endpoint/account matching and CALLTOKEN before
MD5 authentication, then invokes the separate provider policy/ownership callbacks.
Metadata is borrowed only during the callback. Accept returning zero transfers
one peer; a nonzero result retains library ownership and sends best-effort HANGUP
before release. Rust `prepare_*`/`Prepared*::run`/`finish_poll` split permits network
waits and foreign callbacks outside the short listener/control lock. Execute
blocking work off the shared executor. Retirements fence late route installs,
returns, and media. A timeout requests no teardown acknowledgment: retained call
and operation owners still retain their actual socket resources. Destroy the
server only after in-flight entries/callbacks are quiescent; close/drop every peer
before unloading its DSO. Route capacity returns only after actual receiver cleanup.

One listener admits at most 64 configured accounts and 64 provider reservations,
including calls, registration operations, and pending authentication. Existing
NEW, route-command, and per-peer ingress queues remain bounded at 64 items.
Configured phone providers offer only verified PCMU/PCMA at 8 kHz with 20 ms packets
(160 encoded bytes/samples). Unsupported offers or packet shapes fail closed.
Their composed neutral jitter profile is 20/40/100 ms; generic/numeric IAX and the
independent client `dial_account` retain their existing codec and jitter policy.
Retain the borrowed neutral jitter descriptor's DSO until the peer is destroyed.

This callable account/media layer still requires product configuration and host
composition. Mailbox/PIN, radio attachment, and live-provider acceptance remain
separate consumer work.

## Prepared listener configuration

The optional 112-byte server tail adds `prepare_configuration_batch`,
`commit_configuration_batch`, and `destroy_configuration_batch`; the released
88-byte account prefix stays unchanged. Require the complete tail and all three
slots before using a transaction. Sequential per-listener replacement is not a
safe fallback: it may retire calls before another listener fails preparation.

Prepare copies complete numeric binding and provider account replacements for
all distinct retained listeners, validates and allocates every replacement, then
reserves the whole cohort. Conflicting configuration changes return busy while
normal poll, registration, dial, and media continue against the old configuration.
A failed or destroyed preparation leaves old account and numeric lifetimes intact.
An empty numeric/account replacement disables admission and retires those owners
at commit, permitting socket cleanup afterward.

A valid reserved token commits once with no allocation, callbacks, network waits,
or recoverable late failure. All listener locks are acquired in address order and
held until the complete cohort is published. Unchanged owners keep their exact
lifetimes. Commit or destroy consumes the token; retain all listeners and their
DSO until then. Null consumption is harmless; a reused or invalid nonnull token
violates the caller contract. No Rust mutex guard crosses a C return.

The optional 120-byte server tail `prepare_configuration_batch_with_catalogs`
copies a complete replacement using the 64-byte ABI2 configuration entries and
40-byte numeric catalog rows. An exact called/calling numeric pair takes
precedence over the optional row with both node spans empty. Unmatched calls
use the catalog provided at bind if no default row was supplied. Existing
admission policies and configured provider accounts retain their behavior.

This is a listener transaction, not a claim about an external product's commit
point. The consumer must finish its other fallible preparation and know whether
product publication occurred before consuming the listener token as a commit.

## Original receive time

The optional client ABI 2 `poll_timed` slot preserves the released 136-byte prefix;
check through its 144-byte table prefix before accessing it. Its caller-sized ABI 1 record is
72 bytes on supported native 64-bit Linux. The ordinary `poll` remains untimed. Use one
poll mode per exclusive peer owner; legacy polling rejects after timed activation.

Capture a stable Host clock epoch and `reference_now_ns` **before** provider entry.
Only `TIMED_BIRTH` grants original-time qualification. At first exposure, the
provider subtracts genuine kernel RX age plus a conservative 5 ms uncertainty from
that fixed reference. It caches the result for the whole original span, including
every PCM partial/retry/suffix. Underflow, missing/future/unrepresentable receipt,
legacy caller-supplied ingress time, concealment and gaps never supply a fresh birth.
`source_start` is the checked per-epoch playout PCM cursor, including gaps and delay
insertion; it is not claimed to be an IAX wire clock or DTMF interval. IAX digits
remain private untimed events.

Owned UDP sockets request `SO_TIMESTAMPING` software RX stamps, without the
`SO_TIMESTAMP[NS]` options that can synthesize a missing stamp during dequeue.
Linux timestamp activation may be deferred; packets without an actual RX record
remain unqualified. One nonblocking CLOEXEC `timerfd` monitors realtime steps with
`CANCEL_ON_SET`, plus a fixed realtime/monotonic anchor. Its checked absolute 2262
deadline fits signed 64-bit native ktime and is never rearmed. Initial unavailable
qualification leaves private control/media usable. Later clock qualification loss
is sticky and revokes retained epochs; protocol teardown continues without rebase.

Retained source media older than 500 ms retires actual packet jitter, decoded PCM
and codec history. `TIMED_DISCONTINUITY` names the new **target** epoch. No fresh
Audio/Gap is exposed until the consumer acknowledges that exact target **after**
its prior ring, DSP and RF owners actually retire; stale acknowledgments cannot
release a newer target. Private control can continue while retirement is pending.
A native reset failure stays closed until peer teardown. This timing capability
does not itself authorize mailbox access or RF.

## Protocol progress during source refusal

The same `poll_timed` slot accepts the 80-byte
`rptadv_iax2_timed_event_v2` request: set its prefix size to 80 and ABI to 2,
`request_flags` to zero for source delivery or `RPTADV_IAX2_SERVICE_ONLY`
for protocol service, and `reserved` to zero. Keep capturing the Host clock
reference before each call. Pass a pointer derived from the complete request
allocation, not a Rust reference narrowed to its 72-byte prefix.

The unchanged 160-byte descriptor does not prove record-ABI2 support.
Consumers using source-refusal service must require release `v0.1.0-alpha13`
or later (Debian package version `0.1.0~alpha13` or later) and verify a successful
SERVICE_ONLY opt-in before advertising the private timed capability. Alpha12
rejects ABI2. Do not downgrade to ABI1 after rejection to claim protocol progress
during source refusal. Unsupported versions, short records, invalid flags, or incompatible profile
activation reject before peer mutation. Opt-in requires composed PCMU/PCMA at
8 kHz, with exactly 160 bytes for each nonempty voice payload, and compatible
retained media. Ordinary peers remain generic. Once activated, the private
profile persists through later ABI1 or Rust timed delivery calls. Private TEXT
has no application event or ASL interpretation; radio key/unkey playout effects
remain ordered.

While a downstream digit or PCM suffix is refused, retain that exact host item
and call SERVICE_ONLY on the same serialized peer owner before retrying TX
retirement. It services real ACKs, reliable deadlines, and replies, with at most
64 received datagrams per turn. It returns no application source item and does
not decode or advance source positions. Actual age/clock retirement may reset
media and report a discontinuity; acknowledge its exact target only after the
host's old owners retire. Resume source delivery only after the held item is
accepted or invalidated. No second poller, independent scheduler, or host
read-ahead buffer is needed.

One existing 64-slot source queue owns early events and deferred encoded voice.
Shared ingress transfers packet ownership; dedicated receive copies only the
admitted packet. Reserve ownership before source acceptance or ACK. Pure ACKs,
duplicates, and valid pre-cutoff media need no new source slot. A 65th new item
or failed reservation is terminal before accepting that item: accepted controls
are not evicted, and neither timeout nor teardown fabricates TX completion.
Terminal failures fence source, preparation, sending, and retirement; the caller
must use normal teardown. Retryable short output retains its selected source.

Older early events and a selected direct/jitter remainder precede later source
records and radio effects. Unselected jitter packets retain ordinary not-due
and reordering behavior, so a later control may precede media not yet selected.
Original receipts and mapped births remain unchanged. The measured 64-slot
storage is 6,144 bytes; maximum admitted early-PCM payload is 40,960 bytes.
A full encoded-voice-only queue instead retains 11,008 payload bytes. These
bounds exclude existing ingress, jitter, protocol buffers, allocator bookkeeping,
and Span mappings; they are not a total per-peer RSS claim.

## Timed prepared transmission

The optional client slots `send_prepared_audio_timed` and `retire_egress` extend
the table to 160 bytes, preserving both released 136 and timed RX 144-byte prefixes.
Only these explicitly negotiated phone operations implement the transmit age
contract; ordinary numeric and independent generic prepared-send behavior remains.
The first profile is PCMU/PCMA at 8 kHz and 20 ms, exactly 160 encoded bytes/source frames.

Retire egress before its first timed send and each source discontinuity. A completed
serial local retirement returns a checked TX epoch token, independent of RX epochs.
It resets the actual encoder and cancels old local PCM eligibility. The consumer
also abandons its old staged items; their old tokens cannot send after retirement.
A failed reset stays closed until teardown. A previously committed legacy PCM full
frame remains `Pending` until real ACK or teardown: it keeps its reliable OSeq hole
while PCM retries are suppressed. Text/key/control reliability remains intact.
Successful prior UDP sends cannot be recalled; completion claims no remote ACK.

For a prepared packet, sample `elapsed_ms` **first**, then the Host reference and
the oldest contributing original PCM age. Add the remaining 500 ms age budget to
that earlier native floor, rounding down and checking overflow. Unknown/future
source age or a saturated native clock cannot qualify a packet. Keep this absolute
deadline and TX token unchanged through partial encoding, retained buffers and
`WouldBlock`. The provider rechecks the actual native deadline inside the short
account lifetime guard immediately before nonblocking UDP commit. `Expired` is
distinct from `WouldBlock`, and neither commits PCM.

Timed PCM travels only in Mini frames. Reliable full Voice frames announce codec
and timestamp with **zero PCM**, including first use, Mini wrap and timestamp
discontinuity/long silence. Lost initial markers can lose media until their reliable
retry; expired PCM is never retransmitted. Marker/control sequence ownership remains
intact. Retirements cannot claim a clean protocol shutdown merely because local
media is canceled. The independent Asterisk fixture checks both G.711 modes,
incoming/outgoing setup and actual Mini wrap; live-provider/NAT/RF acceptance remains
separate work.

The kernel contracts are documented in [Linux timestamping](https://docs.kernel.org/networking/timestamping.html)
and [timerfd](https://man7.org/linux/man-pages/man2/timerfd_create.2.html). The fixed
ancillary layout follows Linux v6.18 `__sock_recv_timestamp`: this exclusively owned
Internet UDP socket subscribes to no other ancillary records and never reads the
error queue. Missing/short records and `MSG_CTRUNC` never qualify; `MSG_TRUNC` drops
the partial datagram. IPv6 scope/flow and mapped IPv4 endpoints retain the actual
owned socket family. Tests use owned child-only syscall faults, never host clock changes.

Codec providers supply ULAW, ALAW, GSM, G.723.1, G.726 AAL2, Dialogic ADPCM,
SLIN, LPC10, G.729, Speex, iLBC, G.726, G.722, SLIN16, Speex16, and Opus.
ULAW remains the first preference. IAX iLBC uses 30 ms; 20 ms interoperability is
pending. G.723.1 sends 6.3 kb/s and accepts 5.3/6.3 kb/s. Siren7, Siren14 and G.719
are not offered.
The inbound listener applies Asterisk-compatible call tokens and product
authorization, then routes accepted calls to bounded peer queues. This is the
initial AllStarLink interoperability slice; it does not claim complete ASL3
interoperability. Source
revisions, compatibility evidence, and the required Asterisk/ASL3 source-review
policy are recorded in the
[rpt_advanced IAX2 compatibility matrix](https://github.com/cpeter1207/rpt_advanced/blob/main/doc/architecture/standalone-iax2-compatibility.md).

## Optional readiness executor

The separate `rptadv_iax2_async_descriptor_v1` capability leaves the synchronous
client/server descriptors unchanged. Check its ABI, capability, and readable
`struct_size` before using its function slots. One shared runtime can serve all
peers and listeners; no operation here belongs in an audio callback.

Configure a peer's borrowed jitter descriptor before attaching it. A successful
`peer_attach` is one-shot: only its bounded, serialized callback may access the
peer until `peer_detach` returns. The callback may request `peer_stop`, including
while the control owner is waiting in detach. Stop alone does not release peer
or callback-context ownership. Detach runs off the Tokio executor, joins the
last callback and receive task, and makes context release safe. Afterwards the
peer may only be observed for diagnostics or destroyed. Retain this DSO through
detach and retain any borrowed jitter capability/DSO through peer destruction.
Without new ingress, turns fall back to the negotiated codec's concealment
quantum. A nonempty mailbox that makes no progress waits for
readiness or that timer, avoiding a busy loop while the downstream ring is full.

`server_enable(runtime, server)` transfers a listener's receive socket/router to
Tokio; repeated enable is a no-op success. Its existing `poll` call stays on a
serialized, off-executor control owner and processes a separate 64-packet NEW
admission queue. Established packets go directly to bounded peer queues even
during slow authorization. A separate 64-command route queue acknowledges route
installation before ACCEPT is sent. Receipt timestamps are preserved through
routing; full queues drop new arrivals without blocking unrelated peers.
Raw HANGUP packets never retire routes: the peer validates them, and its released
generation is reaped after destruction, so dropped/invalid HANGUPs cannot strand
the live peer or suppress a retry.
Destroy an enabled server off-executor to stop and join its receiver. Receiver
termination marks established queues failed and wakes their owners. Registrations
and enabled listeners retain their own runtime references, so releasing the
caller's runtime handle does not invalidate them.

`peer_observe` copies jitter and real mailbox counters on the exclusive peer
owner (or after detach); control threads must consume the host's copied snapshot,
not read live jitter state concurrently. Rust listener `ingress_stats()` provides
NEW-queue occupancy/full drops and active-route count without a routing lock.

## Release integration

The library uses SONAME `librptadviax2.so.2` and client/server ABI 2.
The optional async descriptor remains ABI 1. Codec providers use neutral ABI 1.
Debian 13 release assets provide `librptadv-iax2-client2` and
`librptadv-iax2-client-dev` for amd64 and arm64. Consumers select an explicit
release tag and use the versioned dynamic library. Packages are also available
from the [shared signed APT repository](https://cpeter1207.github.io/USBRadioPlus/).

Alpha13 retains the runtime/development package names, SONAME 2 and the 160-byte
client descriptor. The new timed request is caller-sized record ABI 2, not a new
descriptor or shared-object ABI. Upgrade both packages together; the development
package requires the matching runtime version. Existing ordinary callers need no
migration. A private phone consumer needing progress during source refusal must
use the alpha13 header and package floor, perform the opt-in above, and retain
one serialized peer owner. A descriptor-size check alone is insufficient.

Generic/numeric packet-jitter buffering starts at 180 ms, with a 160 ms minimum
and a 500 ms maximum. Valid voice resumes playout after a radio-unkey event even when the
peer does not send another radio-key event.

For a private G.711 call at 8 kHz with 20 ms packets, the released
`peer_configure_jitter` operation selects 20/40/100 ms. An account with authored
minimum, initial and maximum delay can use `peer_configure_private_jitter` in
the optional async descriptor. Check that the complete function pointer is
inside `struct_size` and present before selecting an account needing this
operation. Call it on the exclusive private peer before attaching the
executor, with nondecreasing millisecond bounds. A successful call creates
one native packet jitter context using the negotiated rate. Attempts to
replace an existing context fail and retain its buffered media. Keep the
jitter DSO loaded through peer destruction.

To change bounds on a live private call, check the subsequent
`peer_set_private_jitter` slot's complete extent and pointer. Call it from
the exclusive peer owner (inside the serialized callback once attached).
A changed tuple requires a neutral jitter provider with in-place updates.
The call keeps its packet queue, decoder, source clock and media epoch.
An existing excess drains through ordinary releases and the new initial
delay applies at the next priming epoch. An unsupported or invalid change
returns a negative status and leaves the existing call's policy intact.

Validated empty voice packets do not enter audio playout. Unexpected peer
termination writes one error with the local/remote call identifiers and protocol
sequence state. Explicit local hangup and peer destruction do not log that error.
Packet contents and authentication material are not included.

Late full packets are acknowledged without repeating their events or applying
their obsolete acknowledgement credit to newer sends. A sequence
gap requests the missing frames with VNAK while the call stays connected.
Incoming VNAK requests replay retained, sent frames without changing their
normal retry limit or deadline. Call identity and acknowledgement checks still
apply. This recovery does not change packet-jitter or PCM buffering settings.

The optional async table composes a host-supplied packet-jitter descriptor; the
host retains that descriptor's dynamic library until peer destruction. Peers
configured this way may emit event `RPTADV_IAX2_EVENT_GAP` (7), whose length is an
ordered count of missing negotiated-rate source samples, not a PCM-buffer length. Forward
that count to the shared PCM ring's counted-gap operation before later PCM.
The codec first supplies its own supported concealment. Only the remaining gap
is sent to the shared ring for fallback concealment. Codec-recovered samples
are not concealed again. Unconfigured synchronous peers do not emit this event.

## Ordinary radio observations

The optional async descriptor adds two functions in `0.1.0~alpha17`.
Its version remains 1. Check the returned table size through the end of
each slot and check the function pointer before use. A shorter table
can still supply its existing operations, including ordinary jitter control.
A client that requires both radio observations must decline that mode if
either operation is unavailable.

Use the exclusive peer owner and initialize each output's `struct_size`
and `abi_version` (1). The functions return zero on success and a negative
status on failure. Never call them from the station audio callback.

- `peer_radio_ingress` reports explicit unkeys on receipt, before a delayed
  playout notification. It also reports the position, receipt age and unkey
  serial of the latest advancing original voice packet. Supply 48 bytes for
  the optional key serial. A 40-byte record contains only the voice and
  unkey fields. An absent key serial or unavailable age is `UINT64_MAX`.
- Call `peer_radio_rendered` after configuring ordinary jitter and before
  polling to enable packet tracking. Read it again directly after an
  ordinary poll to identify the original packet that supplied the decoded
  samples. A zero frame count means the poll has no qualifying packet.
  Private timed and provider-owned peers cannot opt into this operation.

Use the position and unkey serial to correlate the decoded samples with
the accepted packet. An ingress observation alone grants no authority to
key a transmitter. Concealment and replay cannot refresh the voice clock.

## Local checks

Use the pinned Debian 13 quality image. On native AMD64, run the following
targets in order in the same checkout. Keep the coverage report and its
input record together until verification and review are complete.

```sh
make quality
make platform-verify
make coverage
```

The AMD64 platform check runs the instrumented Rust suite once. The final
command verifies its report and rejects stale inputs. The ARM64 platform
check uses the native suite. Both architectures check the staged install,
the Debian packages and the independent loopback provider.

The explicit platform gate `provider-interop-check` uses the quality image's
Asterisk as a loopback-only independent provider. The C smoke consumer uses the
installed header and candidate DSO for call-token/MD5 setup, G.711 echo media,
registration, refresh, release, incoming and outgoing provider calls, hangup,
wrong-secret rejection and endpoint cleanup. Asterisk is a test tool;
the runtime library and ordinary Debian package build do not depend on a PBX.
Live-provider, NAT and radio acceptance remain unverified.

The client ABI is versioned and released as a shared object. Complete ASL3
call/session behavior and live peer interoperability remain to be verified.

## Negotiated-format inspection (alpha14)

The ABI 2 client descriptor appends an optional `negotiated_format` callback at
offset 160 (complete size 168 on the supported 64-bit platforms). Callers check
the descriptor size through that field before reading it. On the exclusive peer
owner it returns the immutable negotiated IAX wire-format bit, or zero for a null
handle. It does not poll, change receive mode, retire encoder history, or opt into
timed transmission. Linear PCM rate alone does not identify the negotiated codec.

The released 160-byte prefix and `librptadviax2.so.2` SONAME are unchanged, so
existing consumers need no migration. Consumers requiring the new query must
require alpha14 runtime/development packages. The current timed sender still
supports only PCMU/PCMA at 8 kHz with 160-frame packets, and still requires actual
completed egress retirement before use. The query is not a retirement receipt,
permission to attach phone audio, or proof of support for other timed codecs.
