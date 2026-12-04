//! IAX2 protocol and transport components for the standalone controller.
#![deny(missing_docs)]

pub mod account;
pub mod async_driver;
#[cfg(test)]
mod async_driver_tests;
pub mod async_ffi;
pub mod authentication;
pub mod call_token;
pub mod client;
pub mod codec;
pub mod ffi;
pub mod formats;
pub mod information_elements;
pub mod ingress;
#[cfg(test)]
mod ingress_tests;
pub(crate) mod jitter;
mod linear;
pub mod media;
pub mod network;
mod playout;
pub mod protocol;
pub mod provider;
pub mod server;
pub mod session;
mod source_time;
pub mod text;

#[cfg(test)]
mod call_token_server_tests;
#[cfg(test)]
mod client_answer_tests;
#[cfg(test)]
mod client_tests;
#[cfg(test)]
mod inbound_tests;

#[cfg(test)]
mod provider_tests;

#[cfg(test)]
#[path = "../tests/support/allocation.rs"]
mod allocation_test_support;
