use serde::{Serialize, Deserialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectionState {
    Disconnected,
    TlsHandshake,
    WaitHello,
    WaitAuthResponse,
    Authenticated,
    Active,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct HelloPayload {
    pub client_node_id: String,
    pub protocol_version: u16,
    pub client_nonce: [u8; 16],
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct AuthChallengePayload {
    pub server_challenge_nonce: [u8; 16],
    pub expires_in_secs: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct AuthResponsePayload {
    pub client_node_id: String,
    pub auth_proof: [u8; 32],
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct AuthResultPayload {
    pub success: bool,
    pub message: String,
}

/// Machine-readable AuthResult error codes (B-3).
///
/// Wire layout of AuthResult: `success: bool` + `error_code: u8` + `message: string`.
pub mod auth_error {
    /// Authentication succeeded; no error.
    pub const NONE: u8 = 0;
    /// Challenge missing, already consumed, expired, or bound to another peer/session.
    pub const INVALID_CHALLENGE: u8 = 1;
    /// Challenge was valid but the HMAC auth proof did not match.
    pub const PROOF_MISMATCH: u8 = 4;
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct NodeInfoPayload {
    pub node_id: String,
    pub node_name: String,
    pub platform_id: String,
    pub protocol_version: u16,
    pub capabilities: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PingPayload {
    pub timestamp_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PongPayload {
    pub timestamp_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct DisconnectPayload {
    pub reason: String,
}
