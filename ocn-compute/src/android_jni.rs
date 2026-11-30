//! JNI entry points that run the OCN compute server inside the Android app.
//!
//! The Java side passes a writable identity directory, a node id, a UDP port and the
//! pairing token. The function blocks until the QUIC endpoint is bound, then returns a
//! JSON status string; the tokio runtime stays alive in a global slot until `stopServer`.

use std::path::Path;
use std::sync::{Arc, Mutex};

use jni::objects::{JClass, JString};
use jni::sys::{jint, jstring};
use jni::JNIEnv;
use ocn_core::identity::NodeIdentity;
use ocn_core::{platform_id, QuicTransport, Transport};

use crate::server::TaskServer;

static RUNTIME: Mutex<Option<tokio::runtime::Runtime>> = Mutex::new(None);

fn ok_json(node_id: &str, fingerprint: &str, port: u16) -> String {
    format!(
        "{{\"ok\":true,\"node_id\":\"{}\",\"fingerprint\":\"{}\",\"port\":{}}}",
        escape(node_id),
        escape(fingerprint),
        port
    )
}

fn error_json(message: &str) -> String {
    format!("{{\"ok\":false,\"error\":\"{}\"}}", escape(message))
}

fn escape(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace(['\r', '\n'], " ")
}

fn java_string(env: &JNIEnv<'_>, value: String) -> jstring {
    match env.new_string(value) {
        Ok(output) => output.into_raw(),
        Err(_) => std::ptr::null_mut(),
    }
}

fn run_server(
    identity_dir: &str,
    node_id: &str,
    port: u16,
    pairing_token: &str,
) -> anyhow::Result<String> {
    {
        let slot = RUNTIME.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if slot.is_some() {
            anyhow::bail!("compute server is already running");
        }
    }

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    let setup = runtime.block_on(async {
        let identity = NodeIdentity::load_or_generate(node_id, Path::new(identity_dir))?;
        let transport = QuicTransport::new(
            identity.clone(),
            None,
            pairing_token.to_string(),
            "OCN-Android-Node".to_string(),
            platform_id(),
            port,
            vec!["compute".to_string()],
        );
        let mut incoming = transport
            .start_server(&format!("0.0.0.0:{port}"))
            .await?;
        let server = Arc::new(TaskServer::new(node_id));
        tokio::spawn(async move {
            while let Some((_packet, handle)) = incoming.recv().await {
                let server = Arc::clone(&server);
                tokio::spawn(async move {
                    if let Some(connection) = handle.as_quic() {
                        server.serve_connection(connection).await;
                    }
                });
            }
        });
        Ok::<String, anyhow::Error>(identity.fingerprint)
    });

    match setup {
        Ok(fingerprint) => {
            *RUNTIME
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(runtime);
            Ok(ok_json(node_id, &fingerprint, port))
        }
        Err(error) => {
            runtime.shutdown_background();
            Err(error)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_org_opencompute_network_OcnComputeNode_startServer<'local>(
    mut env: JNIEnv<'local>,
    _class: JClass<'local>,
    identity_dir: JString<'local>,
    node_id: JString<'local>,
    port: jint,
    pairing_token: JString<'local>,
) -> jstring {
    let identity_dir: String = match env.get_string(&identity_dir) {
        Ok(value) => value.into(),
        Err(error) => return java_string(&env, error_json(&format!("identity dir: {error}"))),
    };
    let node_id: String = match env.get_string(&node_id) {
        Ok(value) => value.into(),
        Err(error) => return java_string(&env, error_json(&format!("node id: {error}"))),
    };
    let pairing_token: String = match env.get_string(&pairing_token) {
        Ok(value) => value.into(),
        Err(error) => return java_string(&env, error_json(&format!("token: {error}"))),
    };
    if !(1..=65535).contains(&port) {
        return java_string(&env, error_json("port must be 1..=65535"));
    }

    match run_server(&identity_dir, &node_id, port as u16, &pairing_token) {
        Ok(status) => java_string(&env, status),
        Err(error) => java_string(&env, error_json(&error.to_string())),
    }
}

#[no_mangle]
pub extern "system" fn Java_org_opencompute_network_OcnComputeNode_stopServer<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
) -> jstring {
    let runtime = RUNTIME
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .take();
    match runtime {
        Some(runtime) => {
            runtime.shutdown_background();
            java_string(&env, "{\"ok\":true,\"stopped\":true}".to_string())
        }
        None => java_string(&env, "{\"ok\":true,\"stopped\":false}".to_string()),
    }
}
