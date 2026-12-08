//! `/sendimg` `/sendfile` — TUI slash commands for outbound WeChat media.
//!
//! The upload (encrypt → getuploadurl → CDN PUT → sendmessage) runs on a
//! detached thread: the command handler must stay microsecond-fast (callback
//! budget, docs/plugin-authoring.md §3). Completion is reported back as a
//! transcript notice, mirroring how `/ask` delivers a remote answer.

use std::sync::Arc;

use rpi_plugin_sdk::{CommandHandlerFn, StbString, StbStringRef};

use crate::wechat::channel::Channel;

/// Commands the plugin exposes (chained in lib.rs).
pub fn registry() -> Vec<(&'static str, &'static str, CommandHandlerFn)> {
    vec![
        (
            "sendimg",
            "发送图片到微信：/sendimg <图片路径>",
            cmd_sendimg,
        ),
        (
            "sendfile",
            "发送文件到微信：/sendfile <文件路径>",
            cmd_sendfile,
        ),
        ("sendmsg", "发送文本到微信：/sendmsg <文本>", cmd_sendmsg),
    ]
}

fn emit(out: *mut StbString, text: &str) -> i32 {
    let payload = serde_json::json!({ "kind": "message", "text": text });
    unsafe {
        *out = StbString::from_string(payload.to_string());
    }
    0
}

fn args_of(raw: StbStringRef) -> String {
    let text = unsafe { raw.as_str() }.to_string();
    serde_json::from_str::<serde_json::Value>(&text)
        .ok()
        .and_then(|value| {
            value
                .get("args")
                .and_then(|v| v.as_str())
                .map(str::to_string)
        })
        .unwrap_or(text)
}

fn mesh() -> Result<Arc<Channel>, String> {
    crate::wechat::channel::current().ok_or_else(|| "rpi-wechat 未初始化".to_string())
}

/// Pure decision for the holder hint: non-empty when ANOTHER instance holds
/// the wechat lease. Sends never touch the lease (credentials + shared
/// token suffice), so switching is always the user's explicit call.
fn holder_hint_for(owner_node: Option<&str>, self_node: &str, full_name: &str) -> String {
    match owner_node {
        Some(node) if node != self_node => {
            format!("\n（微信当前由 {full_name} 持有；要在此会话继续交互请 /use {full_name}）")
        }
        _ => String::new(),
    }
}

/// Read-only lease lookup behind [`holder_hint_for`]; empty on any error
/// (a hint must never fail the send).
fn holder_hint(mesh: &Channel) -> String {
    match mesh.mesh.lease_observer.holder("wechat") {
        Ok(Some(holder)) => holder_hint_for(
            Some(&holder.owner_node),
            mesh.node_id(),
            &holder.full_name(),
        ),
        _ => String::new(),
    }
}

extern "C" fn cmd_sendimg(
    raw: StbStringRef,
    out: *mut StbString,
    _ud: *mut std::ffi::c_void,
) -> i32 {
    run(raw, out, true)
}

extern "C" fn cmd_sendfile(
    raw: StbStringRef,
    out: *mut StbString,
    _ud: *mut std::ffi::c_void,
) -> i32 {
    run(raw, out, false)
}

extern "C" fn cmd_sendmsg(
    raw: StbStringRef,
    out: *mut StbString,
    _ud: *mut std::ffi::c_void,
) -> i32 {
    let args = args_of(raw);
    crate::wechat::channel::log(&format!("cmd /sendmsg {} chars", args.chars().count()));
    let result = match dispatch_msg(&args) {
        Ok(text) => text,
        Err(error) => format!("❌ {error}"),
    };
    emit(out, &result)
}

fn run(raw: StbStringRef, out: *mut StbString, is_image: bool) -> i32 {
    let args = args_of(raw);
    let label = if is_image { "sendimg" } else { "sendfile" };
    crate::wechat::channel::log(&format!("cmd /{label} {args:?}"));
    let result = match dispatch(&args, is_image) {
        Ok(text) => text,
        Err(error) => format!("❌ {error}"),
    };
    emit(out, &result)
}

/// Validate synchronously (cheap), then hand the upload to a worker thread.
fn dispatch(args: &str, is_image: bool) -> Result<String, String> {
    let path_text = args.trim();
    if path_text.is_empty() {
        return Err(if is_image {
            "用法：/sendimg <图片路径>".into()
        } else {
            "用法：/sendfile <文件路径>".into()
        });
    }
    let mesh = mesh()?;
    let path = crate::wechat::outbound::resolve_media_path(&mesh, path_text)?;
    if is_image {
        let ext = path
            .extension()
            .and_then(|e| e.to_str())
            .unwrap_or_default()
            .to_ascii_lowercase();
        if !matches!(ext.as_str(), "jpg" | "jpeg" | "png") {
            return Err(format!("仅支持 JPG/PNG 图片：{}", path.display()));
        }
    }
    let thread_mesh = Arc::clone(&mesh);
    let thread_path = path.display().to_string();
    let label = if is_image { "sendimg" } else { "sendfile" };
    std::thread::Builder::new()
        .name(if is_image {
            "rpi-mesh-sendimg".into()
        } else {
            "rpi-mesh-sendfile".into()
        })
        .spawn(move || {
            let outcome = send_on_worker(&thread_mesh, &thread_path, is_image);
            let notice = match outcome {
                Ok(name) => {
                    format!("✅ 已发送到微信：{name}{}", holder_hint(&thread_mesh))
                }
                Err(error) => format!("❌ 微信发送失败（{thread_path}）：{error}"),
            };
            if let Err(error) = thread_mesh.notice(&notice) {
                crate::wechat::channel::log(&format!("sendimg/sendfile notice: {error}"));
            }
        })
        .map_err(|e| e.to_string())?;
    crate::wechat::channel::log(&format!("{label}: upload deferred to worker"));
    Ok(format!(
        "⏳ 正在发送：{}{}",
        path.display(),
        holder_hint(&mesh)
    ))
}

/// The blocking half of one outbound send, mirroring the tool path: fresh
/// credentials, freshness-checked context token, one async block.
fn send_on_worker(mesh: &Arc<Channel>, path: &str, is_image: bool) -> Result<String, String> {
    let credentials = crate::wechat::state::Credentials::load(mesh.dir())
        .ok_or_else(|| "微信未登录（/wechat login）".to_string())?;
    let client = crate::wechat::ilink::IlinkClient::new(&credentials.base_url, &credentials.token)
        .map_err(|e| e.to_string())?;
    let now = rpi_mesh_core::now_ms();
    let token = crate::wechat::runtime::media_context_token(
        mesh,
        mesh.context_token().as_deref(),
        mesh.context_token_at(),
        now,
    );
    let runtime = crate::wechat::commands::tokio_lite();
    runtime
        .block_on(crate::wechat::outbound::send_media(
            mesh,
            &client,
            &credentials.user_id,
            std::path::Path::new(path),
            is_image,
            token.as_deref(),
        ))
        .map_err(|e| e.to_string())
}

/// Cap for `/sendmsg` text (chars, CJK included). Just a single-send guard;
/// larger text is rejected instead of silently chunked.
const SENDMSG_MAX_CHARS: usize = 20_000;

/// `/sendmsg <文本>`: validate synchronously, then send on a worker thread
/// (same callback-budget rule as the media commands).
fn dispatch_msg(args: &str) -> Result<String, String> {
    let text = args.trim();
    if text.is_empty() {
        return Err("用法：/sendmsg <文本>".into());
    }
    let count = text.chars().count();
    if count > SENDMSG_MAX_CHARS {
        return Err(format!(
            "文本过长（{count} 字符，上限 {SENDMSG_MAX_CHARS}）；请分段发送"
        ));
    }
    let mesh = mesh()?;
    let thread_mesh = Arc::clone(&mesh);
    let thread_text = text.to_string();
    std::thread::Builder::new()
        .name("rpi-mesh-sendmsg".into())
        .spawn(move || {
            let outcome = send_text_on_worker(&thread_mesh, &thread_text);
            let notice = match &outcome {
                Ok(()) => format!(
                    "✅ 已发送到微信：{}{}",
                    preview(&thread_text),
                    holder_hint(&thread_mesh)
                ),
                Err(error) => format!("❌ 微信发送失败：{error}"),
            };
            if let Err(error) = thread_mesh.notice(&notice) {
                crate::wechat::channel::log(&format!("sendmsg notice: {error}"));
            }
        })
        .map_err(|e| e.to_string())?;
    Ok(format!(
        "⏳ 正在发送：{}{}",
        preview(text),
        holder_hint(&mesh)
    ))
}

/// The blocking half of one outbound text send: fresh credentials, own
/// context token (freshness-checked), one async block. `send_text` retries
/// once without the token on a stale-token `-2`.
fn send_text_on_worker(mesh: &Arc<Channel>, text: &str) -> Result<(), String> {
    let credentials = crate::wechat::state::Credentials::load(mesh.dir())
        .ok_or_else(|| "微信未登录（/wechat login）".to_string())?;
    let client = crate::wechat::ilink::IlinkClient::new(&credentials.base_url, &credentials.token)
        .map_err(|e| e.to_string())?;
    let now = rpi_mesh_core::now_ms();
    let token = crate::wechat::runtime::media_context_token(
        mesh,
        mesh.context_token().as_deref(),
        mesh.context_token_at(),
        now,
    );
    let runtime = crate::wechat::commands::tokio_lite();
    runtime
        .block_on(client.send_text(&credentials.user_id, text, token.as_deref()))
        .map_err(|e| e.to_string())
}

/// One-line preview for the transcript: first 40 chars, newlines flattened.
fn preview(text: &str) -> String {
    let flat = text.replace('\n', " ");
    let mut out: String = flat.chars().take(40).collect();
    if flat.chars().count() > 40 {
        out.push('…');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_args_report_usage() {
        let image = dispatch("", true).unwrap_err();
        assert!(image.contains("/sendimg"), "got: {image}");
        let file = dispatch("   ", false).unwrap_err();
        assert!(file.contains("/sendfile"), "got: {file}");
        let msg = dispatch_msg("  ").unwrap_err();
        assert!(msg.contains("/sendmsg"), "got: {msg}");
    }

    #[test]
    fn holder_hint_only_fires_for_foreign_holders() {
        let foreign = holder_hint_for(Some("node-b"), "node-a", "beta@h2");
        assert!(foreign.contains("beta@h2"));
        assert!(foreign.contains("/use beta@h2"));
        assert!(holder_hint_for(Some("node-a"), "node-a", "alpha@h1").is_empty());
        assert!(holder_hint_for(None, "node-a", "gone").is_empty());
    }

    #[test]
    fn sendmsg_caps_length_and_previews() {
        let long = "字".repeat(SENDMSG_MAX_CHARS + 1);
        let error = dispatch_msg(&long).unwrap_err();
        assert!(error.contains("过长"), "got: {error}");
        // Exactly at the cap passes validation; in unit tests the plugin
        // channel is uninitialized, so dispatch stops there.
        let at_cap = "字".repeat(SENDMSG_MAX_CHARS);
        assert!(matches!(
            dispatch_msg(&at_cap),
            Err(error) if error.contains("未初始化")
        ));
        assert_eq!(preview("第一行\n第二行"), "第一行 第二行");
        assert!(preview(&"x".repeat(50)).ends_with('…'));
        assert_eq!(preview("短文本"), "短文本");
    }
}
