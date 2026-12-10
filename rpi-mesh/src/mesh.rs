//! Per-load mesh state: identity, store handle, runtime-action bridge, worker
//! coordination.
//!
//! One `Mesh` exists per loaded plugin instance. `/reload` loads a fresh copy of
//! the dylib, so `install` replacing the previous value is normal; the previous
//! worker is told to stop first and its epoch becomes stale in the store, which
//! fences any straggling write.

use std::collections::HashMap;
use std::ffi::c_void;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicPtr, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

use rpi_mesh_core::api::MeshStore;
use rpi_mesh_core::config::{self, MeshConfig};
use rpi_mesh_core::names;
use rpi_mesh_core::now_ms;
use rpi_mesh_core::paths;
use rpi_mesh_core::protocol::{EnvelopeKind, MAX_TEXT_BYTES};
use rpi_mesh_core::roles::{self, Role};
use rpi_mesh_core::store::{InstanceRecord, InstanceView};
use rpi_plugin_sdk::callbacks::OwnedString;
use rpi_plugin_sdk::{PluginApi, RuntimeActionFn, RuntimeActionId, StbString, StbStringRef};

/// How long an instance is considered alive without a heartbeat.
/// Presence visibility window. Heartbeat is 3s; three missed beats means
/// the instance is gone. This governs BOTH the listing filter and the
/// prune/reap window — a cross-machine instance that exits disappears from
/// /instances within ~10s (pid-reaping cannot help across hosts).
pub const ALIVE_MS: i64 = 10_000;

#[derive(Debug, Clone)]
pub struct ReplyOutcome {
    pub ok: bool,
    pub text: String,
    pub at: i64,
}

/// Session facts refreshed from `GetExecutionContext`.
#[derive(Debug, Clone, Default)]
pub struct SessionSnapshot {
    pub session_id: Option<String>,
    pub model: Option<String>,
    pub cwd: Option<String>,
}

pub struct Shutdown {
    flag: AtomicBool,
    lock: Mutex<()>,
    signal: Condvar,
}

impl Shutdown {
    fn new() -> Self {
        Self {
            flag: AtomicBool::new(false),
            lock: Mutex::new(()),
            signal: Condvar::new(),
        }
    }

    pub fn request(&self) {
        self.flag.store(true, Ordering::SeqCst);
        self.signal.notify_all();
    }

    pub fn requested(&self) -> bool {
        self.flag.load(Ordering::SeqCst)
    }

    /// Sleep up to `timeout`, waking early on shutdown.
    pub fn wait(&self, timeout: Duration) {
        let guard = self.lock.lock().unwrap_or_else(|p| p.into_inner());
        let (_guard, _timeout) = self
            .signal
            .wait_timeout_while(guard, timeout, |_| !self.requested())
            .unwrap_or_else(|p| p.into_inner());
    }

    pub fn wake(&self) {
        self.signal.notify_all();
    }
}

pub struct Mesh {
    pub dir: PathBuf,
    pub config: MeshConfig,
    /// How this process participates in the mesh ([`roles`]). Detected once
    /// at install from the rpi argv contract; drives listing, routing and
    /// channel eligibility. ACP hosts are a special case ([`Self::acp_host`]):
    /// they keep the bridge for outbound sends but never register.
    pub role: Role,
    /// Whether this process is an ACP host (`rpi --acp`): a stdio protocol
    /// bridge owning no agent lane. Detected once at install, next to the
    /// role; an ACP host never registers and never runs the mailbox.
    pub acp_host: bool,
    /// The switchable store proxy: mode switches reroute the inner
    /// implementation without touching this Arc (see Backends).
    pub store: Arc<rpi_mesh_core::store::SwitchableStore>,
    /// Read-only lease surface (rpi_mesh_core::lease). The mesh never claims.
    pub lease_observer: rpi_mesh_core::lease::LeaseObserver,
    pub(crate) backend: Mutex<Option<crate::backends::Backends>>,
    pub host: String,
    pub node_id: String,
    pub epoch: String,
    pub pid: u32,
    pub started_at: i64,
    pub sessions: Mutex<SessionSnapshot>,
    name: Mutex<String>,
    busy: AtomicBool,
    registered: AtomicBool,
    bridge: AtomicPtr<c_void>,
    action_fn: RuntimeActionFn,
    host_free: rpi_plugin_sdk::FreeStringFn,
    shutdown: Shutdown,
    worker: Mutex<Option<std::thread::JoinHandle<()>>>,
    /// Raw handle to this load's own `Arc<Mesh>` (one process-lifetime refcount
    /// handed out at install). The host passes it back verbatim as the
    /// `user_data` of our lifecycle and event callbacks, letting them address
    /// THIS load — not whatever load is currently installed. With two loads
    /// alive during a `/reload` (the fresh one already initialized while the
    /// old one's shutdown still runs on the host's async plugin-shutdown
    /// thread), a callback that resolved `current()` would shut down the NEW
    /// load's worker/backends and unregister its presence: the reloaded
    /// instance then stops heartbeating, is pruned after ALIVE_MS and shows
    /// up as 「没有登记的实例」.
    self_raw: AtomicPtr<c_void>,
    pub replies: Mutex<HashMap<String, ReplyOutcome>>,
    pub last_error: Mutex<Option<String>>,
    /// Log-throttle state for [`Self::record_error`]: (last message, last
    /// logged instant, backoff step 0..=5).
    error_log: Mutex<(Option<String>, Instant, u8)>,
    /// Capabilities this process can serve, published with every heartbeat.
    /// Written by channel modules at bootstrap (e.g. wechat writes
    /// `{"wechat":{"userId":"…"}}` when credentials exist). Presence rows
    /// carry it so `/use` can verify a target BEFORE handing a channel over.
    pub channel_capabilities: Mutex<serde_json::Value>,
}

static CURRENT: OnceLock<Mutex<Option<Arc<Mesh>>>> = OnceLock::new();

fn cell() -> &'static Mutex<Option<Arc<Mesh>>> {
    CURRENT.get_or_init(|| Mutex::new(None))
}

/// The mesh for the currently loaded plugin instance, if any.
pub fn current() -> Option<Arc<Mesh>> {
    cell().lock().unwrap_or_else(|p| p.into_inner()).clone()
}

/// Build the mesh and make it current. Any previous worker is stopped first.
pub fn install(api: &PluginApi) -> Result<Arc<Mesh>, String> {
    let mesh = Arc::new(Mesh::new(api)?);
    let previous = {
        let mut slot = cell().lock().unwrap_or_else(|p| p.into_inner());
        slot.replace(Arc::clone(&mesh))
    };
    // One process-lifetime refcount whose raw pointer the host hands back to
    // this load's lifecycle/event callbacks as `user_data` (see `self_raw`).
    let raw = Arc::into_raw(Arc::clone(&mesh)) as *mut c_void;
    mesh.self_raw.store(raw, Ordering::Release);
    if let Some(previous) = previous {
        // Stop the previous load's worker AND its backends right away. The
        // worker stop alone is not enough: a previous HOST-intent load keeps
        // the relay port bound until `finish_shutdown` → `stop_backends`, and
        // the host may drop the old plugin long after the fresh one is
        // installed (observed on rpi 0.25.0: the stale serve thread held
        // :8085 for days, so every post-reload load logged "port busy →
        // degraded to guest" and never upgraded back). The port must be free
        // before this load's `Backends::start` binds it.
        previous.request_shutdown();
        previous.request_stop_backends();
    }
    Ok(mesh)
}

/// The raw `user_data` this load registers its lifecycle/event callbacks
/// with: a stable pointer to this load's own `Arc<Mesh>` allocation.
pub fn self_ptr(mesh: &Arc<Mesh>) -> *mut c_void {
    mesh.self_raw.load(Ordering::Acquire)
}

/// Borrow the `Arc<Mesh>` a host callback was registered with, WITHOUT
/// consuming its refcount: the pointer outlives every callback (it is the
/// install-time, process-lifetime reference), so callbacks may only peek.
/// The returned guard derefs to the `Arc`; dropping it does not decrement.
///
/// # Safety contract
/// `ptr` must be a pointer returned by [`self_ptr`] (the host passes
/// `user_data` back verbatim), and the dylib must still be mapped — both
/// guaranteed by the host's callback protocol.
pub fn borrow_raw(ptr: *mut c_void) -> Option<std::mem::ManuallyDrop<Arc<Mesh>>> {
    if ptr.is_null() {
        return None;
    }
    // SAFETY: per the contract above the pointer came from `Arc::into_raw`
    // of a live `Arc<Mesh>`; ManuallyDrop keeps the refcount intact.
    Some(unsafe { std::mem::ManuallyDrop::new(Arc::from_raw(ptr as *const Mesh)) })
}

/// Remove `mesh` from the global slot, but ONLY if it is still the installed
/// load. A `/reload` can overlap this load's shutdown with the next load's
/// init, and the next load must not be retired by an older shutdown.
pub fn retire_current(mesh: &Arc<Mesh>) {
    let mut slot = cell().lock().unwrap_or_else(|p| p.into_inner());
    if slot
        .as_ref()
        .is_some_and(|current| Arc::ptr_eq(current, mesh))
    {
        *slot = None;
    }
}

impl Mesh {
    fn new(api: &PluginApi) -> Result<Self, String> {
        let dir = paths::mesh_dir().map_err(|e| e.to_string())?;
        paths::ensure_private_dir(&dir).map_err(|e| e.to_string())?;
        paths::ensure_private_dir(&paths::log_dir(&dir)).map_err(|e| e.to_string())?;

        let (config, warnings) = config::load(&dir).map_err(|e| e.to_string())?;
        for warning in warnings {
            log(&warning);
        }

        let backends =
            crate::backends::Backends::start(&dir, &config).map_err(|e| e.to_string())?;
        let store = Arc::clone(&backends.proxy);
        let lease_observer =
            rpi_mesh_core::lease::LeaseObserver::new(Arc::clone(&store) as Arc<dyn MeshStore>);
        let host = detect_host();
        let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
        let pid = std::process::id();
        let name = config.resolved_name(&cwd);
        let role = roles::detect();
        let acp_host = std::env::args().any(|arg| arg == "--acp");

        Ok(Self {
            dir,
            config,
            store,
            lease_observer,
            backend: Mutex::new(Some(backends)),
            host: host.clone(),
            role,
            acp_host,
            node_id: names::node_id(&host, &cwd, pid),
            epoch: uuid::Uuid::new_v4().to_string(),
            pid,
            started_at: now_ms(),
            sessions: Mutex::new(SessionSnapshot {
                cwd: Some(cwd.to_string_lossy().to_string()),
                ..Default::default()
            }),
            name: Mutex::new(name),
            busy: AtomicBool::new(false),
            registered: AtomicBool::new(false),
            bridge: AtomicPtr::new(api.user_data),
            action_fn: api.runtime_action,
            host_free: api.free_string,
            shutdown: Shutdown::new(),
            worker: Mutex::new(None),
            self_raw: AtomicPtr::new(std::ptr::null_mut()),
            replies: Mutex::new(HashMap::new()),
            last_error: Mutex::new(None),
            error_log: Mutex::new((None, Instant::now(), 0)),
            channel_capabilities: Mutex::new(serde_json::json!({})),
        })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn name(&self) -> String {
        self.name.lock().unwrap_or_else(|p| p.into_inner()).clone()
    }

    pub fn set_name(&self, name: impl Into<String>) {
        *self.name.lock().unwrap_or_else(|p| p.into_inner()) = name.into();
    }

    pub fn registered(&self) -> bool {
        self.registered.load(Ordering::Acquire)
    }

    /// Register presence synchronously.
    ///
    /// Doing this inside `register` (not on the worker thread) removes a real
    /// race: a process that exits right after startup — a bad `--model`, a
    /// failed provider — must still have announced itself, and tests should not
    /// depend on the worker winning a scheduling race.
    pub fn register_presence(&self) -> Result<(), String> {
        // An ACP host owns no agent lane — it is a stdio protocol bridge whose
        // sessions live in child processes. It can never answer a message, so
        // it never joins the presence table (outbound `mesh_send` etc. keep
        // working through the runtime-action bridge below).
        if self.acp_host() {
            return Ok(());
        }
        if self.registered() {
            return Ok(());
        }
        let now = now_ms();
        let record = self.record(now);
        let registered = self
            .store
            .register_instance(&record, ALIVE_MS)
            .map_err(|e| e.to_string())?;
        if registered.renamed {
            log(&format!(
                "name {} is taken on {}; using {}",
                self.name(),
                self.host,
                registered.name
            ));
        }
        log(&format!(
            "registered {} ({}) in {}",
            registered.name,
            self.node_id,
            self.dir.display()
        ));
        self.set_name(registered.name);
        self.registered.store(true, Ordering::Release);
        Ok(())
    }

    /// Re-run presence registration even though this load already registered
    /// once. Used by the worker's heal path when the host-side store pruned
    /// our row (relay outage / host restart): `register_presence` early-returns
    /// on the `registered` flag, which would silently no-op the heal.
    pub fn reregister_presence(&self) -> Result<(), String> {
        self.registered.store(false, Ordering::Release);
        self.register_presence()
    }

    pub fn label(&self) -> String {
        format!("{}@{}", self.name(), self.host)
    }

    /// Whether this process is an ACP host: a stdio protocol bridge (`rpi
    /// --acp`) that owns no agent lane. Such a process never registers
    /// presence and never runs the mailbox — the mesh stays silent except
    /// for outbound sends. Session children spawned by the adapter (`--mode
    /// rpc --session-id`) are regular session participants, not hosts.
    ///
    /// NOTE: today's `rpi` host has no `--acp` flag — its ACP shape is an
    /// extension declaring `ownsStdio` (and that extension process still has
    /// a lane). This detection is for the upstream `packages/rpi-acp`
    /// adapter, which launches `rpi --acp` (unknown long flags land in the
    /// host's `unknown_flags`, so the run still starts). Until that adapter
    /// ships, this is dormant, harmlessly false.
    pub fn acp_host(&self) -> bool {
        self.acp_host
    }

    pub fn bridge_ptr(&self) -> *mut c_void {
        self.bridge.load(Ordering::Acquire)
    }

    pub fn busy(&self) -> bool {
        self.busy.load(Ordering::Acquire)
    }

    /// Raw atomic handle for channel event handlers that flip busy directly.
    pub fn busy_atomic(&self) -> &AtomicBool {
        &self.busy
    }

    pub fn set_busy(&self, busy: bool) {
        self.busy.store(busy, Ordering::Release);
    }

    pub fn shutdown(&self) -> &Shutdown {
        &self.shutdown
    }

    pub fn request_shutdown(&self) {
        self.shutdown.request();
    }

    pub fn text_limit(&self) -> usize {
        MAX_TEXT_BYTES.min(self.config.limits.max_text_bytes.max(1024))
    }

    pub fn inbox_batch(&self) -> i64 {
        self.config.limits.inbox_batch.max(1)
    }

    pub fn session_snapshot(&self) -> SessionSnapshot {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    pub fn update_sessions(&self, snapshot: SessionSnapshot) {
        *self.sessions.lock().unwrap_or_else(|p| p.into_inner()) = snapshot;
    }

    /// Call a host runtime action with the live bridge handle.
    pub fn action(
        &self,
        action: RuntimeActionId,
        args: serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        let bridge = self.bridge_ptr();
        if bridge.is_null() {
            return Err("no runtime bridge (plugin not registered?)".to_string());
        }
        let payload = args.to_string();
        let mut out = StbString::empty();
        let rc = (self.action_fn)(
            action as u32,
            StbStringRef::from_str(&payload),
            &mut out,
            bridge,
        );
        // The host produced this string: reclaim it with the host's free.
        let owned = unsafe { OwnedString::from_raw(out, Some(self.host_free)) };
        let text = owned.to_string_lossy();
        if rc != 0 {
            return Err(if text.is_empty() {
                format!("runtime action {action:?} failed")
            } else {
                text
            });
        }
        if text.trim().is_empty() {
            return Ok(serde_json::Value::Null);
        }
        serde_json::from_str(&text).map_err(|e| format!("invalid action result: {e}"))
    }

    /// Feed text into this instance's agent lane.
    /// Drive a run from a user-text message and wait for the outcome.
    ///
    /// The host's `SendUserMessage` returns the run result synchronously
    /// (`status: completed|aborted|...` plus the final text when completed),
    /// which makes the whole `pending`-queue + `MessageEnd`-guessing reply
    /// path obsolete for correlated asks: the answer IS the return value.
    /// `Ok(None)` text means the message was queued (`steer` behind an
    /// active run) or appended without a run — the caller decides whether
    /// that is acceptable.
    pub fn send_user_message_outcome(
        &self,
        text: &str,
        deliver_as: Option<&str>,
    ) -> Result<serde_json::Value, String> {
        let mut args = serde_json::json!({ "text": text, "triggerTurn": true });
        if let Some(deliver_as) = deliver_as {
            args["deliverAs"] = serde_json::json!(deliver_as);
        }
        self.action(RuntimeActionId::SendUserMessage, args)
    }

    pub fn send_user_message(&self, text: &str, deliver_as: Option<&str>) -> Result<(), String> {
        let mut args = serde_json::json!({ "text": text, "triggerTurn": true });
        if let Some(deliver_as) = deliver_as {
            args["deliverAs"] = serde_json::json!(deliver_as);
        }
        self.action(RuntimeActionId::SendUserMessage, args)
            .map(|_| ())
    }

    /// Show text in the transcript without running the model.
    pub fn notice(&self, text: &str) -> Result<(), String> {
        self.action(
            RuntimeActionId::SendMessage,
            serde_json::json!({
                "message": {
                    "customType": "rpi-mesh",
                    "content": text,
                    "display": true,
                },
                "options": { "triggerTurn": false }
            }),
        )
        .map(|_| ())
    }

    pub fn set_status(&self, value: &str) {
        let _ = self.action(
            RuntimeActionId::SetStatus,
            serde_json::json!({ "key": "mesh", "value": value }),
        );
    }

    /// The store as a trait object, for callers that need `Arc<dyn MeshStore>`.
    pub fn store_dyn(&self) -> Arc<dyn MeshStore> {
        Arc::clone(&self.store) as Arc<dyn MeshStore>
    }

    /// Record an error: always into `last_error`, but LOG it only when it
    /// changes or after a growing backoff. A relay outage otherwise floods
    /// mesh.log (heartbeat every 3 s + mailbox every 300 ms, one identical
    /// line each): first occurrence logs immediately, a repeating identical
    /// message logs at 1s, 2s, 5s, 15s, then every 30 s.
    pub fn record_error(&self, message: impl Into<String>) {
        let message = message.into();
        let mut state = self.error_log.lock().unwrap_or_else(|p| p.into_inner());
        let now = Instant::now();
        let (last_message, last_at, step) = &*state;
        let same = last_message.as_deref() == Some(message.as_str());
        let elapsed = now.checked_duration_since(*last_at).unwrap_or_default();
        let backoff = match step {
            0 => Duration::ZERO,
            1 => Duration::from_secs(1),
            2 => Duration::from_secs(2),
            3 => Duration::from_secs(5),
            4 => Duration::from_secs(15),
            _ => Duration::from_secs(30),
        };
        if !same || elapsed >= backoff {
            log(&format!("error: {message}"));
            let next_step = if same { (*step).min(5) + 1 } else { 1 };
            *state = (Some(message.clone()), now, next_step);
        }
        drop(state);
        *self.last_error.lock().unwrap_or_else(|p| p.into_inner()) = Some(message);
    }

    /// Publish a channel capability (e.g. wechat credentials fingerprint).
    /// Merged into the presence row on every heartbeat.
    pub fn set_channel_capability(&self, capability: &str, detail: serde_json::Value) {
        let mut caps = self
            .channel_capabilities
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if detail.is_null() {
            if let Some(obj) = caps.as_object_mut() {
                obj.remove(capability);
            }
        } else {
            caps[capability] = detail;
        }
    }

    /// Live instances, filtered to the roles the user can act on (see
    /// [`roles::Role::listed`]). The single universe behind `/instances`,
    /// selectors, `/use`, `/start` and `/stop`.
    pub fn instances(&self, now: i64) -> Result<Vec<InstanceView>, String> {
        let all = self
            .store
            .list_instances_alive(now, ALIVE_MS)
            .map_err(|e| e.to_string())?;
        Ok(all
            .into_iter()
            .filter(|i| roles::Role::parse(&i.role).listed())
            .collect())
    }

    /// Resolve a target by node-id prefix, exact name, base name, or unique prefix.
    ///
    /// Name, label and row-number forms only match LISTED instances (the same
    /// universe `/instances` shows — see [`roles::Role::listed`]); a hidden
    /// worker is reachable only by its full node id, so a stale name can
    /// never silently route into an ephemeral process.
    pub fn resolve_target(&self, query: &str) -> Result<InstanceView, String> {
        let query = query.trim();
        if query.is_empty() {
            return Err("target is empty".into());
        }
        let all = self
            .store
            .list_instances_alive(now_ms(), ALIVE_MS)
            .map_err(|e| e.to_string())?;
        resolve_from_live_set(&all, query)
    }

    /// Move the wechat lease to `target` — shared by `/use` and the selector.
    pub fn switch_lease_to(&self, target: &InstanceView) -> Result<String, String> {
        // Self hand-off: only a no-op when THIS instance really holds the
        // channel. Otherwise it means "take the channel back for me" — a
        // perfectly legal request after another instance grabbed the lease —
        // which the old code refused with a false "already here" message.
        // Check the store, not the argument.
        if target.node_id == self.node_id {
            let now = now_ms();
            let mine = self
                .lease_observer
                .holder("wechat")
                .ok()
                .flatten()
                .is_some_and(|h| h.owner_node == self.node_id && h.expires_at > now);
            if mine {
                return Ok(format!(
                    "微信接管已在本实例（{}），无需切换",
                    target.label()
                ));
            }
            // Fall through: assign to ourselves. Bumps the generation, fences
            // the remote holder, and this machine's watcher starts the bridge
            // on the lease-change signal.
        }
        let admin = rpi_mesh_core::lease::LeaseAdmin::new(
            Arc::clone(&self.store) as Arc<dyn MeshStore>,
            self.config.lease.ttl_ms(),
        );
        let generation = admin.assign_to("wechat", target, now_ms())?;
        Ok(format!(
            "微信接管已切换到 {}{}（generation {generation}）",
            target.label(),
            if target.node_id == self.node_id {
                "（本实例）"
            } else {
                ""
            }
        ))
    }

    /// Presence record for the store, built from the current session snapshot.
    pub fn record(&self, last_seen: i64) -> InstanceRecord {
        let snapshot = self.session_snapshot();
        let channels = self
            .channel_capabilities
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        InstanceRecord {
            node_id: self.node_id.clone(),
            name: self.name(),
            host: self.host.clone(),
            pid: self.pid,
            cwd: snapshot.cwd.unwrap_or_default(),
            role: self.role.as_str().to_string(),
            channels,
            epoch: self.epoch.clone(),
            session_id: snapshot.session_id,
            title: None,
            model: snapshot.model,
            busy: self.busy(),
            started_at: self.started_at,
            last_seen,
        }
    }

    /// Rename this instance. Uniqueness/collision rules are the store's, so the
    /// returned name may carry a `-<pid>` suffix.
    pub fn rename(&self, name: &str) -> Result<String, String> {
        let mut record = self.record(now_ms());
        record.name = name.to_string();
        let registered = self
            .store
            .register_instance(&record, ALIVE_MS)
            .map_err(|e| e.to_string())?;
        self.set_name(registered.name.clone());
        Ok(registered.name)
    }

    /// Human-readable `/instances` output, shared by the tool and the command.
    pub fn format_instances(&self, now: i64) -> Result<String, String> {
        let instances = self.instances(now)?;
        let holder = self
            .lease_observer
            .holder("wechat")
            .map_err(|e| e.to_string())?
            .filter(|h| h.expires_at > now);
        let holder_node = holder.as_ref().map(|h| h.owner_node.clone());
        let viewer = rpi_mesh_core::render::RenderContext {
            viewer_node_id: &self.node_id,
            wechat_holder_node: holder_node.as_deref(),
            remote: self.config.remote.role.is_some(),
        };
        let holder_triple = holder.map(|h| (h.owner_name, h.generation, h.expires_at));
        Ok(rpi_mesh_core::render::render_instances_text(
            &instances,
            &viewer,
            now,
            holder_triple,
        ))
    }

    /// Send an envelope to a resolved target (self-targets short-circuit).
    pub fn deliver(&self, envelope: rpi_mesh_core::protocol::Envelope) -> Result<(), String> {
        if envelope.to_node == self.node_id {
            return self.deliver_local(envelope);
        }
        self.store
            .send_envelope(&envelope)
            .map(|_| ())
            .map_err(|e| e.to_string())
    }

    fn deliver_local(&self, envelope: rpi_mesh_core::protocol::Envelope) -> Result<(), String> {
        match envelope.kind {
            EnvelopeKind::Text => {
                let text = envelope.text.unwrap_or_default();
                self.send_user_message(&text, None)
            }
            EnvelopeKind::Cmd => Err("a command cannot target the originating instance".into()),
            EnvelopeKind::Reply => {
                self.answer_reply(
                    &envelope.correlation.unwrap_or_default(),
                    ReplyOutcome {
                        ok: envelope.ok.unwrap_or(true),
                        text: envelope.text.unwrap_or_default(),
                        at: now_ms(),
                    },
                );
                Ok(())
            }
            EnvelopeKind::Notice => self.notice(&envelope.text.unwrap_or_default()),
            // Assign/unassign are display-only; the mesh plugin in the same
            // process shows the notice via its worker mailbox instead.
            EnvelopeKind::Assign | EnvelopeKind::Unassign => Ok(()),
        }
    }

    /// Register interest in a correlated reply *before* sending the request.
    ///
    /// `at == 0` marks the slot as still pending; without it a fast reply would
    /// look like an unsolicited message and be surfaced as a notice instead of
    /// reaching the waiting tool.
    pub fn expect_reply(&self, correlation: &str) {
        self.replies
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(
                correlation.to_string(),
                ReplyOutcome {
                    ok: false,
                    text: String::new(),
                    at: 0,
                },
            );
    }

    /// Take an answered reply, leaving a pending slot in place.
    pub fn take_reply(&self, correlation: &str) -> Option<ReplyOutcome> {
        let mut replies = self.replies.lock().unwrap_or_else(|p| p.into_inner());
        match replies.get(correlation) {
            Some(outcome) if outcome.at != 0 => replies.remove(correlation),
            Some(_) => None,
            None => None,
        }
    }

    /// Deliver an answer to a waiting slot. Returns false when nobody waits.
    pub fn answer_reply(&self, correlation: &str, outcome: ReplyOutcome) -> bool {
        let mut replies = self.replies.lock().unwrap_or_else(|p| p.into_inner());
        match replies.get_mut(correlation) {
            Some(slot) => {
                *slot = outcome;
                true
            }
            None => false,
        }
    }

    /// Drop a pending slot (timeout/cancel) and reap answered-but-unread ones.
    pub fn forget_reply(&self, correlation: &str) {
        self.replies
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(correlation);
    }

    pub fn start_worker(self: &Arc<Self>) {
        let mesh = Arc::clone(self);
        let handle = std::thread::Builder::new()
            .name("rpi-mesh".into())
            .spawn(move || crate::worker::run(mesh))
            .ok();
        *self.worker.lock().unwrap_or_else(|p| p.into_inner()) = handle;
    }

    /// Where this node's rows live (`local …`, `relay …`, `client …`).
    pub fn backend_description(&self) -> String {
        self.backend
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .map(|backend| backend.description.clone())
            .unwrap_or_else(|| "closed".to_string())
    }

    /// Signal the backends to stop without joining (safe to call from any
    /// thread, including `install()` on the host's init path — see the
    /// previous-load handling there). Joining stays in [`Self::stop_backends`].
    pub fn request_stop_backends(&self) {
        if let Some(backend) = self
            .backend
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
        {
            backend.request_stop();
        }
    }

    /// Stop the tunnel/relay threads that back this node.
    pub fn stop_backends(&self) {
        if let Some(mut backend) = self
            .backend
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
        {
            backend.shutdown();
        }
    }

    /// Stop and join the worker (bounded by the caller's timeout).
    pub fn stop_worker(&self) {
        self.request_shutdown();
        let handle = self.worker.lock().unwrap_or_else(|p| p.into_inner()).take();
        if let Some(handle) = handle {
            let _ = handle.join();
        }
    }
}

/// Resolve a query against the raw live set (store order). Split out of
/// [`Mesh::resolve_target`] for tests: the split-universe contract lives
/// here — row numbers, names and labels anchor to the LISTED rows (what
/// `/instances` shows) while a node-id prefix still reaches hidden workers.
fn resolve_from_live_set(all: &[InstanceView], query: &str) -> Result<InstanceView, String> {
    if all.is_empty() {
        return Err("no other rpi instance is running".into());
    }
    let listed: Vec<&InstanceView> = all
        .iter()
        .filter(|i| roles::Role::parse(&i.role).listed())
        .collect();
    if listed.is_empty() {
        return Err("no other rpi instance is running".into());
    }
    // Number: the row number shown by /instances (same list order).
    if let Ok(number) = query.parse::<usize>() {
        if number == 0 {
            return Err("编号从 1 开始（见 /instances）".into());
        }
        return listed
            .get(number - 1)
            .map(|view| (*view).clone())
            .ok_or_else(|| {
                format!(
                    "没有编号为 {number} 的实例；当前列表见 /instances（共 {} 行）",
                    listed.len()
                )
            });
    }
    // Node-id prefix reaches ANY live role, listed or not — the escape
    // hatch for tooling that holds an exact id.
    let by_id: Vec<&InstanceView> = all
        .iter()
        .filter(|i| i.node_id.starts_with(query))
        .collect();
    if by_id.len() == 1 {
        return Ok(by_id[0].clone());
    }
    let labels: Vec<String> = listed
        .iter()
        .map(|i| format!("{}@{}", i.name, i.host))
        .collect();
    // Try the full `name@host` label first.
    if let Some(index) = labels.iter().position(|l| l == query) {
        return Ok(listed[index].clone());
    }
    let names: Vec<&str> = listed.iter().map(|i| i.name.as_str()).collect();
    match names::resolve(query, names.iter().copied()) {
        Ok(Some(index)) => Ok(listed[index].clone()),
        Ok(None) | Err(_) => {
            // Fallback: the query may come from a Tab completion frame
            // captured before the target restarted (its name gained a
            // -<pid> suffix). Match on the base name (suffix stripped),
            // requiring a unique hit.
            let query_base = names::base_name(query);
            let base_matches: Vec<&InstanceView> = listed
                .iter()
                .copied()
                .filter(|i| names::base_name(&i.name) == query_base)
                .collect();
            match base_matches.len() {
                1 => Ok(base_matches[0].clone()),
                _ => Err(format!(
                    "no instance matches {query:?}; running: {}",
                    labels.join(", ")
                )),
            }
        }
    }
}

/// Append a line to `logs/mesh.log` (5 MB rotation) and, when `RPI_MESH_DEBUG=1`,
/// to stderr.
pub fn log(message: &str) {
    let line = format!("{} [{}] {message}\n", now_ms(), std::process::id());
    if std::env::var("RPI_MESH_DEBUG").ok().as_deref() == Some("1") {
        eprint!("rpi-mesh: {line}");
    }
    let Ok(dir) = paths::mesh_dir() else {
        return;
    };
    let dir = paths::log_dir(&dir);
    let _ = std::fs::create_dir_all(&dir);
    let path = dir.join("mesh.log");
    if let Ok(metadata) = std::fs::metadata(&path) {
        if metadata.len() > 5 * 1024 * 1024 {
            let _ = std::fs::rename(&path, dir.join("mesh.log.1"));
        }
    }
    use std::io::Write;
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
    {
        let _ = file.write_all(line.as_bytes());
    }
}

/// Best-effort hostname without an extra dependency.
pub fn detect_host() -> String {
    for key in ["RPI_MESH_HOST", "HOSTNAME", "HOST", "COMPUTERNAME"] {
        if let Ok(value) = std::env::var(key) {
            let value = value.trim();
            if !value.is_empty() {
                return value.to_string();
            }
        }
    }
    if let Ok(value) = std::fs::read_to_string("/etc/hostname") {
        let value = value.trim();
        if !value.is_empty() {
            return value.to_string();
        }
    }
    if let Ok(output) = std::process::Command::new("hostname").output() {
        if output.status.success() {
            let value = String::from_utf8_lossy(&output.stdout).trim().to_string();
            if !value.is_empty() {
                return value;
            }
        }
    }
    "localhost".to_string()
}

#[cfg(test)]
mod resolve_tests {
    use super::*;

    fn view(name: &str, node: &str, role: &str) -> InstanceView {
        InstanceView {
            node_id: node.into(),
            name: name.into(),
            host: "h1".into(),
            pid: 1,
            cwd: "/a".into(),
            channels: serde_json::json!({}),
            role: role.into(),
            session_id: None,
            title: None,
            model: None,
            busy: false,
            started_at: 0,
            last_seen: 0,
        }
    }

    #[test]
    fn numbers_anchor_to_listed_rows_only() {
        // Store order: normal, worker, normal — the worker is invisible in
        // /instances, so row 2 is beta, not the worker.
        let all = vec![
            view("alpha", "node-a", "normal"),
            view("wrk", "node-w", "worker"),
            view("beta", "node-b", "normal"),
        ];
        assert_eq!(
            resolve_from_live_set(&all, "2").unwrap().name,
            "beta",
            "row numbers must skip hidden workers"
        );
        assert!(resolve_from_live_set(&all, "3").is_err());
        assert!(resolve_from_live_set(&all, "0").is_err());
    }

    #[test]
    fn names_and_labels_never_hit_a_worker() {
        let all = vec![view("wrk", "node-w", "worker")];
        // Name / label / prefix forms are listed-universe only.
        assert!(resolve_from_live_set(&all, "wrk").is_err());
        assert!(resolve_from_live_set(&all, "wrk@h1").is_err());
        assert!(resolve_from_live_set(&all, "w").is_err());
    }

    #[test]
    fn node_id_prefix_reaches_hidden_workers() {
        let all = vec![
            view("alpha", "node-a", "normal"),
            view("wrk", "node-w", "worker"),
        ];
        assert_eq!(
            resolve_from_live_set(&all, "node-w").unwrap().name,
            "wrk",
            "the exact node id is the escape hatch to any live role"
        );
        // Ambiguous id prefix across roles errors instead of guessing.
        let dup = vec![
            view("alpha", "node-1", "normal"),
            view("wrk", "node-2", "worker"),
        ];
        assert!(resolve_from_live_set(&dup, "node-").is_err());
    }

    #[test]
    fn all_worker_rows_mean_no_target() {
        let all = vec![view("wrk", "node-w", "worker")];
        assert_eq!(
            resolve_from_live_set(&all, "node-w"),
            Err("no other rpi instance is running".to_string()),
            "a hidden-only mesh is unusable, same as an empty one"
        );
    }

    #[test]
    fn unknown_role_strings_are_legacy_normal() {
        let all = vec![view("old", "node-o", "subagent")];
        assert_eq!(resolve_from_live_set(&all, "1").unwrap().name, "old");
        assert_eq!(resolve_from_live_set(&all, "old").unwrap().name, "old");
    }

    #[test]
    fn base_name_fallback_skips_workers() {
        // alpha-42 is a listed instance; wrk-7 is a hidden one sharing the
        // base name pattern (a Tab frame captured before a restart).
        let all = vec![
            view("alpha-42", "node-a", "normal"),
            view("wrk-7", "node-w", "worker"),
        ];
        assert_eq!(
            resolve_from_live_set(&all, "alpha").unwrap().name,
            "alpha-42"
        );
        assert!(resolve_from_live_set(&all, "wrk").is_err());
    }
}
