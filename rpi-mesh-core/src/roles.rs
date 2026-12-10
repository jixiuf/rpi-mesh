//! Process roles: how this rpi process participates in the mesh.
//!
//! rpi runs several process shapes, and they are NOT equally able to answer
//! external messages. The mesh must only present instances that can actually
//! respond, and must not hand channels to processes that cannot poll one:
//!
//! - **Normal** — an interactive instance (TUI / tmux / headless run,
//!   including script-driven `--mode rpc`). The full mesh participant:
//!   listed, routable by name, may hold channels.
//! - **Session** — a `--mode rpc` process pinned to one persistent session
//!   (`--session-id <uuid>`). This is the process behind an editor adapter
//!   session (emagent, Zed…): it has an agent lane and a transcript the user
//!   is watching, so it is listed and routable — messaging it lands in the
//!   conversation the user sees. It may hold channels too.
//! - **Worker** — an ephemeral `--mode rpc` child that declared `--no-session`
//!   (subagent forks, one-shot RPC transports). It owns an agent lane but
//!   nobody watches its transcript and it dies with its turn, so it stays
//!   silent in `/instances` and is only addressable by its full node id. It
//!   must never hold a channel: the lease would expire mid-conversation.
//!
//! The ACP host itself (`--acp`) does not call into this module at all: it
//! runs with the mesh bridge disabled and never registers (see
//! `Mesh::role` — an ACP host owns no agent lane; its sessions do).
//!
//! Detection lives here and only here. Spawners do not need to cooperate:
//! the rules read the host's public argv contract. `RPI_MESH_ROLE` overrides
//! the argv rules for deployments that spawn shapes this module cannot
//! classify (the hub sets `normal` explicitly).
//!
//! Role values are persisted in the presence row (`instances.role`) and are
//! part of the store protocol: `render` keys marks off them and remote
//! relay peers see the same strings.

/// How this process participates in the mesh.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Normal,
    Session,
    Worker,
}

impl Role {
    /// The string stored in the presence row / shown in remote listings.
    pub fn as_str(self) -> &'static str {
        match self {
            Role::Normal => "normal",
            Role::Session => "session",
            Role::Worker => "worker",
        }
    }

    /// Parse a stored role value. Unknown strings are legacy data ("normal"
    /// rows written by older builds): treat them as full participants.
    pub fn parse(value: &str) -> Self {
        match value {
            "session" => Role::Session,
            "worker" => Role::Worker,
            _ => Role::Normal,
        }
    }

    /// Whether `/instances` and `resolve_target` present this role.
    /// Workers are hidden: nobody watches their transcript, so a route to
    /// them can only ever be a mistake (use the exact node id to reach one).
    pub fn listed(self) -> bool {
        match self {
            Role::Normal | Role::Session => true,
            Role::Worker => false,
        }
    }

    /// Whether this role may hold a channel lease (wechat). Workers must not:
    /// they are ephemeral and the lease would expire with the turn.
    pub fn may_hold_channel(self) -> bool {
        !matches!(self, Role::Worker)
    }
}

/// Detect this process's role from the rpi argv contract.
///
/// Matches on the process's own arguments (`std::env::args`): a one-shot
/// `--print` run is an ephemeral [`Role::Worker`]; a `--mode rpc` run pinned
/// to one persistent session is a [`Role::Session`]; any other `--mode rpc`
/// child is an ephemeral [`Role::Worker`]; everything else is
/// [`Role::Normal`].
pub fn detect() -> Role {
    if let Some(role) = override_role() {
        return role;
    }
    from_argv(&std::env::args().collect::<Vec<_>>())
}

/// argv-based classification, split out for tests.
fn from_argv(argv: &[String]) -> Role {
    let flag_value = |name: &str| -> Option<&str> {
        argv.iter()
            .zip(argv.iter().skip(1))
            .find(|(flag, _)| flag.as_str() == name)
            .map(|(_, value)| value.as_str())
    };
    // A one-shot `--print` run dies with its answer: nothing persists, nobody
    // watches a transcript, so it must never be listed or hold a channel
    // (known spawner: pi's subagent forks, `--mode json --print --no-session`).
    if argv.iter().any(|f| f == "--print" || f == "-p") {
        return Role::Worker;
    }
    // An rpc child is only ephemeral when it SAID so: `--no-session` is the
    // spawner's explicit "this lane dies with the turn" declaration
    // (subagent forks). Script-driven rpc instances (smoke, RPC transports)
    // omit both flags and stay full Normal participants.
    if flag_value("--mode") == Some("rpc") && argv.iter().any(|f| f == "--no-session") {
        return Role::Worker;
    }
    if flag_value("--mode") == Some("rpc") && flag_value("--session-id").is_some() {
        return Role::Session;
    }
    Role::Normal
}

/// `RPI_MESH_ROLE` wins over argv: a spawner that knows better (or a
/// deployment shape this module cannot classify) declares the role directly.
fn override_role() -> Option<Role> {
    let value = std::env::var("RPI_MESH_ROLE").ok()?;
    match value.trim() {
        "normal" => Some(Role::Normal),
        "session" => Some(Role::Session),
        "worker" => Some(Role::Worker),
        // A wrong override must not silently downgrade to full participation:
        // refuse the value loudly instead (the caller logs the parse error).
        other => {
            log(&format!(
                "unknown RPI_MESH_ROLE value {other:?}; falling back to argv detection"
            ));
            None
        }
    }
}

fn log(message: &str) {
    crate::wire::log(message);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn argv(args: &[&str]) -> Vec<String> {
        args.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn interactive_shapes_are_normal() {
        assert_eq!(from_argv(&argv(&["rpi"])), Role::Normal);
        assert_eq!(
            from_argv(&argv(&["rpi", "--mode", "text", "hi"])),
            Role::Normal
        );
        assert_eq!(from_argv(&argv(&["rpi", "--acp"])), Role::Normal);
    }

    #[test]
    fn one_shot_print_is_worker() {
        // pi's subagent fork shape: dies with its answer, nobody watches it.
        assert_eq!(
            from_argv(&argv(&[
                "rpi",
                "--mode",
                "json",
                "--print",
                "--no-session",
                "hi"
            ])),
            Role::Worker
        );
        // Short form, no mode flag: still a one-shot.
        assert_eq!(from_argv(&argv(&["rpi", "-p", "hi"])), Role::Worker);
    }

    #[test]
    fn rpc_children_split_by_session_pin() {
        assert_eq!(
            from_argv(&argv(&[
                "rpi",
                "--mode",
                "rpc",
                "--session-id",
                "7b9b46c2-5ac3-43ce-9832-df779e472d1f",
                "--session-dir",
                "/tmp/s/7b9b46c2",
                "--bypass",
            ])),
            Role::Session
        );
        // ACP workers carry --session-id: Session. Subagent forks declare
        // --no-session: Worker.
        assert_eq!(
            from_argv(&argv(&["rpi", "--mode", "rpc", "--no-session"])),
            Role::Worker
        );
        assert_eq!(
            from_argv(&argv(&[
                "rpi",
                "--mode",
                "rpc",
                "--no-session",
                "--no-implicit-tools",
                "--tools",
                "read,bash",
            ])),
            Role::Worker
        );
    }

    #[test]
    fn script_driven_rpc_without_session_flags_is_normal() {
        // smoke.sh and RPC transports: a real interactive participant.
        assert_eq!(
            from_argv(&argv(&[
                "rpi",
                "--mode",
                "rpc",
                "--session-dir",
                "/tmp/s",
                "--api-key",
                "k",
            ])),
            Role::Normal
        );
    }

    #[test]
    fn role_strings_round_trip_and_legacy_defaults_to_normal() {
        for role in [Role::Normal, Role::Session, Role::Worker] {
            assert_eq!(Role::parse(role.as_str()), role);
        }
        assert_eq!(Role::parse("normal"), Role::Normal);
        assert_eq!(Role::parse("subagent"), Role::Normal);
        assert_eq!(Role::parse("garbage"), Role::Normal);
    }

    #[test]
    fn policy_predicates() {
        assert!(Role::Normal.listed());
        assert!(Role::Session.listed());
        assert!(!Role::Worker.listed());
        assert!(Role::Normal.may_hold_channel());
        assert!(Role::Session.may_hold_channel());
        assert!(!Role::Worker.may_hold_channel());
    }
}
