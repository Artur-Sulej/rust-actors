//! # Actors in Rust
//!
//! A minimal actor model inspired by Elixir/OTP, built on Tokio.
//!
//! This is designed for teaching, not production. Every mechanism is explicit.

use std::future::Future;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

// ============================================================================
// Actor Exit Reasons
// ============================================================================

/// How an actor's run loop terminated.
///
/// This is the Rust equivalent of OTP's exit reasons:
/// - `:normal` → `Normal`
/// - `:shutdown` → `Shutdown`  
/// - `{:error, reason}` → `Crash(Error)`
///
/// Supervision uses this to decide whether to restart.
#[derive(Debug)]
pub enum ActorExit {
    /// Clean exit. Do not restart.
    Normal,
    /// Requested to stop. Do not restart.
    Shutdown,
    /// Something went wrong. Restart if supervised.
    Crash(anyhow::Error),
}

// ============================================================================
// Actor Trait
// ============================================================================

/// An actor is a unit of computation with:
/// - its own state (owned, not shared)
/// - a mailbox (bounded mpsc channel)
/// - a run loop that processes messages sequentially
///
/// Unlike Elixir's GenServer, the actor owns its entire run loop.
/// This makes lifecycle explicit: the actor decides when to stop.
pub trait Actor: Sized + Send + 'static {
    /// The message type this actor receives.
    type Message: Send + 'static;

    /// The actor's main loop.
    ///
    /// This is where the actor:
    /// - receives messages from the mailbox
    /// - handles shutdown requests
    /// - returns an exit reason when done
    ///
    /// The actor owns this loop. There's no hidden "receive" callback.
    fn run(
        self,
        mailbox: mpsc::Receiver<Self::Message>,
    ) -> impl Future<Output = ActorExit> + Send;
}

// ============================================================================
// Actor Handle
// ============================================================================

/// A handle to send messages to an actor.
///
/// This is analogous to a "pid" in Elixir, but it's just the sending
/// half of the mailbox channel.
///
/// Cloning the handle gives you another reference to the same actor.
/// When all handles are dropped, the actor's mailbox closes.
#[derive(Clone)]
pub struct ActorHandle<M> {
    tx: mpsc::Sender<M>,
}

/// Error when the actor has stopped and can't receive messages.
#[derive(Debug)]
pub struct ActorStopped;

impl std::fmt::Display for ActorStopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "actor has stopped")
    }
}

impl std::error::Error for ActorStopped {}

/// Error when a call fails (actor stopped or didn't respond).
#[derive(Debug)]
pub enum CallError {
    /// Actor stopped before we could send the message.
    SendFailed,
    /// Actor stopped before sending a reply.
    NoReply,
}

impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CallError::SendFailed => write!(f, "failed to send message to actor"),
            CallError::NoReply => write!(f, "actor stopped without replying"),
        }
    }
}

impl std::error::Error for CallError {}

impl<M: Send + 'static> ActorHandle<M> {
    /// Fire-and-forget message send (like GenServer.cast).
    ///
    /// Returns `Err` if the actor has stopped.
    pub async fn cast(&self, msg: M) -> Result<(), ActorStopped> {
        self.tx.send(msg).await.map_err(|_| ActorStopped)
    }

    /// Request-response message (like GenServer.call).
    ///
    /// The caller provides a function that builds the message, embedding
    /// a oneshot reply channel. This makes the reply mechanism explicit.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let value = handle.call(|tx| CounterMsg::GetValue(tx)).await?;
    /// ```
    pub async fn call<R, F>(&self, f: F) -> Result<R, CallError>
    where
        F: FnOnce(oneshot::Sender<R>) -> M,
    {
        let (tx, rx) = oneshot::channel();
        let msg = f(tx);

        self.tx.send(msg).await.map_err(|_| CallError::SendFailed)?;
        rx.await.map_err(|_| CallError::NoReply)
    }
}

// ============================================================================
// Spawn
// ============================================================================

/// Spawn an actor, returning its handle and a join handle.
///
/// - `actor`: The actor instance (owns its state)
/// - `mailbox_size`: Bounded channel capacity (backpressure!)
///
/// Returns:
/// - `ActorHandle`: For sending messages
/// - `JoinHandle<ActorExit>`: For awaiting termination (used by supervisors)
///
/// The separation is intentional: you can pass the handle around while
/// the supervisor holds onto the join handle.
pub fn spawn<A>(actor: A, mailbox_size: usize) -> (ActorHandle<A::Message>, JoinHandle<ActorExit>)
where
    A: Actor,
{
    let (tx, rx) = mpsc::channel(mailbox_size);
    let handle = ActorHandle { tx };

    let join = tokio::spawn(async move { actor.run(rx).await });

    (handle, join)
}

// ============================================================================
// Supervisor
// ============================================================================

/// A minimal supervisor that restarts crashed actors.
///
/// This demonstrates the core OTP supervision idea:
/// - Watch a child actor  
/// - If it crashes, restart it (up to a limit)
/// - If it exits normally or shuts down, stop
///
/// The key Rust insight: we need a factory function to create new actors,
/// because we can't clone an actor that owns state.
pub struct Supervisor<A, F>
where
    A: Actor,
    F: Fn() -> A + Send + 'static,
{
    /// Factory to create new actor instances.
    factory: F,
    /// Mailbox size for spawned actors.
    mailbox_size: usize,
    /// Maximum restart attempts before giving up.
    max_restarts: usize,
}

impl<A, F> Supervisor<A, F>
where
    A: Actor,
    F: Fn() -> A + Send + 'static,
{
    /// Create a new supervisor.
    pub fn new(factory: F, mailbox_size: usize, max_restarts: usize) -> Self {
        Supervisor {
            factory,
            mailbox_size,
            max_restarts,
        }
    }

    /// Run the supervision loop.
    ///
    /// This spawns the actor and watches for exit:
    /// - `Crash`: Restart if under limit
    /// - `Normal` or `Shutdown`: Stop supervising
    /// - Panic: Treated as crash
    ///
    /// Returns the final handle to the last spawned actor (if any messages
    /// need to be sent) and how supervision ended.
    pub async fn run(self) -> SupervisorExit {
        let mut restarts = 0;

        loop {
            let actor = (self.factory)();
            let (_handle, join) = spawn(actor, self.mailbox_size);

            // Wait for the actor to exit
            let exit = match join.await {
                Ok(exit) => exit,
                Err(e) => {
                    // Task panicked — treat as crash
                    ActorExit::Crash(anyhow::anyhow!("actor panicked: {}", e))
                }
            };

            match exit {
                ActorExit::Crash(ref e) if restarts < self.max_restarts => {
                    restarts += 1;
                    eprintln!(
                        "[supervisor] Actor crashed: {}. Restarting ({}/{})...",
                        e, restarts, self.max_restarts
                    );
                    // Loop continues, spawning a new actor
                }
                ActorExit::Crash(e) => {
                    eprintln!(
                        "[supervisor] Actor crashed: {}. Max restarts reached, giving up.",
                        e
                    );
                    return SupervisorExit::MaxRestartsReached(e);
                }
                ActorExit::Normal => {
                    eprintln!("[supervisor] Actor exited normally.");
                    return SupervisorExit::ChildExitedNormally;
                }
                ActorExit::Shutdown => {
                    eprintln!("[supervisor] Actor shut down.");
                    return SupervisorExit::ChildShutdown;
                }
            }
        }
    }
}

/// How the supervisor finished.
#[derive(Debug)]
pub enum SupervisorExit {
    /// Child exited with `ActorExit::Normal`.
    ChildExitedNormally,
    /// Child exited with `ActorExit::Shutdown`.
    ChildShutdown,
    /// Child crashed too many times.
    MaxRestartsReached(anyhow::Error),
}
