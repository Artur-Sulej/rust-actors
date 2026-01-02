//! Counter actor example.
//!
//! Demonstrates:
//! - Creating an actor with state
//! - The explicit run loop
//! - Cast (fire-and-forget)
//! - Call (request/response)
//! - Graceful shutdown via protocol message

use rust_actors::{Actor, ActorExit, spawn};
use tokio::sync::{mpsc, oneshot};

// ============================================================================
// Message Type
// ============================================================================

/// Messages the counter actor can receive.
///
/// Notice: Shutdown is part of the protocol, not a separate mechanism.
/// The reply channel for GetValue is visible — no magic.
enum CounterMsg {
    /// Increment the counter (fire-and-forget).
    Increment,
    /// Get the current value (request/response).
    GetValue(oneshot::Sender<u64>),
    /// Shut down the actor.
    Shutdown,
}

// ============================================================================
// Actor State
// ============================================================================

/// A simple counter actor.
struct Counter {
    value: u64,
}

impl Counter {
    fn new(initial: u64) -> Self {
        Counter { value: initial }
    }
}

// ============================================================================
// Actor Implementation
// ============================================================================

impl Actor for Counter {
    type Message = CounterMsg;

    /// The actor's run loop.
    ///
    /// This is the heart of the actor model:
    /// - Receive messages one at a time (sequential processing)
    /// - Handle each message
    /// - Decide when to stop
    ///
    /// The loop structure is explicit. You can see exactly what happens.
    async fn run(mut self, mut mailbox: mpsc::Receiver<CounterMsg>) -> ActorExit {
        println!("[counter] Starting with value {}", self.value);

        // Process messages until told to stop or mailbox closes
        while let Some(msg) = mailbox.recv().await {
            match msg {
                CounterMsg::Increment => {
                    self.value += 1;
                    println!("[counter] Incremented to {}", self.value);
                }
                CounterMsg::GetValue(reply) => {
                    // Send the reply. If the caller dropped, we just ignore it.
                    let _ = reply.send(self.value);
                    println!("[counter] Sent value {}", self.value);
                }
                CounterMsg::Shutdown => {
                    println!("[counter] Shutting down");
                    return ActorExit::Shutdown;
                }
            }
        }

        // Mailbox closed (all handles dropped)
        println!("[counter] Mailbox closed, exiting normally");
        ActorExit::Normal
    }
}

// ============================================================================
// Main
// ============================================================================

#[tokio::main]
async fn main() {
    println!("=== Counter Actor Example ===\n");

    // Spawn the actor with a mailbox size of 10
    let (handle, join) = spawn(Counter::new(0), 10);

    // Cast: fire-and-forget increments
    handle.cast(CounterMsg::Increment).await.unwrap();
    handle.cast(CounterMsg::Increment).await.unwrap();
    handle.cast(CounterMsg::Increment).await.unwrap();

    // Call: request the current value
    let value = handle
        .call(|tx| CounterMsg::GetValue(tx))
        .await
        .unwrap();
    println!("[main] Got value: {}", value);

    // More increments
    handle.cast(CounterMsg::Increment).await.unwrap();
    handle.cast(CounterMsg::Increment).await.unwrap();

    // Get value again
    let value = handle
        .call(|tx| CounterMsg::GetValue(tx))
        .await
        .unwrap();
    println!("[main] Got value: {}", value);

    // Shutdown
    handle.cast(CounterMsg::Shutdown).await.unwrap();

    // Wait for the actor to finish and check exit reason
    let exit = join.await.unwrap();
    println!("\n[main] Actor exited with: {:?}", exit);
}
