//! Supervised actor example.
//!
//! Demonstrates:
//! - An actor that crashes under certain conditions
//! - Supervisor catching the crash
//! - Restart with fresh state
//! - Max restart limit
//!
//! The example shows both:
//! 1. Manual restart loop (to make mechanics visible)
//! 2. Supervisor abstraction (cleaner API)

use rust_actors::{Actor, ActorExit, Supervisor, spawn};
use tokio::sync::mpsc;
use std::sync::atomic::{AtomicU32, Ordering};

// ============================================================================
// Message Type
// ============================================================================

enum WorkerMsg {
    /// Do some work. The actor may crash on certain inputs.
    DoWork(u32),
}

// ============================================================================
// Actor State
// ============================================================================

/// An actor that crashes after processing a few messages.
///
/// This simulates real failures: network errors, parsing failures,
/// resource exhaustion, etc.
struct Worker {
    /// How many messages before we "crash".
    crash_after: u32,
    /// Messages processed so far.
    processed: u32,
    /// Instance ID (for logging).
    instance: u32,
}

impl Worker {
    fn new(crash_after: u32, instance: u32) -> Self {
        Worker {
            crash_after,
            processed: 0,
            instance,
        }
    }
}

// ============================================================================
// Actor Implementation
// ============================================================================

impl Actor for Worker {
    type Message = WorkerMsg;

    async fn run(mut self, mut mailbox: mpsc::Receiver<WorkerMsg>) -> ActorExit {
        println!(
            "[worker-{}] Started (will crash after {} messages)",
            self.instance, self.crash_after
        );

        while let Some(msg) = mailbox.recv().await {
            match msg {
                WorkerMsg::DoWork(work_id) => {
                    self.processed += 1;
                    println!(
                        "[worker-{}] Processing work #{} ({}/{})",
                        self.instance, work_id, self.processed, self.crash_after
                    );

                    // Simulate a crash after threshold
                    if self.processed >= self.crash_after {
                        println!("[worker-{}] 💥 Crashing!", self.instance);
                        return ActorExit::Crash(anyhow::anyhow!(
                            "hit processing limit after {} messages",
                            self.processed
                        ));
                    }
                }
            }
        }

        // Mailbox closed = sender dropped
        println!("[worker-{}] Mailbox closed, exiting normally", self.instance);
        ActorExit::Normal
    }
}

// ============================================================================
// Self-running worker for Supervisor demo
// ============================================================================

/// A worker that does its own work internally (no external messages needed).
/// This makes it easy to demonstrate supervision without handle management.
struct SelfRunningWorker {
    instance: u32,
    crash_on_instance: u32,
}

impl SelfRunningWorker {
    fn new(instance: u32, crash_on_instance: u32) -> Self {
        SelfRunningWorker { instance, crash_on_instance }
    }
}

impl Actor for SelfRunningWorker {
    type Message = (); // No external messages

    async fn run(self, mut mailbox: mpsc::Receiver<()>) -> ActorExit {
        println!("[self-worker-{}] Started", self.instance);

        // Simulate doing some work
        for i in 1..=3 {
            println!("[self-worker-{}] Doing work step {}/3", self.instance, i);
            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

            // Check for shutdown
            if mailbox.try_recv().is_ok() {
                return ActorExit::Shutdown;
            }
        }

        // Crash on specific instances to demo restart
        if self.instance < self.crash_on_instance {
            println!("[self-worker-{}] 💥 Crashing!", self.instance);
            return ActorExit::Crash(anyhow::anyhow!("simulated failure"));
        }

        println!("[self-worker-{}] ✅ Completed successfully!", self.instance);
        ActorExit::Normal
    }
}

// ============================================================================
// Main
// ============================================================================

#[tokio::main]
async fn main() {
    println!("=== Supervised Actor Example ===\n");

    // -------------------------------------------------------------------------
    // Part 1: Manual supervision (showing the mechanics)
    // -------------------------------------------------------------------------
    
    println!("--- Part 1: Manual Supervision ---\n");
    println!("Shows the restart loop explicitly.\n");

    let mut instance = 0;
    let mut restarts = 0;
    const MAX_RESTARTS: u32 = 3;

    loop {
        instance += 1;
        
        // Create actor: crashes after 2 messages for first few instances
        let crash_after = if instance <= 2 { 2 } else { 10 };
        let (handle, join) = spawn(Worker::new(crash_after, instance), 10);

        // Send some work
        for i in 1..=4 {
            if handle.cast(WorkerMsg::DoWork(i)).await.is_err() {
                println!("[main] Worker stopped, can't send more work");
                break;
            }
            tokio::time::sleep(tokio::time::Duration::from_millis(20)).await;
        }

        // Drop the handle so the actor's mailbox closes (unless it crashed early)
        drop(handle);

        // Wait for actor to finish and check exit reason
        let exit = join.await.unwrap();
        
        match &exit {
            ActorExit::Crash(e) if restarts < MAX_RESTARTS => {
                restarts += 1;
                println!(
                    "[main] ⚠️  Worker crashed: {}. Restarting ({}/{})...\n",
                    e, restarts, MAX_RESTARTS
                );
                continue;
            }
            ActorExit::Crash(e) => {
                println!("[main] ❌ Worker crashed: {}. Max restarts reached.", e);
                break;
            }
            ActorExit::Normal => {
                println!("[main] ✅ Worker exited normally.\n");
                break;
            }
            ActorExit::Shutdown => {
                println!("[main] ✅ Worker shut down.\n");
                break;
            }
        }
    }

    // -------------------------------------------------------------------------
    // Part 2: Using the Supervisor abstraction
    // -------------------------------------------------------------------------
    
    println!("--- Part 2: Using Supervisor ---\n");
    println!("Same restart logic, encapsulated in Supervisor.\n");

    static INSTANCE: AtomicU32 = AtomicU32::new(0);
    INSTANCE.store(0, Ordering::SeqCst);

    // This actor runs its own work internally, so we don't need to send messages.
    // First 2 instances will crash, third will succeed.
    let supervisor = Supervisor::new(
        || {
            let n = INSTANCE.fetch_add(1, Ordering::SeqCst) + 1;
            SelfRunningWorker::new(n, 3) // Crash on instances 1 and 2, succeed on 3
        },
        1,  // mailbox size (not used since actor ignores messages)
        5,  // max restarts
    );

    let exit = supervisor.run().await;
    println!("\n[main] Supervisor finished: {:?}", exit);
}
