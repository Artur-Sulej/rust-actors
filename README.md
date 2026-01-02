# Actors in Rust

This repository contains a reference implementation of an **OTP-inspired Actor Model in Rust**, built on top of [Tokio](https://tokio.rs).

It is not a framework or a library to use in production.  
It is a **teaching tool** designed to show how actors *actually work* under the hood, using standard Rust primitives.

## Goals

The goal is **clarity**, not abstraction. Every mechanism is explicit:
- **Mailboxes** are bounded `mpsc` channels.
- **State** is just an owned struct.
- **Supervision** relies on factory callbacks.
- **Lifecycle** is an explicit `async` loop you write yourself.

By studying this code, you should be able to say:  
*"I understand how to build an actor from scratch in Rust, and when I should (or shouldn't) do it."*

---

## 🚀 Quick Start

There are two main examples to run.

### 1. Basic Actor (`examples/counter.rs`)
Demonstrates the core mechanics: creating an actor, `cast` (async message), `call` (request-response), and graceful shutdown.

```bash
cargo run --example counter
```

### 2. Supervision (`examples/supervised.rs`)
Demonstrates how to build a supervisor that monitors a child actor, detects a crash (error/panic), and restarts it with fresh state.

```bash
cargo run --example supervised
```

---

## 📖 How It Works

The implementation is tiny (< 300 lines in `src/lib.rs`). Here are the key concepts mapping Elixir/OTP ideas to Rust.

### 1. The Actor is a Loop
In Elixir, `GenServer` hides the receive loop. In Rust, we make it **explicit**.
You, the developer, own the loop.

```rust
// The actor owns itself and its receiver
async fn run(mut self, mut mailbox: mpsc::Receiver<Msg>) -> ActorExit {
    while let Some(msg) = mailbox.recv().await {
        match msg {
            Msg::Incr => self.val += 1,
            Msg::Stop => return ActorExit::Shutdown, // You decide when to stop
        }
    }
    ActorExit::Normal // Mailbox closed
}
```

### 2. Mailboxes are Channels
We use `tokio::sync::mpsc::channel`.
- **Bounded**: Unlike Erlang's unbounded mailboxes, we must choose a size. This provides backpressure for free (sending slows down if the actor is busy).
- **Typed**: The channel only accepts the actor's specific enum message type.

### 3. "Call" (Request/Response)
How do we get a value back? By sending a reply channel *in the message*.

```rust
// The message carries the way to reply
enum Msg {
    GetValue(oneshot::Sender<u64>), 
}
```

The `ActorHandle::call` helper automates creating this channel and waiting for the result, similar to `GenServer.call`.

### 4. Supervision = JoinHandles + Factories
A supervisor is just loop that:
1. Spawns an actor.
2. Holds its `JoinHandle`.
3. Awaits the handle to see how it finished.
4. If it was a `Crash`, uses a **factory closure** to create a fresh instance and spawns it again.

We need a factory closure (`Fn() -> Actor`) because in Rust, we cannot simply "restart" an owned struct that has been consumed or panicked. We must build a new one.

---

## Elixir vs. Rust: The Trade-offs

| Feature | Elixir / OTP | This Rust Implementation |
|---------|--------------|-------------------------|
| **Mailbox** | Unbounded (infinite) | Bounded (backpressure) |
| **Isolation** | Shared-nothing (process heap) | Tasks (shared memory space, safe via ownership) |
| **State** | Recursion / Process Dictionary | Owned Struct |
| **Registry** | Global atom names | Pass handles (`Sender` clones) around |
| **Hot Code Reload** | Yes | No (requires restart) |
| **Overhead** | ~300 words / process | ~Tokio Task allocation |

## Directory Structure

- `src/lib.rs` - The entire reusable "library" (Actor trait, Handle, Supervisor). Read this first.
- `examples/counter.rs` - The "Hello World" of actors.
- `examples/supervised.rs` - Advanced example showing crash recovery.

## License

MIT / Apache-2.0
