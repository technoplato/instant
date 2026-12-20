# rust-instantdb Teaching Curriculum

A hands-on guide to learning Rust through a real-world port of InstantDB's JavaScript SDK.

## Who This Is For

You know JavaScript/TypeScript and want to learn Rust. Instead of abstract exercises, you'll learn by studying a real port — seeing how JS patterns translate to Rust idioms, and understanding *why* Rust does things differently.

## Prerequisites

- Comfortable reading JavaScript/TypeScript
- Basic understanding of databases (CRUD operations)
- Rust toolchain installed (`rustup`, `cargo`)
- This repository cloned locally

## Lessons

| # | Title | Difficulty | Key Rust Concepts | Time |
|---|-------|-----------|-------------------|------|
| 1 | [Triple Store](01-triple-store.md) | Beginner | HashMap, Value enum, ownership, borrowing | 30 min |
| 2 | [Datalog Engine](02-datalog.md) | Intermediate | Pattern matching, iterators, closures | 35 min |
| 3 | [InstaQL Queries](03-instaql.md) | Intermediate | serde, Option, `?` operator, string types | 40 min |
| 4 | [Mutations (InstaML)](04-instaml.md) | Intermediate | Builder pattern, enums, exhaustive match | 35 min |
| 5 | [Reactor & WebSocket](05-reactor.md) | Advanced | async/await, tokio, Arc/RwLock, channels | 45 min |
| 6 | [Authentication](06-auth.md) | Intermediate | reqwest, Result, serde, async fn | 30 min |
| 7 | [Rooms & Presence](07-rooms.md) | Advanced | Stream trait, Pin, tokio::select! | 35 min |
| 8 | [Typed Schemas](08-typed-schema.md) | Advanced | Proc macros, syn, quote, derive | 40 min |

## How to Use This Curriculum

1. **Read in order** — each lesson builds on prior concepts
2. **Run the examples** — every lesson references `cargo run --example` commands
3. **Do the exercises** — hands-on practice solidifies understanding
4. **Read the source** — lessons reference actual files in this port; open them side-by-side

## Running Examples

```bash
# Basic CRUD operations
cargo run --example basic_crud

# Real-time subscriptions
cargo run --example realtime_subscriptions

# Interactive TUI apps
cargo run --example tui_crud
cargo run --example tui_auth
cargo run --example tui_rooms
cargo run --example tui_typed_schema
cargo run --example tui_realtime
```

## Architecture Overview

```
instant-core          ← Lessons 1-4 (query engine, no network)
  ├── store.rs        ← Lesson 1: Triple Store
  ├── datalog.rs      ← Lesson 2: Pattern Matching
  ├── instaql.rs      ← Lesson 3: Query Compiler
  ├── instaml.rs      ← Lesson 4: Mutation Transform
  └── instatx.rs      ← Lesson 4: Transaction Builder

instant-client        ← Lessons 5-7 (network, real-time)
  ├── reactor.rs      ← Lesson 5: WebSocket Event Loop
  ├── connection.rs   ← Lesson 5: Transport Layer
  ├── auth.rs         ← Lesson 6: Authentication
  └── rooms.rs        ← Lesson 7: Presence & Topics

instant-schema        ← Lesson 8 (compile-time type safety)
  ├── entity.rs       ← Lesson 8: Derive Macros
  └── links.rs        ← Lesson 8: Relationship Macros
```

## Rust Concepts Covered

By the end of this curriculum, you'll understand:

- **Ownership & borrowing** — Rust's core memory model
- **Enums & pattern matching** — More powerful than JS/TS unions
- **Error handling** — `Result<T, E>` and the `?` operator
- **Traits** — Rust's answer to interfaces
- **Generics & type bounds** — Compile-time polymorphism
- **Async/await** — Rust's async model with `tokio`
- **Channels & streams** — Message passing concurrency
- **Procedural macros** — Compile-time code generation
- **Serde** — Serialization/deserialization framework
- **Smart pointers** — `Arc`, `Box`, `Cow`, `Rc`
