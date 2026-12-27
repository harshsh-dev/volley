# lightkeel-core

The scheduler and task types of [Lightkeel](https://github.com/lightkeel/lightkeel), without I/O. The server and the
[Rust SDK](https://crates.io/crates/lightkeel-sdk) share it.

To write workers or submit tasks, use [`lightkeel-sdk`](https://crates.io/crates/lightkeel-sdk); this crate is
published because the SDK depends on it, and its API follows the server's needs.

Licensed under either of MIT or Apache-2.0, at your option.
