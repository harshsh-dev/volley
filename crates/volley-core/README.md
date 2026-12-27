# volley-core

The scheduler and task types of [Volley](https://github.com/harshsh-dev/volley), without I/O. The server and the
[Rust SDK](https://crates.io/crates/volley-sdk) share it.

To write workers or submit tasks, use [`volley-sdk`](https://crates.io/crates/volley-sdk); this crate is
published because the SDK depends on it, and its API follows the server's needs.

Licensed under either of MIT or Apache-2.0, at your option.
