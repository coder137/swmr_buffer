pub trait SharedState {
    /// Creates an independent, deeply-cloned copy of the state.
    /// Must **not** share any internal mutable memory (e.g. no shared Arc/Rc).
    fn deep_clone(&self) -> Self;

    /// Syncs `self` with `other`, ideally reusing allocated heap capacity.
    fn sync_with(&mut self, other: &Self);
}
