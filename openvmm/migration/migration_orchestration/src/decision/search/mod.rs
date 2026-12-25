// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Explores all orders of events for the cores of both nodes.
//!
//! The environment contains everything around the cores: the operations, the
//! connection, the client, the guest, and failures. Each step of a component is
//! one transition, and all orders are possible.

mod tests;
mod world;

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::fmt::Debug;
use std::hash::Hash;

/// A transition to another state.
struct Step<W> {
    /// Empty, unless the search needs the name.
    name: String,
    /// Whether the step happens without help from outside. A failure, an action
    /// of the guest, and a cancellation do not have to happen.
    inside: bool,
    next: W,
}

/// Both nodes with their environment.
trait World: Clone + Debug + Eq + Hash {
    /// Everything that can happen next, always in the same order.
    fn steps(&self, with_names: bool) -> Vec<Step<Self>>;
    /// What must hold in each state.
    fn check(&self) -> Result<(), String>;
    /// Whether the migration can end in this state.
    fn is_end(&self) -> bool;
    /// Whether the migration did what the client wanted. Required at each end
    /// that is reached without an influence from outside.
    fn succeeded(&self) -> bool;
}

/// A state that must not exist, and the shortest way to it.
#[derive(Debug)]
struct Violation {
    #[expect(dead_code, reason = "shown if a test fails")]
    error: String,
    #[expect(dead_code, reason = "shown if a test fails")]
    trace: Vec<String>,
}

/// Explores all states that `start` can reach. Returns their number.
///
/// Also checks that each state reaches an end without help from outside, and
/// that the steps inside cannot continue forever.
fn explore<W: World>(start: impl IntoIterator<Item = W>) -> Result<usize, Violation> {
    let mut index = HashMap::new();
    let mut states = Vec::<W>::new();
    // How each state was reached first: the previous state, and the position of
    // the step.
    let mut from = Vec::<Option<(usize, usize)>>::new();
    let mut undisturbed = Vec::new();
    let mut inside = Vec::<Vec<usize>>::new();
    for world in start {
        if let Entry::Vacant(entry) = index.entry(world.clone()) {
            entry.insert(states.len());
            states.push(world);
            from.push(None);
            undisturbed.push(true);
        }
    }
    let trace = |from: &[Option<(usize, usize)>], states: &[W], state: usize| {
        let mut trace = vec![format!("{:?}", states[state])];
        let mut next = state;
        while let Some((previous, step)) = from[next] {
            trace.push(states[previous].steps(true).swap_remove(step).name);
            next = previous;
        }
        trace.reverse();
        trace
    };
    let mut current = 0;
    while current < states.len() {
        let world = states[current].clone();
        let violation = |error: String| Violation {
            error,
            trace: trace(&from, &states, current),
        };
        world.check().map_err(violation)?;
        // An assertion of a core shows the way to it.
        let steps = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| world.steps(false)))
            .map_err(|panic| {
            let text = panic.downcast_ref::<String>().cloned();
            violation(text.unwrap_or_else(|| "panic".into()))
        })?;
        let mut targets = Vec::new();
        for (position, step) in steps.into_iter().enumerate() {
            let target = match index.entry(step.next) {
                Entry::Occupied(entry) => *entry.get(),
                Entry::Vacant(entry) => {
                    states.push(entry.key().clone());
                    from.push(Some((current, position)));
                    undisturbed.push(false);
                    *entry.insert(states.len() - 1)
                }
            };
            // A step without an effect is not progress.
            if step.inside && target != current {
                targets.push(target);
            }
        }
        inside.push(targets);
        current += 1;
    }

    let violation = |error: &str, state| Violation {
        error: error.into(),
        trace: trace(&from, &states, state),
    };
    // Without an influence from outside, each end is a success.
    let mut open = (0..states.len())
        .filter(|&state| undisturbed[state])
        .collect::<Vec<_>>();
    while let Some(state) = open.pop() {
        if inside[state].is_empty() && !states[state].succeeded() {
            return Err(violation("no success without a failure", state));
        }
        for &target in &inside[state] {
            if !std::mem::replace(&mut undisturbed[target], true) {
                open.push(target);
            }
        }
    }
    // The steps inside have no cycle and stop only at an end.
    #[derive(Copy, Clone, PartialEq)]
    enum Visit {
        New,
        Active,
        Done,
    }
    let mut visits = vec![Visit::New; states.len()];
    for first in 0..states.len() {
        let mut stack = vec![(first, 0)];
        while let Some((state, next)) = stack.pop() {
            if next == 0 {
                match visits[state] {
                    Visit::Done => continue,
                    Visit::Active => return Err(violation("endless loop", state)),
                    Visit::New => visits[state] = Visit::Active,
                }
                if inside[state].is_empty() && !states[state].is_end() {
                    return Err(violation("nothing happens any more", state));
                }
            }
            match inside[state].get(next) {
                Some(&target) => {
                    stack.push((state, next + 1));
                    stack.push((target, 0));
                }
                None => visits[state] = Visit::Done,
            }
        }
    }
    Ok(states.len())
}
