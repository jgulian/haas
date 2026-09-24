use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Instant,
};

use tracing::{
    Subscriber,
    span::{Attributes, Id},
};
use tracing_subscriber::{Layer, layer::Context, registry::LookupSpan};

/// Wall-clock durations, open to close, of the library's most recently closed span of each name.
#[derive(Clone, Default)]
pub(super) struct SpanTimings {
    closed: Arc<Mutex<HashMap<&'static str, f64>>>,
}

impl SpanTimings {
    pub(super) fn clear(&self) {
        self.closed.lock().unwrap().clear();
    }

    pub(super) fn seconds(&self, name: &str) -> Option<f64> {
        self.closed.lock().unwrap().get(name).copied()
    }
}

impl<S: Subscriber + for<'a> LookupSpan<'a>> Layer<S> for SpanTimings {
    fn on_new_span(&self, _: &Attributes<'_>, id: &Id, context: Context<'_, S>) {
        let span = context.span(id).unwrap();
        if span.metadata().target().starts_with("haas::") {
            span.extensions_mut().insert(Instant::now());
        }
    }

    fn on_close(&self, id: Id, context: Context<'_, S>) {
        let span = context.span(&id).unwrap();
        if let Some(opened) = span.extensions().get::<Instant>() {
            self.closed
                .lock()
                .unwrap()
                .insert(span.metadata().name(), opened.elapsed().as_secs_f64());
        }
    }
}
