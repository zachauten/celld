// Copyright 2026 Deno Land Inc. Apache-2.0 license.

thread_local! {
    pub(crate) static THREAD_CPU_NANOS_SAMPLES_FOR_TEST: std::cell::RefCell<std::collections::VecDeque<Option<u64>>> =
        const { std::cell::RefCell::new(std::collections::VecDeque::new()) };
}

pub(crate) fn unix_now_ms_for_test() -> Option<i64> {
    None
}

pub(crate) struct HeapSettlementObservationForTest;

impl HeapSettlementObservationForTest {
    pub(crate) fn begin() -> Self {
        Self
    }
}

pub(crate) fn install_heap_collection_observer_for_test(_isolate: &mut v8::OwnedIsolate) {}

fn op_loader_count(
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    rv.set(v8::Number::new(scope, 0.0).into());
}

fn op_test_heap_share(
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    rv.set(v8::Number::new(scope, 0.0).into());
}

fn op_test_external_memory(
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    rv.set(v8::Number::new(scope, 0.0).into());
}
