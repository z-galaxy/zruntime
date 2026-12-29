#[cfg(feature = "event")]
use std::thread;
use std::{
    cell::{Cell, RefCell},
    future::{Ready, poll_fn},
    rc::Rc,
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};

use futures::executor::block_on;
use ntest::timeout;

use super::*;
#[cfg(feature = "event")]
use crate::sync::Event;
use crate::{LocalRuntime, Task, tests::yield_now};

#[test]
#[timeout(15000)]
fn a_spawned_task_runs_and_hands_its_output_back() {
    let runtime = runtime();
    let handle = runtime.spawn("an answer", async { 42 });

    drive(&runtime);

    assert_eq!(block_on(handle).unwrap(), 42);
    assert_eq!(runtime.core.scheduler.live_tasks(), 0);
}

#[cfg(feature = "event")]
#[test]
#[timeout(15000)]
fn a_wake_from_another_thread_notifies_the_driver() {
    let runtime = runtime();
    let event = Arc::new(Event::new());
    let handle = {
        let event = event.clone();
        runtime.spawn("a waiting task", async move {
            event.listen().await;
            "woken"
        })
    };

    // Polled here, so that it is waiting for the event rather than for its first poll.
    drive(&runtime);
    assert!(!runtime.core.remote.has_ready());
    take_wake_up(&runtime);

    thread::spawn(move || {
        event.notify(1);
    })
    .join()
    .unwrap();

    assert!(runtime.core.remote.wake_pending());
    assert!(runtime.core.remote.has_ready());
    drive(&runtime);
    assert_eq!(block_on(handle).unwrap(), "woken");
}

#[test]
#[timeout(15000)]
fn a_task_woken_during_its_own_poll_runs_again() {
    struct WakeOnce(bool);

    impl Future for WakeOnce {
        type Output = ();

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            if self.0 {
                return Poll::Ready(());
            }
            self.0 = true;
            cx.waker().wake_by_ref();

            Poll::Pending
        }
    }

    let runtime = runtime();
    let scheduler = &runtime.core.scheduler;
    let handle = runtime.spawn("a self-waking task", WakeOnce(false));

    assert!(scheduler.run_one());
    assert!(runtime.core.remote.has_ready());
    assert!(scheduler.run_one());
    assert!(!scheduler.run_one());
    assert!(block_on(handle).is_ok());
}

/// A task that a poll of a batch woke runs again in that batch, budget permitting, rather
/// than after the wait on the reactor that follows it.
#[test]
#[timeout(15000)]
fn a_task_woken_during_a_batch_runs_again_in_it() {
    let runtime = runtime();
    let scheduler = &runtime.core.scheduler;
    let handle = runtime.spawn("a task that yields once", async {
        yield_now().await;
        5
    });

    // A budget of one poll leaves the task queued again once that poll woke it.
    scheduler.run_batch(&mut [0; 1]);
    assert_eq!(runtime.core.remote.ready_len(), 1);
    scheduler.run_batch(&mut [0; 1]);
    assert_eq!(scheduler.live_tasks(), 0);

    let handle_2 = runtime.spawn("another task that yields once", async {
        yield_now().await;
        6
    });
    scheduler.run_batch(&mut [0; 2]);

    assert_eq!(scheduler.live_tasks(), 0);
    assert!(!runtime.core.remote.has_ready());
    assert_eq!(block_on(handle).unwrap(), 5);
    assert_eq!(block_on(handle_2).unwrap(), 6);
}

/// The budget can make the future passed to `block_on` yield with no task ready. The next batch
/// then still polls the tasks that its own polls wake.
#[test]
#[timeout(15000)]
fn a_yield_outside_of_the_tasks_ends_no_batch() {
    let runtime = runtime();
    let scheduler = &runtime.core.scheduler;
    runtime.block_on(async {
        for _ in 0..=coop::BUDGET {
            poll_fn(coop::poll_proceed).await;
            coop::spend();
        }
    });
    let handle = runtime.spawn("a task that yields once", yield_now());

    scheduler.run_batch(&mut [0; 2]);

    assert_eq!(scheduler.live_tasks(), 0);
    assert!(block_on(handle).is_ok());
}

#[test]
#[timeout(15000)]
fn dropping_the_handle_cancels_and_drops_the_future() {
    let runtime = runtime();
    let dropped = Arc::new(AtomicBool::new(false));
    let handle = {
        let marker = SetOnDrop(dropped.clone());
        runtime.spawn("a task that never finishes", async move {
            let _marker = marker;
            std::future::pending::<()>().await;
        })
    };

    // Polled here, so that the cancellation finds it idle rather than merely queued.
    drive(&runtime);
    assert!(!dropped.load(Ordering::Acquire));

    drop(handle);

    assert!(dropped.load(Ordering::Acquire));
    assert_eq!(runtime.core.scheduler.live_tasks(), 0);
}

/// A task cancelled while it waits in the queue leaves its id behind, which is skipped.
///
/// The id counts as one polled, so that a batch taking it moves on, and nothing is polled for
/// it: the task it named is gone, and ids are never handed out again, so no newer task can
/// have taken its place.
#[test]
#[timeout(15000)]
fn a_task_cancelled_while_queued_leaves_an_id_that_is_skipped() {
    let runtime = runtime();
    let polled = Rc::new(Cell::new(false));
    let handle = {
        let polled = polled.clone();
        runtime.spawn("a task that is never polled", async move {
            polled.set(true);
        })
    };

    drop(handle);

    assert_eq!(runtime.core.remote.ready_len(), 1);
    assert!(runtime.core.scheduler.run_one());
    assert!(!runtime.core.scheduler.run_one());
    assert!(!polled.get());
}

#[test]
#[timeout(15000)]
fn cancelling_notifies_the_driver() {
    let runtime = runtime();
    let handle = runtime.spawn("a task that never finishes", std::future::pending::<()>());

    drive(&runtime);
    take_wake_up(&runtime);

    drop(handle);

    assert!(runtime.core.remote.wake_pending());
}

#[test]
fn a_task_has_room_for_its_future_once() {
    type Large = Ready<[u8; 1024]>;
    // The pointer to what the task and its handle share, and whether the future is still there.
    let overhead = 2 * size_of::<usize>();

    assert!(size_of::<Wrapper<Local, Large>>() <= size_of::<Large>() + overhead);
    assert!(size_of::<Wrapper<Shared, Large>>() <= size_of::<Large>() + overhead);
}

#[test]
#[timeout(15000)]
fn a_detached_task_runs_to_completion() {
    let runtime = runtime();
    let ran = Arc::new(AtomicBool::new(false));
    {
        let ran = ran.clone();
        runtime
            .spawn("a detached task", async move {
                yield_now().await;
                ran.store(true, Ordering::Release);
            })
            .detach();
    }

    drive(&runtime);

    assert!(ran.load(Ordering::Acquire));
    assert_eq!(runtime.core.scheduler.live_tasks(), 0);
}

#[test]
#[timeout(15000)]
fn a_panicking_task_fails_its_handle_and_is_forgotten() {
    let runtime = runtime();
    let handle = runtime.spawn("a task that panics", async {
        panic!("the task panicked on purpose");
    });

    drive(&runtime);

    let error = block_on(handle).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::Other);
    assert_eq!(runtime.core.scheduler.live_tasks(), 0);
}

/// A panic whose payload panics as it goes takes its task down with it all the same.
///
/// The payload is the task's to dispose of, and a destructor that panics is one more panic
/// of that task rather than one of the thread polling it. The task is finished with either
/// way: nobody will poll it again, and whoever waits on its handle is told so.
#[test]
#[timeout(15000)]
fn a_panic_payload_that_panics_as_it_goes_still_ends_its_task() {
    struct PanickingPayload;

    impl Drop for PanickingPayload {
        fn drop(&mut self) {
            panic!("the panic payload's drop panicked on purpose");
        }
    }

    let runtime = runtime();
    let scheduler = &runtime.core.scheduler;
    let handle = runtime.spawn("a task that panics with a payload of its own", async {
        std::panic::panic_any(PanickingPayload);
    });

    assert!(scheduler.run_one());

    assert_eq!(scheduler.live_tasks(), 0);
    assert_eq!(block_on(handle).unwrap_err().kind(), io::ErrorKind::Other);
    assert!(!scheduler.run_one());
}

/// Cancelling a task from inside its own poll, whose future's drop panics with a payload
/// whose own drop panics too, is contained at every level: the scheduler runs the next task
/// instead of unwinding past the one that was cancelled.
#[test]
#[timeout(15000)]
fn cancelling_a_task_whose_drop_panics_with_a_panicking_payload_is_contained() {
    struct PanickingPayload;

    impl Drop for PanickingPayload {
        fn drop(&mut self) {
            panic!("the payload's drop panicked on purpose");
        }
    }

    struct PanicsWithAPayloadWhenDropped;

    impl Drop for PanicsWithAPayloadWhenDropped {
        fn drop(&mut self) {
            std::panic::panic_any(PanickingPayload);
        }
    }

    let runtime = runtime();
    let scheduler = &runtime.core.scheduler;
    let own_handle: Rc<RefCell<Option<Task<()>>>> = Rc::new(RefCell::new(None));
    let dropped_from_inside = own_handle.clone();
    let handle = runtime.spawn(
        "a task that cancels itself from within its own poll",
        async move {
            let _marker = PanicsWithAPayloadWhenDropped;
            dropped_from_inside.borrow_mut().take();
            std::future::pending::<()>().await;
        },
    );
    *own_handle.borrow_mut() = Some(handle);

    let ran = Arc::new(AtomicBool::new(false));
    let flag = ran.clone();
    let other = runtime.spawn("an unrelated task", async move {
        flag.store(true, Ordering::Release);
    });

    assert!(scheduler.run_one());
    assert!(scheduler.run_one());

    assert!(ran.load(Ordering::Acquire));
    assert!(block_on(other).is_ok());
    assert_eq!(scheduler.live_tasks(), 0);
}

/// A panic payload whose own drop panics with a further payload, whose drop panics too, is
/// contained at every level: the task is failed and the next one still runs.
#[test]
#[timeout(15000)]
fn a_panic_payload_whose_drop_panics_with_another_payload_is_contained() {
    struct Inner;

    impl Drop for Inner {
        fn drop(&mut self) {
            panic!("the inner payload's drop panicked on purpose");
        }
    }

    struct Outer;

    impl Drop for Outer {
        fn drop(&mut self) {
            std::panic::panic_any(Inner);
        }
    }

    let runtime = runtime();
    let scheduler = &runtime.core.scheduler;
    let handle = runtime.spawn("a task whose panic payload panics twice over", async {
        std::panic::panic_any(Outer);
    });

    assert!(scheduler.run_one());

    assert_eq!(scheduler.live_tasks(), 0);
    assert_eq!(block_on(handle).unwrap_err().kind(), io::ErrorKind::Other);

    let next = runtime.spawn("the task after it", async { 7 });
    drive(&runtime);
    assert_eq!(block_on(next).unwrap(), 7);
}

#[test]
#[timeout(15000)]
fn a_panic_in_a_futures_drop_is_contained() {
    struct PanicOnDrop;

    impl Future for PanicOnDrop {
        type Output = ();

        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
            Poll::Ready(())
        }
    }

    impl Drop for PanicOnDrop {
        fn drop(&mut self) {
            panic!("the future's drop panicked on purpose");
        }
    }

    let runtime = runtime();
    let handle = runtime.spawn("a task that panics as it goes", PanicOnDrop);

    assert!(runtime.core.scheduler.run_one());
    assert!(block_on(handle).is_ok());

    let next = runtime.spawn("the task after it", async { 7 });
    drive(&runtime);
    assert_eq!(block_on(next).unwrap(), 7);
}

/// A cancellation whose future panics as it goes notifies all the same.
///
/// The notification is what tells a thread waiting with this as its last task that it has
/// nothing left to wait for, and a destructor of somebody else's that panicked is no reason
/// to leave that thread waiting.
#[test]
#[timeout(15000)]
fn a_panic_in_a_cancelled_futures_drop_still_notifies() {
    struct PanicOnDrop;

    impl Drop for PanicOnDrop {
        fn drop(&mut self) {
            panic!("the future's drop panicked on purpose");
        }
    }

    let runtime = runtime();
    let handle = {
        let marker = PanicOnDrop;
        runtime.spawn("a task that never finishes", async move {
            let _marker = marker;
            std::future::pending::<()>().await;
        })
    };
    // Polled here, so that the cancellation finds the future idle and the drop of it is this
    // thread's to make.
    drive(&runtime);
    take_wake_up(&runtime);

    let cancelled = catch_unwind(AssertUnwindSafe(|| drop(handle)));

    // The panic is the caller's to see, where the handle was let go of.
    assert!(cancelled.is_err());
    assert!(runtime.core.remote.wake_pending());
    assert_eq!(runtime.core.scheduler.live_tasks(), 0);
}

#[test]
#[timeout(15000)]
fn a_ready_task_is_queued_once_however_often_it_is_woken() {
    let runtime = runtime();
    let scheduler = &runtime.core.scheduler;
    let handle = runtime.spawn("a task that never finishes", std::future::pending::<()>());
    let waker = scheduler.waker(handle.0.id);

    for _ in 0..3 {
        waker.wake_by_ref();
    }

    assert_eq!(runtime.core.remote.ready_len(), 1);
    assert!(scheduler.run_one());
    assert!(!scheduler.run_one());
}

#[test]
#[timeout(15000)]
fn a_cancelled_futures_drop_may_spawn_on_the_scheduler() {
    struct SpawnOnDrop {
        runtime: LocalRuntime,
        ran: Rc<Cell<bool>>,
    }

    impl Drop for SpawnOnDrop {
        fn drop(&mut self) {
            let ran = self.ran.clone();
            self.runtime
                .spawn("a task spawned from a drop", async move {
                    ran.set(true);
                })
                .detach();
        }
    }

    let runtime = runtime();
    let ran = Rc::new(Cell::new(false));
    let handle = {
        let spawner = SpawnOnDrop {
            runtime: runtime.clone(),
            ran: ran.clone(),
        };
        runtime.spawn("a task that never finishes", async move {
            let _spawner = spawner;
            std::future::pending::<()>().await;
        })
    };

    drive(&runtime);
    drop(handle);

    assert!(!ran.get());
    drive(&runtime);
    assert!(ran.get());
}

#[test]
#[timeout(15000)]
fn live_tasks_counts_unfinished_futures_only() {
    let runtime = runtime();
    let done = runtime.spawn("a task that finishes at once", async {});
    let pending = runtime.spawn("a task that never finishes", std::future::pending::<()>());
    assert_eq!(runtime.core.scheduler.live_tasks(), 2);

    drive(&runtime);

    assert_eq!(runtime.core.scheduler.live_tasks(), 1);
    assert!(block_on(done).is_ok());

    drop(pending);

    assert_eq!(runtime.core.scheduler.live_tasks(), 0);
}

#[test]
#[timeout(15000)]
fn dropping_the_runtime_fails_pending_joins() {
    let runtime = runtime();
    let handle = runtime.spawn("a task that never finishes", std::future::pending::<()>());

    drive(&runtime);
    drop(runtime);

    assert!(block_on(handle).is_err());
}

/// A task dropped with its runtime drops its future before its handle hears of it, whether
/// it was polled before the runtime went or never was: whoever joins it finds whatever the
/// future held already gone, as they do where the task ran to its end.
#[test]
#[timeout(15000)]
fn a_task_dropped_with_its_runtime_drops_its_future_before_failing_its_handle() {
    for polled in [false, true] {
        let runtime = runtime();
        let handle = Rc::new(RefCell::new(None));
        let outcome_seen = Rc::new(Cell::new(None));
        let probe = ProbeOnDrop {
            handle: handle.clone(),
            outcome_seen: outcome_seen.clone(),
        };
        let task = runtime.spawn("a task that never finishes", async move {
            let _probe = probe;
            std::future::pending::<()>().await;
        });
        *handle.borrow_mut() = Some(task);
        if polled {
            drive(&runtime);
        }

        drop(runtime);

        assert_eq!(outcome_seen.get(), Some(false), "polled: {polled}");
        let task = handle.borrow_mut().take().unwrap();
        assert!(block_on(task).is_err());
    }
}

/// A name a spawner gave reads as it always has, and the place a task was spawned at, for one
/// that was given none, reads as a place: in its `Debug`, which a handle's prints, and in the
/// sentence the log line of a panicking task puts it in, written out here as that `error!`
/// writes it. No test sees the line logged itself.
#[test]
#[timeout(15000)]
fn a_name_reads_naturally_in_the_log_and_in_debug() {
    let given = Name::Given("socket reader".into());
    let location = Location::caller();
    let spawned_at = Name::SpawnedAt(location);

    assert_eq!(
        format!("The task {given} panicked"),
        "The task `socket reader` panicked"
    );
    assert_eq!(format!("{given:?}"), r#""socket reader""#);
    assert_eq!(
        format!("The task {spawned_at} panicked"),
        format!("The task spawned at {location} panicked")
    );
    assert_eq!(format!("{spawned_at:?}"), format!("spawned at {location}"));
    assert!(location.file().ends_with("tests.rs"));
}

/// Polls ready tasks until none is left, the way the thread driving the runtime does.
fn drive(runtime: &LocalRuntime) {
    while runtime.core.scheduler.run_one() {}
}

/// Takes the wake-up the runtime has written, if any, out of its channel, so that the next
/// one a test looks for is one written after this.
fn take_wake_up(runtime: &LocalRuntime) {
    runtime.core.reactor.wait(Some(Duration::ZERO)).unwrap();
    assert!(!runtime.core.remote.wake_pending());
}

/// A runtime of the test's own, driven by nobody but the test.
fn runtime() -> LocalRuntime {
    LocalRuntime::new().unwrap()
}

/// Sets the flag it holds when it is dropped.
struct SetOnDrop(Arc<AtomicBool>);

impl Drop for SetOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

/// Polls the task in `handle` once as it is dropped, and notes in `outcome_seen` whether
/// that task had an outcome for its handle yet.
struct ProbeOnDrop {
    handle: Rc<RefCell<Option<Task<()>>>>,
    outcome_seen: Rc<Cell<Option<bool>>>,
}

impl Drop for ProbeOnDrop {
    fn drop(&mut self) {
        let mut handle = self.handle.borrow_mut();
        let Some(task) = handle.as_mut() else {
            return;
        };
        let polled = Pin::new(task).poll(&mut Context::from_waker(Waker::noop()));
        self.outcome_seen.set(Some(polled.is_ready()));
    }
}
