//! Thread exit through a Mach notification on the port of each thread.

use std::mem::MaybeUninit;
use std::os::unix::thread::RawPthread;

use mach2::kern_return::{KERN_INVALID_ARGUMENT, KERN_INVALID_NAME, KERN_SUCCESS};
use mach2::mach_port::{
    mach_port_allocate, mach_port_deallocate, mach_port_mod_refs, mach_port_request_notification,
};
use mach2::mach_types::{thread_act_array_t, thread_act_t};
use mach2::message::{
    MACH_MSG_SUCCESS, MACH_MSG_TIMEOUT_NONE, MACH_MSG_TYPE_MAKE_SEND_ONCE, MACH_RCV_MSG, mach_msg,
    mach_msg_size_t,
};
use mach2::notify::{
    MACH_NOTIFY_DEAD_NAME, MACH_NOTIFY_PORT_DELETED, mach_dead_name_notification_t,
};
use mach2::port::{MACH_PORT_NULL, MACH_PORT_RIGHT_RECEIVE, mach_port_t};
use mach2::task::task_threads;
use mach2::traps::mach_task_self;
use mach2::vm::mach_vm_deallocate;

pub(crate) struct Watch {
    /// Receives one notification when a thread port goes away.
    notify: mach_port_t,
    /// Port name of each thread; `None` for a thread that exited before the
    /// request.
    threads: Vec<Option<mach_port_t>>,
}

impl Watch {
    /// Requests a notification for the port of each thread.
    ///
    /// Single-use per thread: [`Drop`] destroys `notify` without cancelling
    /// outstanding dead-name requests, so re-watching a live thread would see a
    /// stale request.
    ///
    /// The caller checks `is_finished` for each thread before and after this
    /// call. A thread that exited before can share its port name with a later
    /// thread, and a second request on one name panics. A thread that exits
    /// during the call gets no request, which [`Watch::wait`] reports, or a
    /// request on a port that reused its name.
    pub(crate) fn new(threads: &[RawPthread]) -> Self {
        // SAFETY: Nothing writes the task port after process start.
        let task = unsafe { mach_task_self() };
        let mut notify = MACH_PORT_NULL;
        // SAFETY: `notify` is valid for the write.
        let ret = unsafe { mach_port_allocate(task, MACH_PORT_RIGHT_RECEIVE, &raw mut notify) };
        assert_eq!(ret, KERN_SUCCESS, "mach_port_allocate failed");

        let threads = threads
            .iter()
            .map(|&thread| {
                // SAFETY: The caller holds the `JoinHandle`, so the thread is
                // not joined and `thread` is valid.
                let port = unsafe { libc::pthread_mach_thread_np(thread) };
                let mut previous = MACH_PORT_NULL;
                // SAFETY: `previous` is valid for the write.
                let ret = unsafe {
                    mach_port_request_notification(
                        task,
                        port,
                        MACH_NOTIFY_DEAD_NAME,
                        0,
                        notify,
                        MACH_MSG_TYPE_MAKE_SEND_ONCE,
                        &raw mut previous,
                    )
                };
                // The name of a thread that exited is gone or is a dead name.
                assert!(
                    matches!(ret, KERN_SUCCESS | KERN_INVALID_NAME | KERN_INVALID_ARGUMENT),
                    "mach_port_request_notification failed; ret={ret}"
                );
                assert_eq!(previous, MACH_PORT_NULL, "thread port already had a request");

                (ret == KERN_SUCCESS).then_some(port)
            })
            .collect();

        Self { notify, threads }
    }

    /// Blocks until a thread exits, then returns its index; returns at once
    /// for a thread that had exited before [`Watch::new`].
    pub(crate) fn wait(&self) -> usize {
        if let Some(index) = self.threads.iter().position(Option::is_none) {
            return index;
        }

        // SAFETY: All fields are integers, so zero is a valid value.
        let mut msg: mach_dead_name_notification_t = unsafe { MaybeUninit::zeroed().assume_init() };
        // SAFETY: `msg` is valid for a write of the size given.
        let ret = unsafe {
            mach_msg(
                &raw mut msg.not_header,
                MACH_RCV_MSG,
                0,
                size_of_val(&msg) as mach_msg_size_t,
                self.notify,
                MACH_MSG_TIMEOUT_NONE,
                MACH_PORT_NULL,
            )
        };
        assert_eq!(ret, MACH_MSG_SUCCESS, "mach_msg failed");
        // The two messages have the same layout.
        assert!(
            matches!(msg.not_header.msgh_id, MACH_NOTIFY_PORT_DELETED | MACH_NOTIFY_DEAD_NAME),
            "unexpected notification; id={}",
            msg.not_header.msgh_id
        );

        self.threads
            .iter()
            .position(|&port| port == Some(msg.not_port))
            .unwrap()
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        // SAFETY: `notify` is a receive right that this value owns.
        let ret = unsafe {
            mach_port_mod_refs(mach_task_self(), self.notify, MACH_PORT_RIGHT_RECEIVE, -1)
        };
        assert_eq!(ret, KERN_SUCCESS, "mach_port_mod_refs failed");
    }
}

pub(crate) fn thread_count() -> usize {
    // SAFETY: Nothing writes the task port after process start.
    let task = unsafe { mach_task_self() };
    let mut threads: thread_act_array_t = std::ptr::null_mut();
    let mut count = 0;
    // SAFETY: `threads` and `count` are valid for the writes.
    let ret = unsafe { task_threads(task, &raw mut threads, &raw mut count) };
    assert_eq!(ret, KERN_SUCCESS, "task_threads failed");

    // Release the port rights and the array that the call gave.
    for index in 0..count as usize {
        // SAFETY: The call gave `count` port names at `threads`.
        let ret = unsafe { mach_port_deallocate(task, *threads.add(index)) };
        assert_eq!(ret, KERN_SUCCESS, "mach_port_deallocate failed");
    }
    // SAFETY: The call allocated this range for the caller.
    let ret = unsafe {
        mach_vm_deallocate(
            task,
            threads as u64,
            (count as usize * size_of::<thread_act_t>()) as u64,
        )
    };
    assert_eq!(ret, KERN_SUCCESS, "mach_vm_deallocate failed");

    count as usize
}
