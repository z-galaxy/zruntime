//! The wait on Redox: a pause on the runtime's timer, after which the status of the child is looked
//! at again.
//!
//! Redox has no other wait that leaves the child unreaped. It has no pidfd and no kqueue for the
//! runtime to watch. Its C library has no `waitid`, and its `waitpid` fails with `EINVAL` where it
//! is asked to leave the child as it is (`WNOWAIT`), so the pool has nothing to wait with either.

use std::{io, time::Duration};

use crate::{Mode, Runtime};

/// The timer that [`Child::status`](crate::process::Child::status) uses to pause between two looks
/// at the status of its process.
///
/// It holds no descriptor and no thread, and knows nothing of the process. The
/// [module documentation](super) describes the waits of the other platforms.
pub(crate) struct Exit<M>
where
    M: Mode,
{
    runtime: Runtime<M>,
}

impl<M> Exit<M>
where
    M: Mode,
{
    /// The wait for a process spawned on `runtime`, whose timer it uses.
    ///
    /// This never fails. It returns a result because the waits of the other platforms can fail
    /// here.
    pub(crate) fn new(runtime: &Runtime<M>, _child: &std::process::Child) -> io::Result<Self> {
        Ok(Self {
            runtime: runtime.clone(),
        })
    }

    /// Waits for [`RECHECK`], whether or not the process exits in the meantime.
    ///
    /// The caller looks at the status of the child after each wait, and waits again as long as
    /// there is none. Dropping the future loses nothing: the next call starts a new pause.
    pub(crate) async fn wait(&mut self, _child: &std::process::Child) -> io::Result<()> {
        self.runtime.sleep(RECHECK).await;

        Ok(())
    }
}

/// How long the wait pauses for between two looks at the status of the child.
///
/// With a longer pause, a wait notices the exit later. With a shorter one, the thread wakes up more
/// often while the child runs.
const RECHECK: Duration = Duration::from_millis(10);
