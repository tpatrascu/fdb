use crate::{Error, Launcher, Result, WorkerLauncher, WorkerProcess, worker_path};
use std::ffi::CString;
use std::mem::MaybeUninit;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::ptr;

pub struct WorkerHandles {
    pub arguments: OwnedFd,
    pub results: OwnedFd,
    pub code: OwnedFd,
}

struct Child {
    pid: libc::pid_t,
    reaped: bool,
}

impl Child {
    fn observe(&mut self, flags: i32) -> bool {
        while !self.reaped {
            // SAFETY: positive pid of our own child. No status pointer needed.
            let rc = unsafe { libc::waitpid(self.pid, ptr::null_mut(), flags) };
            if rc == 0 {
                return false;
            }
            if rc < 0 && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            self.reaped = true;
        }
        true
    }
}

impl WorkerProcess for Child {
    fn exited(&mut self) -> bool {
        self.observe(libc::WNOHANG)
    }
    fn terminate(&mut self) {
        if !self.exited() {
            // SAFETY: this process exclusively owns and reaps this child.
            unsafe {
                libc::kill(self.pid, libc::SIGKILL);
            }
        }
    }
    fn reap(&mut self) {
        self.observe(0);
    }
}

impl Drop for Child {
    fn drop(&mut self) {
        self.terminate();
        self.reap();
    }
}

fn duplicate(fd: &OwnedFd) -> Result<OwnedFd> {
    // SAFETY: duplicate a live descriptor above all three destinations,
    // even if the host originally had some standard descriptors closed.
    let new = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 3) };
    if new < 0 {
        return Err(Error::UdfUnavailable);
    }
    // SAFETY: successful fcntl transferred one new descriptor.
    Ok(unsafe { OwnedFd::from_raw_fd(new) })
}

impl WorkerLauncher for Launcher {
    fn launch(&self, handles: WorkerHandles) -> Result<Box<dyn WorkerProcess>> {
        let path = match &self.executable {
            Some(path) => path.clone(),
            None => worker_path().map_err(|_| Error::UdfUnavailable)?,
        };
        if !path.is_absolute() {
            return Err(Error::UdfUnavailable);
        }
        let path = CString::new(path.as_os_str().as_bytes()).map_err(|_| Error::UdfUnavailable)?;
        let sources = [
            duplicate(&handles.arguments)?,
            duplicate(&handles.results)?,
            duplicate(&handles.code)?,
        ];
        // These describe the actual spawner, which may be on another
        // thread or in a broker. The channel creator need not be its parent.
        let parent = CString::new(std::process::id().to_string()).unwrap();
        // SAFETY: gettid takes no arguments and returns a positive thread ID.
        let tid = unsafe { libc::syscall(libc::SYS_gettid) };
        let thread = CString::new(tid.to_string()).unwrap();
        let argv = [
            path.as_ptr().cast_mut(),
            parent.as_ptr().cast_mut(),
            thread.as_ptr().cast_mut(),
            ptr::null_mut(),
        ];
        let mut actions = MaybeUninit::uninit();
        // SAFETY: actions is initialized exactly once and destroyed even if
        // constructing an action or spawning fails. The three duplicates,
        // C path, argv and empty envp all outlive posix_spawn.
        unsafe {
            if libc::posix_spawn_file_actions_init(actions.as_mut_ptr()) != 0 {
                return Err(Error::UdfUnavailable);
            }
            let actions = actions.assume_init_mut();
            let mut pid = 0;
            let ok = sources.iter().enumerate().all(|(i, fd)| {
                libc::posix_spawn_file_actions_adddup2(actions, fd.as_raw_fd(), i as i32) == 0
            }) && close_from(actions)
                && libc::posix_spawn(
                    &mut pid,
                    path.as_ptr(),
                    actions,
                    ptr::null(),
                    argv.as_ptr(),
                    [ptr::null_mut()].as_ptr(),
                ) == 0;
            libc::posix_spawn_file_actions_destroy(actions);
            if !ok {
                return Err(Error::UdfUnavailable);
            }
            Ok(Box::new(Child { pid, reaped: false }))
        }
    }
}

fn close_from(actions: &mut libc::posix_spawn_file_actions_t) -> bool {
    // Resolve the extension at runtime so older libcs fail closed without
    // preventing an ordinary database application from starting.
    type CloseFrom = unsafe extern "C" fn(*mut libc::posix_spawn_file_actions_t, i32) -> i32;
    // SAFETY: the trusted host libc exports this C ABI. Never look up
    // symbols from a function file here.
    unsafe {
        let addr = libc::dlsym(
            libc::RTLD_DEFAULT,
            c"posix_spawn_file_actions_addclosefrom_np".as_ptr(),
        );
        !addr.is_null()
            && std::mem::transmute::<*mut libc::c_void, CloseFrom>(addr)(actions, 3) == 0
    }
}
