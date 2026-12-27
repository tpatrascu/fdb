use libc::{self as c, sock_filter};

/// No parsing of the code mapping before this succeeds.
pub(super) fn restrict(parent: i32, thread: i32) -> bool {
    let zero = c::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: all prctl arguments here are integers. The rlimit is live
    // through setrlimit. Check the original parent AND launching thread
    // after arming the signal, including exit before the child ran.
    unsafe {
        if c::prctl(c::PR_SET_PDEATHSIG, c::SIGKILL, 0, 0, 0) != 0
            || c::getppid() != parent
            || parent <= 0
            || thread <= 0
            || c::syscall(c::SYS_tgkill, parent, thread, 0) != 0
            || c::setrlimit(c::RLIMIT_CORE, &zero) != 0
            || c::prctl(c::PR_SET_DUMPABLE, 0, 0, 0, 0) != 0
            || c::prctl(c::PR_SET_TSC, c::PR_TSC_SIGSEGV, 0, 0, 0) != 0
        {
            return false;
        }
        // Linux UAPI PR_SET_SPECULATION_CTRL, STORE_BYPASS and
        // INDIRECT_BRANCH, PR_SPEC_FORCE_DISABLE.
        for feature in [0, 1] {
            if c::prctl(53, feature, 8, 0, 0) != 0 {
                return false;
            }
        }
        if c::prctl(c::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0 {
            return false;
        }
    }
    filter(true)
}

fn load(offset: u32) -> sock_filter {
    sock_filter {
        code: (c::BPF_LD | c::BPF_W | c::BPF_ABS) as u16,
        jt: 0,
        jf: 0,
        k: offset,
    }
}
fn equal(value: u32) -> sock_filter {
    sock_filter {
        code: (c::BPF_JMP | c::BPF_JEQ | c::BPF_K) as u16,
        jt: 0,
        jf: 1,
        k: value,
    }
}
fn ret(value: u32) -> sock_filter {
    sock_filter {
        code: (c::BPF_RET | c::BPF_K) as u16,
        jt: 0,
        jf: 0,
        k: value,
    }
}

fn bpf_program(loading: bool) -> [sock_filter; 18] {
    let allow = ret(c::SECCOMP_RET_ALLOW);
    let kill = ret(c::SECCOMP_RET_KILL_PROCESS);
    let memory = if loading { allow } else { kill };
    // seccomp_data: nr @0, arch @4, args[1] @24. Compare the entire
    // syscall number, so x32 numbers cannot alias the x86-64 allowlist.
    let mut arch = equal(0xc000003e);
    arch.jt = 1;
    arch.jf = 0;
    let mut futex = equal(c::SYS_futex as u32);
    futex.jt = 1;
    futex.jf = 0;
    [
        load(4),
        arch,
        kill,
        load(0),
        equal(c::SYS_mmap as u32),
        memory,
        equal(c::SYS_mprotect as u32),
        memory,
        equal(c::SYS_seccomp as u32),
        memory,
        futex,
        kill,
        load(24),
        equal(c::FUTEX_WAIT as u32),
        allow,
        equal(c::FUTEX_WAKE as u32),
        allow,
        kill,
    ]
}

pub(super) fn filter(loading: bool) -> bool {
    let mut program = bpf_program(loading);
    let filter = c::sock_fprog {
        len: program.len() as u16,
        filter: program.as_mut_ptr(),
    };
    // SAFETY: the kernel copies the initialized BPF array during this
    // syscall. The process is single-threaded and cannot create threads.
    unsafe { c::syscall(c::SYS_seccomp, c::SECCOMP_SET_MODE_FILTER, 0, &filter) == 0 }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Exact classic-BPF evaluator for `seccomp_data` (nr @0, arch @4, args[1] @24).
    fn eval_bpf(program: &[sock_filter], nr: u32, arch: u32, arg1: u32) -> u32 {
        let mut pc = 0usize;
        let mut acc = 0u32;
        loop {
            let insn = program[pc];
            let ld = (c::BPF_LD | c::BPF_W | c::BPF_ABS) as u16;
            let jeq = (c::BPF_JMP | c::BPF_JEQ | c::BPF_K) as u16;
            let ret_k = (c::BPF_RET | c::BPF_K) as u16;
            if insn.code == ld {
                acc = match insn.k {
                    0 => nr,
                    4 => arch,
                    24 => arg1,
                    other => panic!("unexpected seccomp_data offset {other}"),
                };
                pc += 1;
            } else if insn.code == jeq {
                pc += 1 + usize::from(if acc == insn.k { insn.jt } else { insn.jf });
            } else if insn.code == ret_k {
                return insn.k;
            } else {
                panic!("unexpected BPF opcode {:#x}", insn.code);
            }
        }
    }

    #[test]
    fn exhaustive_seccomp_policy_allows_only_nu2_syscalls() {
        const ARCH_X86_64: u32 = 0xc000_003e;
        const X32_BIT: u32 = 0x4000_0000;
        let allow = c::SECCOMP_RET_ALLOW;
        let kill = c::SECCOMP_RET_KILL_PROCESS;

        for loading in [true, false] {
            let prog = bpf_program(loading);
            // Non-x86-64 architectures are always killed, even for SYS_futex.
            for bad_arch in [0u32, 0x4000_0003, 0xc000_00b7, u32::MAX] {
                assert_eq!(
                    eval_bpf(&prog, c::SYS_futex as u32, bad_arch, c::FUTEX_WAIT as u32),
                    kill
                );
                assert_eq!(eval_bpf(&prog, c::SYS_mmap as u32, bad_arch, 0), kill);
            }
            // Exhaustive sweep over all Linux syscall numbers 0..=1024 plus x32 aliases and extremes.
            for nr in (0u32..=1024)
                .chain((0u32..=512).map(|n| n | X32_BIT))
                .chain([u32::MAX - 1, u32::MAX])
            {
                if nr == c::SYS_futex as u32 {
                    for op in (0u32..=512).chain([u32::MAX]) {
                        let expected = if op == c::FUTEX_WAIT as u32 || op == c::FUTEX_WAKE as u32 {
                            allow
                        } else {
                            kill
                        };
                        assert_eq!(
                            eval_bpf(&prog, nr, ARCH_X86_64, op),
                            expected,
                            "loading={loading} futex op={op}"
                        );
                    }
                } else {
                    let allowed_while_loading = nr == c::SYS_mmap as u32
                        || nr == c::SYS_mprotect as u32
                        || nr == c::SYS_seccomp as u32;
                    let expected = if loading && allowed_while_loading {
                        allow
                    } else {
                        kill
                    };
                    for arg1 in [0u32, 1, 128] {
                        assert_eq!(
                            eval_bpf(&prog, nr, ARCH_X86_64, arg1),
                            expected,
                            "loading={loading} nr={nr} arg1={arg1}"
                        );
                    }
                }
            }
        }
    }
}
