use std::{fs, io};

#[cfg(any(target_env = "gnu", target_env = "uclibc"))]
use libc::__rlimit_resource_t as RlimitResource;
#[cfg(not(any(target_env = "gnu", target_env = "uclibc")))]
use libc::c_int as RlimitResource;

use crate::torrent::Error;

// Spare slots for temporary files, accepted sockets, and the embedding application.
const FD_HEADROOM: libc::rlim_t = 32;

pub(crate) fn read_limit(resource: RlimitResource) -> io::Result<libc::rlimit> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: the output points to initialized, writable storage that outlives the call.
    if unsafe { libc::getrlimit(resource, &mut limit) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(limit)
}

pub(crate) fn limit_text(limit: libc::rlim_t) -> String {
    if limit == libc::RLIM_INFINITY {
        "unlimited".to_owned()
    } else {
        limit.to_string()
    }
}

fn check_descriptor_budget(
    max_connections: usize,
    limit: &libc::rlimit,
    occupied: libc::rlim_t,
) -> Result<(), Error> {
    let additional = (max_connections as libc::rlim_t).saturating_add(FD_HEADROOM);
    let required = occupied.saturating_add(additional);
    if limit.rlim_cur == libc::RLIM_INFINITY || limit.rlim_cur >= required {
        return Ok(());
    }

    let available = limit.rlim_cur.saturating_sub(occupied);
    let guidance = if limit.rlim_max == libc::RLIM_INFINITY || required <= limit.rlim_max {
        format!("Consider `ulimit -Sn {required}` in the launching shell before the next start.")
    } else {
        format!(
            "The estimated requirement of {required} exceeds the current hard limit. \
             Close files, reduce max_connections, or arrange a higher hard limit (`ulimit -Hn`)."
        )
    };
    Err(Error::FileDescriptorHeadroomExhausted(format!(
        "Estimated file descriptor headroom is insufficient (RLIMIT_NOFILE).\n\
         After allowing for the new ring, approximately {available} slots are available; \
         {additional} are needed ({max_connections} peers + {FD_HEADROOM} spare).\n\
         Soft limit: {}; hard limit: {}.\n{guidance}",
        limit_text(limit.rlim_cur),
        limit_text(limit.rlim_max),
    )))
}

/// A conservative snapshot estimate, not a reservation for future opens.
pub(crate) fn check_file_descriptor_limit(max_connections: usize) -> Result<(), Error> {
    let limit = read_limit(libc::RLIMIT_NOFILE)?;
    if limit.rlim_cur == libc::RLIM_INFINITY {
        return Ok(());
    }
    // The count includes a temporary directory FD, so no extra +1 is needed for the ring.
    let occupied = fs::read_dir("/proc/thread-self/fd")?
        .try_fold(0_u64, |count, entry| entry.map(|_| count.saturating_add(1)))?;
    check_descriptor_budget(max_connections, &limit, occupied)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn descriptor_budget_reports_soft_and_hard_limit_guidance() {
        let limit = libc::rlimit {
            rlim_cur: 64,
            rlim_max: 128,
        };
        let error = check_descriptor_budget(16, &limit, 44).unwrap_err();
        assert!(error.to_string().contains("ulimit -Sn 92"));

        let error = check_descriptor_budget(64, &limit, 40).unwrap_err();
        assert!(error.to_string().contains("136"));
        assert!(!error.to_string().contains("ulimit -Sn"));
        let raised = libc::rlimit {
            rlim_cur: 64,
            rlim_max: 256,
        };
        let error = check_descriptor_budget(64, &raised, 40).unwrap_err();
        assert!(error.to_string().contains("ulimit -Sn 136"));
    }

    #[test]
    fn descriptor_budget_accepts_exact_and_unlimited_limits() {
        for (soft, expected) in [(51, false), (52, true), (libc::RLIM_INFINITY, true)] {
            let limit = libc::rlimit {
                rlim_cur: soft,
                rlim_max: libc::RLIM_INFINITY,
            };
            assert_eq!(check_descriptor_budget(16, &limit, 4).is_ok(), expected);
        }
        assert_eq!(limit_text(libc::RLIM_INFINITY), "unlimited");
    }

    #[test]
    fn descriptor_budget_saturates_large_estimates() {
        let limit = libc::rlimit {
            rlim_cur: 64,
            rlim_max: libc::RLIM_INFINITY,
        };
        let error = check_descriptor_budget(usize::MAX, &limit, 4).unwrap_err();
        assert!(
            error
                .to_string()
                .contains(&format!("ulimit -Sn {}", libc::rlim_t::MAX))
        );
    }
}
