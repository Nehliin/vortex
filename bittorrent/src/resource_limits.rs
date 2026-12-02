use std::io;

#[cfg(any(target_env = "gnu", target_env = "uclibc"))]
use libc::__rlimit_resource_t as RlimitResource;
#[cfg(not(any(target_env = "gnu", target_env = "uclibc")))]
use libc::c_int as RlimitResource;

use crate::torrent::{Config, Error};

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

fn positive_sysconf(name: libc::c_int) -> io::Result<u128> {
    // SAFETY: sysconf takes no pointers and reports unsupported query names through errno.
    let value = unsafe { libc::sysconf(name) };
    if value == -1 {
        return Err(io::Error::last_os_error());
    }
    if value <= 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Expected a positive system configuration value",
        ));
    }
    Ok(value as u128)
}

fn page_size() -> io::Result<u128> {
    let size = positive_sysconf(libc::_SC_PAGESIZE)?;
    if !size.is_power_of_two() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "System page size is not a power of two",
        ));
    }
    Ok(size)
}

fn memlock_budget(storage: u128, percent: u32) -> Result<(u128, u128), Error> {
    let overflow = || io::Error::new(io::ErrorKind::InvalidInput, "MEMLOCK budget overflow");
    let headroom = storage
        .checked_mul(u128::from(percent))
        .ok_or_else(overflow)?
        .div_ceil(100);
    let required = storage.checked_add(headroom).ok_or_else(overflow)?;
    Ok((headroom, required))
}

fn memlock_inspection_failure(
    strict: bool,
    resource: &'static str,
    source: io::Error,
) -> Result<Option<String>, Error> {
    if strict {
        log::warn!("Could not read {resource}: {source}");
        Err(Error::Io(source))
    } else {
        Ok(Some(format!(
            "Could not read {resource}: {source}\n\
             MEMLOCK check unavailable; attempting startup because memlock_strict=false."
        )))
    }
}

fn memlock_diagnostic(
    config: &Config,
    limit: io::Result<libc::rlimit>,
    page_size: io::Result<u128>,
) -> Result<Option<String>, Error> {
    let config = config.validate_ring_config()?;
    let limit = match limit {
        Ok(limit) => limit,
        Err(error) => {
            return memlock_inspection_failure(config.memlock_strict, "RLIMIT_MEMLOCK", error);
        }
    };
    if limit.rlim_cur == libc::RLIM_INFINITY {
        return Ok(None);
    }
    let page_size = match page_size {
        Ok(size) => size,
        Err(error) => {
            return memlock_inspection_failure(config.memlock_strict, "system page size", error);
        }
    };
    let storage = config.estimated_ring_storage_bytes(page_size)?;
    let (headroom, required) = memlock_budget(storage, config.memlock_headroom_percent)?;
    if limit.rlim_cur as u128 >= required {
        return Ok(None);
    }
    let insufficient_storage = (limit.rlim_cur as u128) < storage;
    let required_kib = if insufficient_storage {
        storage
    } else {
        required
    }
    .div_ceil(1024);
    let shell_bytes = required_kib.checked_mul(1024).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "MEMLOCK shell setting overflow",
        )
    })?;
    let guidance = if limit.rlim_max == libc::RLIM_INFINITY || shell_bytes <= limit.rlim_max as u128
    {
        format!("Run `ulimit -Sl {required_kib}` in the launching shell, or reduce queue sizes.")
    } else {
        format!(
            "The shell setting of {required_kib} KiB exceeds the hard limit. Reduce queue sizes or arrange a higher hard limit."
        )
    };
    let reason = if insufficient_storage {
        "Estimated ring storage exceeds the RLIMIT_MEMLOCK soft limit."
    } else {
        "Estimated ring storage fits, but the RLIMIT_MEMLOCK soft limit is below the recommended headroom."
    };
    let mut message = format!(
        "{reason}\n\
         Storage: {storage} bytes; headroom: {headroom} bytes ({}%); budget: {required} bytes.\n\
         Effective SQ: {}; CQ: {}; buffer-ring entries: {}.\n\
         Limits in bytes: soft {}; hard {} (`ulimit -Sl` / `ulimit -Hl` show KiB).\n\
         {guidance}\nKernel accounting varies; the soft limit is not remaining shared capacity.",
        config.memlock_headroom_percent,
        config.sq_size,
        config.cq_size,
        config.read_buffer_pool_size,
        limit_text(limit.rlim_cur),
        limit_text(limit.rlim_max),
    );
    if insufficient_storage {
        Err(Error::ResourceBudget(message))
    } else {
        message.push_str("\nAttempting startup; headroom is advisory.");
        Ok(Some(message))
    }
}

fn memlock_preflight(config: &Config, status: io::Result<String>) -> Result<Option<String>, Error> {
    const CAP_IPC_LOCK: u32 = 14;
    let effective = status.and_then(|status| {
        status
            .lines()
            .find_map(|line| line.strip_prefix("CapEff:"))
            .and_then(|value| u64::from_str_radix(value.trim(), 16).ok())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "Invalid or missing CapEff"))
    });
    match effective {
        // CAP_IPC_LOCK bypasses RLIMIT_MEMLOCK without changing the configured limit.
        Ok(bits) if bits & (1 << CAP_IPC_LOCK) != 0 => return Ok(None),
        Ok(_) => {}
        Err(error) => {
            return memlock_inspection_failure(
                config.memlock_strict,
                "effective capabilities",
                error,
            );
        }
    }
    memlock_diagnostic(config, read_limit(libc::RLIMIT_MEMLOCK), page_size())
}

pub(crate) fn check_memlock_limit(config: &Config) -> Result<(), Error> {
    // Linux capabilities belong to the calling thread, not necessarily the thread-group leader.
    if let Some(warning) =
        memlock_preflight(config, std::fs::read_to_string("/proc/thread-self/status"))?
    {
        log::warn!("{warning}");
    }
    Ok(())
}

pub(crate) fn limit_text(limit: libc::rlim_t) -> String {
    if limit == libc::RLIM_INFINITY {
        "unlimited".to_owned()
    } else {
        limit.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::error::Error as _;

    #[test]
    fn effective_ipc_lock_skips_memlock_estimation() {
        let config = Config {
            memlock_strict: true,
            sq_size: 0,
            ..Config::default()
        };
        // An invalid estimate would fail if the budget checks were reached.
        assert!(
            memlock_preflight(&config, Ok("CapEff:\t0000000000004000\n".into()))
                .unwrap()
                .is_none()
        );
        for status in [
            "CapEff:\t0000000000000000\n",
            "CapPrm:\t0000000000004000\nCapEff:\t0000000000000000\n",
            "CapEff:\t0000000000002000\n",
        ] {
            assert!(matches!(
                memlock_preflight(&config, Ok(status.into())),
                Err(Error::Io(error)) if error.kind() == io::ErrorKind::InvalidInput
            ));
        }
    }

    #[test]
    fn capability_inspection_failure_uses_existing_inspection_policy() {
        for strict in [false, true] {
            let config = Config {
                memlock_strict: strict,
                ..Config::default()
            };
            for status in [
                Ok(String::new()),
                Ok("CapEff:\tnot-hex\n".into()),
                Err(io::Error::from_raw_os_error(libc::EACCES)),
            ] {
                let result = memlock_preflight(&config, status);
                if strict {
                    assert!(matches!(result, Err(Error::Io(_))));
                } else {
                    assert!(result.unwrap().unwrap().contains("check unavailable"));
                }
            }
        }
    }

    #[test]
    fn limit_read_failure_preserves_errno() {
        assert_eq!(
            read_limit(RlimitResource::MAX).unwrap_err().raw_os_error(),
            Some(libc::EINVAL)
        );
    }

    #[test]
    fn sysconf_failure_preserves_errno() {
        assert_eq!(
            positive_sysconf(-1).unwrap_err().raw_os_error(),
            Some(libc::EINVAL)
        );
        assert!(page_size().unwrap().is_power_of_two());
    }

    #[test]
    fn memlock_requires_base_storage_but_only_warns_for_headroom() {
        for strict in [false, true] {
            let config = Config {
                memlock_strict: strict,
                ..Config::default()
            };
            for (soft, rejected, warned) in [
                (0, true, false),
                (356351, true, false),
                (356352, false, true),
                (712703, false, true),
                (712704, false, false),
                (712705, false, false),
            ] {
                let result = memlock_diagnostic(
                    &config,
                    Ok(libc::rlimit {
                        rlim_cur: soft,
                        rlim_max: 8388608,
                    }),
                    Ok(4096),
                );
                if rejected {
                    assert!(matches!(result, Err(Error::ResourceBudget(_))));
                } else {
                    assert_eq!(result.unwrap().is_some(), warned);
                }
            }
        }
        let no_headroom = Config {
            memlock_headroom_percent: 0,
            ..Config::default()
        };
        assert!(
            memlock_diagnostic(
                &no_headroom,
                Ok(libc::rlimit {
                    rlim_cur: 356352,
                    rlim_max: 8388608
                }),
                Ok(4096)
            )
            .unwrap()
            .is_none()
        );
        assert_eq!(memlock_budget(3, 50).unwrap(), (2, 5));
        assert!(matches!(
            memlock_budget(u128::MAX, 1),
            Err(Error::Io(error)) if error.kind() == io::ErrorKind::InvalidInput
        ));
    }

    #[test]
    fn memlock_diagnostics_respect_hard_and_unlimited_limits() {
        let config = Config::default();
        let limit = |soft, hard| {
            Ok(libc::rlimit {
                rlim_cur: soft,
                rlim_max: hard,
            })
        };
        let warning = memlock_diagnostic(&config, limit(0, 0), Ok(4096))
            .unwrap_err()
            .to_string();
        assert!(!warning.contains("ulimit -Sl 348"));
        assert!(warning.contains("exceeds the hard limit"));
        let warning = memlock_diagnostic(&config, limit(0, libc::RLIM_INFINITY), Ok(4096))
            .unwrap_err()
            .to_string();
        assert!(warning.contains("hard unlimited"));
        assert!(warning.contains("ulimit -Sl 348"));
        assert!(
            memlock_diagnostic(
                &config,
                limit(libc::RLIM_INFINITY, libc::RLIM_INFINITY),
                Err(io::Error::from_raw_os_error(libc::EINVAL))
            )
            .unwrap()
            .is_none()
        );
        let invalid = Config {
            sq_size: 0,
            ..config
        };
        assert!(
            memlock_diagnostic(
                &invalid,
                limit(libc::RLIM_INFINITY, libc::RLIM_INFINITY),
                Ok(4096)
            )
            .is_err()
        );
        let fractional = Config {
            memlock_headroom_percent: 1,
            ..config
        };
        let warning = memlock_diagnostic(&fractional, limit(356352, 359916), Ok(4096))
            .unwrap()
            .unwrap();
        assert!(warning.contains("exceeds the hard limit"));
        assert!(!warning.contains("ulimit -Sl 352"));
    }

    #[test]
    fn memlock_inspection_errors_warn_or_preserve_the_source_in_strict_mode() {
        for strict in [false, true] {
            let config = Config {
                memlock_strict: strict,
                ..Config::default()
            };
            for failed_limit in [true, false] {
                let limit = if failed_limit {
                    Err(io::Error::from_raw_os_error(libc::EPERM))
                } else {
                    Ok(libc::rlimit {
                        rlim_cur: 8192,
                        rlim_max: 8192,
                    })
                };
                let page = if failed_limit {
                    Ok(4096)
                } else {
                    Err(io::Error::from_raw_os_error(libc::EPERM))
                };
                let result = memlock_diagnostic(&config, limit, page);
                if strict {
                    let error = result.unwrap_err();
                    assert!(matches!(&error, Error::Io(_)));
                    assert_eq!(
                        error
                            .source()
                            .unwrap()
                            .downcast_ref::<io::Error>()
                            .unwrap()
                            .raw_os_error(),
                        Some(libc::EPERM)
                    );
                } else {
                    assert!(result.unwrap().unwrap().contains("check unavailable"));
                }
            }
        }
    }
}
