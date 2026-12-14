use std::{
    collections::{hash_map::Entry, HashMap},
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    sync::{Arc, Mutex},
};

use crate::ServerConfig;

/// Shared by the listeners in one set. The lock covers only counter changes.
#[derive(Debug)]
pub(crate) struct SessionBudget {
    max_sessions: usize,
    max_per_source: usize,
    ipv4_prefix: u8,
    ipv6_prefix: u8,
    usage: Mutex<Usage>,
}

#[derive(Debug, Default)]
struct Usage {
    total: usize,
    by_source: HashMap<IpAddr, usize>,
}

#[derive(Debug)]
pub(crate) enum SessionLimit {
    Total {
        cap: usize,
    },
    Source {
        cap: usize,
        network: IpAddr,
        prefix: u8,
    },
}

impl SessionBudget {
    pub(crate) fn new(config: &ServerConfig) -> Arc<Self> {
        let (ipv4_prefix, ipv6_prefix) = config.source_prefix_lengths();
        Arc::new(Self {
            max_sessions: config.max_sessions(),
            max_per_source: config.max_sessions_per_source(),
            ipv4_prefix,
            ipv6_prefix,
            usage: Mutex::default(),
        })
    }

    pub(crate) fn reserve(self: &Arc<Self>, ip: IpAddr) -> Result<SessionPermit, SessionLimit> {
        let source = (self.max_per_source != 0).then(|| self.source_network(ip));
        let mut usage = self.usage.lock().unwrap();
        if usage.total >= self.max_sessions {
            return Err(SessionLimit::Total {
                cap: self.max_sessions,
            });
        }
        if let Some((network, prefix)) = source {
            let count = usage.by_source.entry(network).or_default();
            if *count >= self.max_per_source {
                return Err(SessionLimit::Source {
                    cap: self.max_per_source,
                    network,
                    prefix,
                });
            }
            *count += 1;
        }
        usage.total += 1;
        Ok(SessionPermit {
            budget: Arc::clone(self),
            network: source.map(|(network, _)| network),
        })
    }

    fn source_network(&self, ip: IpAddr) -> (IpAddr, u8) {
        match ip.to_canonical() {
            IpAddr::V4(addr) => {
                let prefix = self.ipv4_prefix;
                let mask = u32::MAX.checked_shl(32 - u32::from(prefix)).unwrap_or(0);
                (Ipv4Addr::from(u32::from(addr) & mask).into(), prefix)
            }
            IpAddr::V6(addr) => {
                let prefix = self.ipv6_prefix;
                let mask = u128::MAX.checked_shl(128 - u32::from(prefix)).unwrap_or(0);
                (Ipv6Addr::from(u128::from(addr) & mask).into(), prefix)
            }
        }
    }
}

/// Returns capacity on a failed open or when the owning session is removed.
#[derive(Debug)]
pub(crate) struct SessionPermit {
    budget: Arc<SessionBudget>,
    network: Option<IpAddr>,
}

impl Drop for SessionPermit {
    fn drop(&mut self) {
        let mut usage = self.budget.usage.lock().unwrap();
        usage.total -= 1;
        if let Some(network) = self.network {
            let Entry::Occupied(mut count) = usage.by_source.entry(network) else {
                unreachable!("a reserved source must have a count");
            };
            *count.get_mut() -= 1;
            if *count.get() == 0 {
                count.remove();
            }
        }
    }
}
