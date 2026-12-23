use super::*;
use crate::backend::fake_server;

pub(super) const R1: LbTargetSpec = LbTargetSpec::new("r1", Role::Replica);
pub(super) const R2: LbTargetSpec = LbTargetSpec::new("r2", Role::Replica);
pub(super) const R3: LbTargetSpec = LbTargetSpec::new("r3", Role::Replica);
pub(super) const P: LbTargetSpec = LbTargetSpec::new("p", Role::Primary);

#[derive(Debug, Clone, Copy)]
pub(super) struct LbTargetSpec {
    pub(super) name: &'static str,
    pub(super) role: Role,
    banned: bool,
    behind_lsn: bool,
    label: Option<&'static str>,
    label_required: bool,
    resharding_only: bool,
}

impl LbTargetSpec {
    pub(super) const fn new(name: &'static str, role: Role) -> Self {
        Self {
            name,
            role,
            banned: false,
            behind_lsn: false,
            label: None,
            label_required: false,
            resharding_only: false,
        }
    }

    pub(super) const fn banned(self) -> Self {
        Self {
            banned: true,
            ..self
        }
    }

    pub(super) const fn behind_lsn(self) -> Self {
        Self {
            behind_lsn: true,
            ..self
        }
    }

    pub(super) const fn labeled(self) -> Self {
        Self {
            label: Some(LABEL),
            ..self
        }
    }

    pub(super) const fn other_label(self) -> Self {
        Self {
            label: Some(OTHER_LABEL),
            ..self
        }
    }

    /// Requires a label; uses the request's label unless one is already set.
    pub(super) const fn label_required(self) -> Self {
        Self {
            label: match self.label {
                None => Some(LABEL),
                label => label,
            },
            label_required: true,
            ..self
        }
    }

    pub(super) const fn resharding_only(self) -> Self {
        Self {
            resharding_only: true,
            ..self
        }
    }
}

pub(super) const LABEL: &str = "reporting";
pub(super) const OTHER_LABEL: &str = "analytics";
pub(super) const REQUEST_LSN: u64 = 200;

pub(super) const LSN_WAIT_DISABLED: LsnWait = LsnWait {
    enabled: None,
    timeout: None,
    interval: None,
};

pub(super) const LSN_FALLBACK_ERROR: LoadBalancerConfig = LoadBalancerConfig {
    lsn_fallback: Some(LsnFallback::Error),
    ..READ.config
};

pub(super) const LABEL_FALLBACK_ANY: LoadBalancerConfig = LoadBalancerConfig {
    label_fallback: Some(LabelFallback::Any),
    ..READ.config
};

#[derive(Clone, Copy)]
pub(super) struct LbRequestSpec {
    pub(super) read_only: bool,
    pub(super) lsn: bool,
    pub(super) label: bool,
    pub(super) config: LoadBalancerConfig,
}

impl LbRequestSpec {
    pub(super) const fn with_config(self, config: LoadBalancerConfig) -> Self {
        Self { config, ..self }
    }

    pub(super) fn route(&self) -> Route {
        let mut route = Route::read(ShardWithPriority::default());
        if self.lsn {
            route.lsn = Some(REQUEST_LSN);
        }
        if self.label {
            route.label = Some(LABEL.into());
        }
        route
    }
}

pub(super) const READ: LbRequestSpec = LbRequestSpec {
    read_only: false,
    lsn: false,
    label: false,
    config: LoadBalancerConfig {
        lsn_fallback: None,
        label_fallback: None,
        lsn_wait: LSN_WAIT_DISABLED,
    },
};
pub(super) const READ_ONLY: LbRequestSpec = LbRequestSpec {
    read_only: true,
    ..READ
};
pub(super) const WITH_LSN: LbRequestSpec = LbRequestSpec { lsn: true, ..READ };
pub(super) const READ_ONLY_WITH_LSN: LbRequestSpec = LbRequestSpec {
    lsn: true,
    ..READ_ONLY
};
pub(super) const WITH_LABEL: LbRequestSpec = LbRequestSpec {
    label: true,
    ..READ
};
pub(super) const READ_ONLY_WITH_LABEL: LbRequestSpec = LbRequestSpec {
    label: true,
    ..READ_ONLY
};
pub(super) const WITH_LSN_AND_LABEL: LbRequestSpec = LbRequestSpec {
    lsn: true,
    label: true,
    ..READ
};
pub(super) const READ_ONLY_WITH_LSN_AND_LABEL: LbRequestSpec = LbRequestSpec {
    lsn: true,
    label: true,
    ..READ_ONLY
};

pub(super) fn target(spec: &LbTargetSpec) -> Target {
    let mut config = create_test_pool_config(fake_server::HOST, 5432);
    config.address.configured_role = spec.role;
    if let Some(label) = spec.label {
        config.config.labels = vec![label.into()];
    }
    config.config.label_required = spec.label_required;
    config.config.resharding_only = spec.resharding_only;

    let target = Target::new(Pool::new(&config), spec.role);
    let lsn = if spec.behind_lsn {
        REQUEST_LSN - 1
    } else {
        REQUEST_LSN
    };
    set_lsn_stats(&target, spec.role == Role::Replica, lsn);
    if spec.banned {
        target.ban.ban(Error::ManualBan, Duration::MAX);
    }
    target
}
