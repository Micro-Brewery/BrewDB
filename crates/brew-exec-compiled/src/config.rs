//! Query compiler configuration and build capabilities.
use crate::{Ablate, Switch, Tier};
use brew_common::config::{ALL, ConfigKey, RegistryBuilder, text_of};
use brew_common::{Error, Result};

pub const TIER: ConfigKey<Tier> = ConfigKey::new("qc_tier");
pub const SWITCH: ConfigKey<Switch> = ConfigKey::new("qc_switch");
pub const MORSEL: ConfigKey<usize> = ConfigKey::new("qc_morsel");
pub const ABLATE: ConfigKey<Ablate> = ConfigKey::new("qc_ablate");

pub fn register(r: &mut RegistryBuilder) -> Result<()> {
    r.register(
        TIER,
        ALL,
        &[],
        Tier::Auto,
        |value| {
            let written = text_of(value);
            let names: Vec<&str> = Tier::ALL.iter().map(|t| t.name()).collect();
            let tier = Tier::from_name(&written).ok_or_else(|| {
                Error::invalid_input(format!(
                    "qc_tier is one of {}, not {written}",
                    names.join(", ")
                ))
            })?;
            if !tier.built() {
                return Err(Error::invalid_input(format!("qc_tier {tier} needs {}", tier.needs())));
            }
            Ok(tier)
        },
        ToString::to_string,
    )?;
    r.register(
        SWITCH,
        ALL,
        &[],
        Switch::Off,
        |value| {
            let written = text_of(value);
            let switch = Switch::from_name(&written).ok_or_else(|| {
                Error::invalid_input(format!(
                    "qc_switch is off, every:<n> or random:<seed>, not {written}"
                ))
            })?;
            Ok(switch)
        },
        ToString::to_string,
    )?;
    r.register(
        MORSEL,
        ALL,
        &[],
        0,
        |value| {
            let written = text_of(value);
            let rows = written.trim().parse::<usize>().map_err(|_| {
                Error::invalid_input(format!("qc_morsel is a number of rows, not {written}"))
            })?;
            Ok(rows)
        },
        ToString::to_string,
    )?;
    r.register(
        ABLATE,
        ALL,
        &[],
        Ablate::NONE,
        |value| {
            let written = text_of(value);
            let ablate = Ablate::parse(&written).ok_or_else(|| {
                let names: Vec<&str> = Ablate::ALL.iter().map(|&(n, _)| n).collect();
                Error::invalid_input(format!(
                    "qc_ablate is a list of {}, all or none, not {written}",
                    names.join(", ")
                ))
            })?;
            Ok(ablate)
        },
        ToString::to_string,
    )?;
    Ok(())
}
