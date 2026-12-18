use std::{convert::Infallible, str::FromStr};

use strum::IntoStaticStr;

#[derive(Clone, Copy, Debug, Default, IntoStaticStr, PartialEq, Eq)]
pub enum RedisWriteMethod {
    #[default]
    #[strum(serialize = "restore")]
    Restore,

    #[strum(serialize = "rewrite")]
    Rewrite,
}

impl FromStr for RedisWriteMethod {
    type Err = Infallible;
    fn from_str(str: &str) -> Result<Self, Self::Err> {
        match str {
            "rewrite" => Ok(Self::Rewrite),
            _ => Ok(Self::Restore),
        }
    }
}
