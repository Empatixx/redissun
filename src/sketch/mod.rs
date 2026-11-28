//! The probabilistic structures of Redis 8 (the RedisBloom module): Redisson's `RBloomFilterNative`, `RCuckooFilter`,
//! `RTopK` and `RCountMin`. Each is one key and the module's own commands; on a server without them every method
//! returns [`Error::Unsupported`].

pub(crate) mod bloom_filter_native;
pub(crate) mod count_min;
pub(crate) mod cuckoo_filter;
pub(crate) mod top_k;

use crate::error::{Error, Result};
use crate::object::Key;
use redis::Value;

/// How a command is sent: a write that may be sent again, a write sent at most once, or a read.
#[derive(Clone, Copy)]
pub(crate) enum Via {
    Write,
    Once,
    Read,
}

/// Sends `cmd` for `key`, turning "unknown command" into [`Error::Unsupported`] naming `object`.
pub(crate) async fn send<T: redis::FromRedisValue>(
    key: &Key,
    cmd: redis::Cmd,
    how: Via,
    object: &str,
) -> Result<T> {
    let result = match how {
        Via::Write => key.query(cmd).await,
        Via::Once => key.query_once(cmd).await,
        Via::Read => key.read(cmd).await,
    };
    result.map_err(|error| match &error {
        Error::Redis(message)
            if message.to_ascii_lowercase().contains("unknown command")
                || message
                    .to_ascii_lowercase()
                    .contains("unknown redis command") =>
        {
            Error::Unsupported(format!(
                "{object} needs Redis 8.0 or newer, or the RedisBloom module"
            ))
        }
        _ => error,
    })
}

/// The `[name, value, …]` reply of an `*.INFO` command as pairs.
pub(crate) fn fields(value: &Value) -> std::vec::Vec<(String, &Value)> {
    let items = crate::reply::array(value);
    items
        .chunks(2)
        .filter_map(|pair| match pair {
            [name, value] => crate::reply::text(name).map(|name| (name, value)),
            _ => None,
        })
        .collect()
}

pub(crate) fn field<'a>(fields: &[(String, &'a Value)], name: &str) -> Option<&'a Value> {
    fields
        .iter()
        .find(|(n, _)| n.eq_ignore_ascii_case(name))
        .map(|(_, v)| *v)
}

pub(crate) fn field_u64(fields: &[(String, &Value)], name: &str) -> u64 {
    field(fields, name)
        .and_then(crate::reply::number)
        .and_then(|n| u64::try_from(n).ok())
        .unwrap_or(0)
}

pub(crate) fn field_f64(fields: &[(String, &Value)], name: &str) -> f64 {
    field(fields, name)
        .and_then(|v| match v {
            Value::Double(d) => Some(*d),
            other => crate::reply::text(other)?.parse().ok(),
        })
        .unwrap_or(0.0)
}

/// An array of `0`/`1` replies, as booleans; a server error inside fails the call.
pub(crate) fn bools(value: &Value) -> Result<std::vec::Vec<bool>> {
    crate::reply::array(value)
        .iter()
        .map(|item| match item {
            Value::ServerError(e) => Err(Error::Redis(format!("{e:?}"))),
            Value::Boolean(b) => Ok(*b),
            other => Ok(crate::reply::number(other).unwrap_or(0) != 0),
        })
        .collect()
}

/// An array of counts.
pub(crate) fn counts(value: &Value) -> Result<std::vec::Vec<u64>> {
    crate::reply::array(value)
        .iter()
        .map(|item| match item {
            Value::ServerError(e) => Err(Error::Redis(format!("{e:?}"))),
            other => Ok(crate::reply::number(other)
                .and_then(|n| u64::try_from(n).ok())
                .unwrap_or(0)),
        })
        .collect()
}
