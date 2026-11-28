//! [`JsonBucket`] and [`JsonBuckets`], Redisson's `RJsonBucket` and `RJsonBuckets`: JSON documents of Redis 8 or the
//! RedisJSON module (`JSON.*`), edited in place by path.

use crate::error::{Error, Result};
use crate::lua::Lua;
use crate::object::{millis, HasKey, Key};
use bytes::Bytes;
use redis::Value;
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::fmt;
use std::future::{Future, IntoFuture};
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::LazyLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const OBJECT: &str = "JsonBucket";

static GET_AND_DELETE: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "local currValue = redis.call('json.get', KEYS[1]); \
         redis.call('del', KEYS[1]); \
         return currValue; ",
    )
});

/// Redisson's `setIfAbsent(value, ttl)`.
static SET_IF_ABSENT_TTL: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "local currValue = redis.call('json.set', KEYS[1], '$', ARGV[1], 'NX'); \
         if currValue ~= false then \
             redis.call('pexpire', KEYS[1], ARGV[2]); \
             return 1;\
         end;\
         return 0; ",
    )
});

/// Redisson's `setIfExists(value, ttl)`.
static SET_IF_EXISTS_TTL: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "local currValue = redis.call('json.set', KEYS[1], '$', ARGV[1], 'XX'); \
         if currValue ~= false then \
             redis.call('pexpire', KEYS[1], ARGV[2]); \
             return 1;\
         end;\
         return 0; ",
    )
});

static COMPARE_AND_DELETE: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "if redis.call('json.get', KEYS[1], ARGV[1]) == ARGV[2] then \
             redis.call('json.del', KEYS[1], ARGV[1]); \
             return 1 \
         else \
             return 0 end;",
    )
});

static COMPARE_AND_SET: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "if redis.call('json.get', KEYS[1], ARGV[1]) == ARGV[2] then \
             redis.call('json.set', KEYS[1], ARGV[1], ARGV[3]); \
             return 1 \
         else \
             return 0 end",
    )
});

static GET_AND_SET: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "local currValue = redis.call('json.get', KEYS[1]); \
         redis.call('json.set', KEYS[1], '$', ARGV[1]); \
         return currValue; ",
    )
});

static GET_AND_SET_TTL: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "local currValue = redis.call('json.get', KEYS[1]); \
         redis.call('json.set', KEYS[1], '$', ARGV[1]); \
         redis.call('pexpire', KEYS[1], ARGV[2]); \
         return currValue; ",
    )
});

static GET_AND_SET_PATH: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "local currValue = redis.call('json.get', KEYS[1], ARGV[1]); \
         redis.call('json.set', KEYS[1], ARGV[1], ARGV[2]); \
         return currValue; ",
    )
});

static GET_AND_EXPIRE: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "local currValue = redis.call('json.get', KEYS[1]); \
         redis.call('pexpire', KEYS[1], ARGV[1]); \
         return currValue; ",
    )
});

static GET_AND_EXPIRE_AT: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "local currValue = redis.call('json.get', KEYS[1]); \
         redis.call('pexpireat', KEYS[1], ARGV[1]); \
         return currValue; ",
    )
});

static GET_AND_PERSIST: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "local currValue = redis.call('json.get', KEYS[1]); \
         redis.call('persist', KEYS[1]); \
         return currValue; ",
    )
});

static SET_TTL: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "redis.call('json.set', KEYS[1], '$', ARGV[1]); \
         redis.call('pexpire', KEYS[1], ARGV[2]); ",
    )
});

static SET_KEEP_TTL: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "local ttl = redis.call('pttl', KEYS[1]);\
         redis.call('json.set', KEYS[1], '$', ARGV[1]); \
         if ttl > 0 then \
             redis.call('pexpire', KEYS[1], ttl); \
         end;",
    )
});

/// The type of a JSON value, Redisson's `JsonType`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum JsonType {
    /// `object`.
    Object,
    /// `array`.
    Array,
    /// `string`.
    String,
    /// `integer`.
    Integer,
    /// `number`.
    Number,
    /// `boolean`.
    Boolean,
    /// `null`.
    Null,
}

impl JsonType {
    fn parse(text: &str) -> Option<Self> {
        Some(match text {
            "object" => JsonType::Object,
            "array" => JsonType::Array,
            "string" => JsonType::String,
            "integer" => JsonType::Integer,
            "number" => JsonType::Number,
            "boolean" => JsonType::Boolean,
            "null" => JsonType::Null,
            _ => return None,
        })
    }
}

/// How `JSON.SET … FPHA` stores a homogeneous array of floats, Redisson's `FPHAType`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Fpha {
    /// bfloat16.
    Bf16,
    /// IEEE half precision.
    Fp16,
    /// IEEE single precision.
    Fp32,
    /// IEEE double precision.
    Fp64,
}

impl Fpha {
    fn keyword(self) -> &'static str {
        match self {
            Fpha::Bf16 => "BF16",
            Fpha::Fp16 => "FP16",
            Fpha::Fp32 => "FP32",
            Fpha::Fp64 => "FP64",
        }
    }
}

fn json<T: Serialize + ?Sized>(value: &T) -> Result<Bytes> {
    serde_json::to_vec(value)
        .map(Bytes::from)
        .map_err(|e| Error::Codec(e.to_string()))
}

fn unjson<T: DeserializeOwned>(raw: &[u8]) -> Result<T> {
    serde_json::from_slice(raw).map_err(|e| Error::Codec(e.to_string()))
}

fn unsupported(error: Error) -> Error {
    match &error {
        Error::Redis(message)
            if message.to_ascii_lowercase().contains("unknown command")
                || message
                    .to_ascii_lowercase()
                    .contains("unknown redis command") =>
        {
            Error::Unsupported(format!(
                "{OBJECT} needs Redis 8.0 or newer, or the RedisJSON module"
            ))
        }
        _ => error,
    }
}

/// Whether `path` is a JSONPath (`$…`), whose replies hold one value per match, or a legacy path, whose replies hold
/// the first match.
fn is_json_path(path: &str) -> bool {
    path.starts_with('$')
}

fn int(value: &Value) -> Option<i64> {
    match value {
        Value::Array(items) => items.first().and_then(int),
        other => crate::reply::number(other),
    }
}

fn ints(value: &Value) -> std::vec::Vec<Option<i64>> {
    match value {
        Value::Array(items) => items.iter().map(crate::reply::number).collect(),
        other => vec![crate::reply::number(other)],
    }
}

/// **Experimental.** A JSON document of Redis 8 or the RedisJSON module (`JSON.*`), Redisson's `RJsonBucket`.
///
/// The document is always JSON (`serde_json`), whatever the client's codec, as Redisson's `JsonCodec` is. Methods
/// without a path work on the whole document; the `…_path` methods take a path: a legacy path (`name`,
/// `type.values`) addresses one value, a JSONPath (`$.type.values`, `$..price`) can match several, and the `…_all`
/// variants return one result per match. On a server without the commands every method returns
/// [`Error::Unsupported`].
///
/// ```no_run
/// # async fn run(client: redissun::Client) -> redissun::Result<()> {
/// #[derive(serde::Serialize, serde::Deserialize)]
/// struct User { name: String, visits: u64 }
///
/// let user = client.json_bucket::<User>("user:1");
/// user.set(&User { name: "Ann".into(), visits: 0 }).await?;
/// user.incr_by("visits", 1u64).await?;
/// let name: Option<String> = user.get_path("name").await?;
/// # Ok(())
/// # }
/// ```
pub struct JsonBucket<V> {
    key: Key,
    _marker: PhantomData<fn() -> V>,
}

impl<V> Clone for JsonBucket<V> {
    fn clone(&self) -> Self {
        Self {
            key: self.key.clone(),
            _marker: PhantomData,
        }
    }
}

impl<V> fmt::Debug for JsonBucket<V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.key.describe(f, OBJECT)
    }
}

impl<V> HasKey for JsonBucket<V> {
    fn key(&self) -> &Key {
        &self.key
    }
}

impl<V> JsonBucket<V> {
    pub(crate) fn new(key: Key) -> Self {
        Self {
            key,
            _marker: PhantomData,
        }
    }

    fn cmd(&self, name: &str) -> redis::Cmd {
        self.key.key_cmd(name)
    }

    async fn write<T: redis::FromRedisValue>(&self, cmd: redis::Cmd) -> Result<T> {
        self.key.query(cmd).await.map_err(unsupported)
    }

    async fn write_once<T: redis::FromRedisValue>(&self, cmd: redis::Cmd) -> Result<T> {
        self.key.query_once(cmd).await.map_err(unsupported)
    }

    async fn read<T: redis::FromRedisValue>(&self, cmd: redis::Cmd) -> Result<T> {
        self.key.read(cmd).await.map_err(unsupported)
    }

    async fn eval<T: redis::FromRedisValue>(
        &self,
        lua: &Lua,
        args: std::vec::Vec<Bytes>,
    ) -> Result<T> {
        self.key
            .core
            .eval(lua, vec![self.key.redis_key()], args)
            .await
            .map_err(unsupported)
    }

    async fn path_cmd(&self, name: &str, path: &str, via: Via) -> Result<Value> {
        let mut cmd = self.cmd(name);
        cmd.arg(path);
        self.send(cmd, via).await
    }

    async fn send(&self, cmd: redis::Cmd, via: Via) -> Result<Value> {
        match via {
            Via::Read => self.read(cmd).await,
            Via::Write => self.write(cmd).await,
            Via::Once => self.write_once(cmd).await,
        }
    }

    /// The value at `path`, decoded as `T` (`JSON.GET key path`), Redisson's `get(codec, path)`. A JSONPath gives the
    /// array of its matches, so `T` is then a `Vec`. `None` when the document is missing.
    pub async fn get_path<T: DeserializeOwned>(&self, path: &str) -> Result<Option<T>> {
        let mut cmd = self.cmd("JSON.GET");
        cmd.arg(path);
        let raw: Option<Bytes> = self.read(cmd).await?;
        raw.map(|b| unjson(&b)).transpose()
    }

    /// The values at several paths as one object keyed by path (`JSON.GET key path…`), Redisson's
    /// `get(codec, paths…)`.
    pub async fn get_paths<T: DeserializeOwned>(&self, paths: &[&str]) -> Result<Option<T>> {
        let mut cmd = self.cmd("JSON.GET");
        cmd.arg(paths);
        let raw: Option<Bytes> = self.read(cmd).await?;
        raw.map(|b| unjson(&b)).transpose()
    }

    /// Writes `value` at `path` (`JSON.SET`); resolves to whether it was written. Options:
    /// [`SetPath::if_absent`] (`NX`), [`SetPath::if_exists`] (`XX`), [`SetPath::fpha`]. Redisson's `set(path, v)`,
    /// `setIfAbsent(path, v)`, `trySet(path, v)` and `setIfExists(path, v)`.
    #[doc(alias = "setIfAbsent")]
    #[doc(alias = "setIfExists")]
    pub fn set_path<T: Serialize + ?Sized>(&self, path: &str, value: &T) -> SetPath<'_, V> {
        SetPath {
            bucket: self,
            path: path.to_string(),
            value: json(value),
            condition: None,
            fpha: None,
        }
    }

    /// Compares the value at `path` with `expect` and writes `update` there when they are equal, Redisson's
    /// `compareAndSet(path, expect, update)`. `expect = None` sets `update` only when the path is absent; `update =
    /// None` deletes the path. Resolves to whether it changed anything.
    pub async fn compare_and_set_path<T: Serialize + ?Sized>(
        &self,
        path: &str,
        expect: Option<&T>,
        update: Option<&T>,
    ) -> Result<bool> {
        match (expect, update) {
            (None, None) => Ok(!crate::Object::exists(self).await?),
            (None, Some(update)) => self.set_path(path, update).if_absent().await,
            (Some(expect), update) => {
                // A JSONPath reads back the array of matches, so the expected value is compared as one.
                let expect = if is_json_path(path) {
                    json(&[expect])?
                } else {
                    json(expect)?
                };
                let mut args = vec![Bytes::from(path.to_string()), expect];
                let lua = match update {
                    Some(update) => {
                        args.push(json(update)?);
                        &COMPARE_AND_SET
                    }
                    None => &COMPARE_AND_DELETE,
                };
                let done: i64 = self.eval(lua, args).await?;
                Ok(done == 1)
            }
        }
    }

    /// Writes `value` at `path` and returns what was there (`T`), Redisson's `getAndSet(codec, path, v)`.
    pub async fn get_and_set_path<T: Serialize + DeserializeOwned>(
        &self,
        path: &str,
        value: &T,
    ) -> Result<Option<T>> {
        let raw: Option<Bytes> = self
            .eval(
                &GET_AND_SET_PATH,
                vec![Bytes::from(path.to_string()), json(value)?],
            )
            .await?;
        raw.map(|b| unjson(&b)).transpose()
    }

    /// Merges `value` into the value at `path` (`JSON.MERGE`, RFC 7396), Redisson's `merge`.
    pub async fn merge<T: Serialize + ?Sized>(&self, path: &str, value: &T) -> Result<()> {
        let mut cmd = self.cmd("JSON.MERGE");
        cmd.arg(path).arg(json(value)?.as_ref());
        let _: Value = self.write(cmd).await?;
        Ok(())
    }

    /// Deletes the value at `path` (`JSON.DEL`); the number of values deleted. Redisson's `delete(path)`.
    #[doc(alias = "delete")]
    pub async fn remove_path(&self, path: &str) -> Result<u64> {
        let reply = self.path_cmd("JSON.DEL", path, Via::Write).await?;
        Ok(int(&reply).and_then(|n| u64::try_from(n).ok()).unwrap_or(0))
    }

    /// Empties the document's arrays and objects and zeroes its numbers (`JSON.CLEAR`); how many were cleared.
    /// Redisson's `clear()`.
    pub async fn clear(&self) -> Result<u64> {
        let n: i64 = self.write(self.cmd("JSON.CLEAR")).await?;
        Ok(u64::try_from(n).unwrap_or(0))
    }

    /// [`clear`](JsonBucket::clear) at `path`, Redisson's `clear(path)`.
    pub async fn clear_path(&self, path: &str) -> Result<u64> {
        let reply = self.path_cmd("JSON.CLEAR", path, Via::Write).await?;
        Ok(int(&reply).and_then(|n| u64::try_from(n).ok()).unwrap_or(0))
    }

    /// The length of the string at `path` (`JSON.STRLEN`), `None` when it is missing. Redisson's `stringSize`.
    #[doc(alias = "stringSize")]
    pub async fn string_len(&self, path: &str) -> Result<Option<u64>> {
        let reply = self.path_cmd("JSON.STRLEN", path, Via::Read).await?;
        Ok(int(&reply).and_then(|n| u64::try_from(n).ok()))
    }

    /// [`string_len`](JsonBucket::string_len) for every match of a JSONPath, Redisson's `stringSizeMulti`.
    #[doc(alias = "stringSizeMulti")]
    pub async fn string_len_all(&self, path: &str) -> Result<std::vec::Vec<Option<u64>>> {
        let reply = self.path_cmd("JSON.STRLEN", path, Via::Read).await?;
        Ok(unsigned(ints(&reply)))
    }

    /// Appends `value` (a JSON string) to the string at `path` (`JSON.STRAPPEND`); the new length. Redisson's
    /// `stringAppend`.
    #[doc(alias = "stringAppend")]
    pub async fn string_append<T: Serialize + ?Sized>(&self, path: &str, value: &T) -> Result<u64> {
        Ok(first(self.string_append_all(path, value).await?))
    }

    /// [`string_append`](JsonBucket::string_append) for every match, Redisson's `stringAppendMulti`.
    #[doc(alias = "stringAppendMulti")]
    pub async fn string_append_all<T: Serialize + ?Sized>(
        &self,
        path: &str,
        value: &T,
    ) -> Result<std::vec::Vec<Option<u64>>> {
        let mut cmd = self.cmd("JSON.STRAPPEND");
        cmd.arg(path).arg(json(value)?.as_ref());
        Ok(unsigned(ints(&self.write_once(cmd).await?)))
    }

    /// Appends `values` to the array at `path` (`JSON.ARRAPPEND`); the new length. Redisson's `arrayAppend`.
    #[doc(alias = "arrayAppend")]
    pub async fn array_append<'a, T: Serialize + ?Sized + 'a>(
        &self,
        path: &str,
        values: impl IntoIterator<Item = &'a T>,
    ) -> Result<u64> {
        Ok(first(self.array_append_all(path, values).await?))
    }

    /// [`array_append`](JsonBucket::array_append) for every match, Redisson's `arrayAppendMulti`.
    #[doc(alias = "arrayAppendMulti")]
    pub async fn array_append_all<'a, T: Serialize + ?Sized + 'a>(
        &self,
        path: &str,
        values: impl IntoIterator<Item = &'a T>,
    ) -> Result<std::vec::Vec<Option<u64>>> {
        let mut cmd = self.cmd("JSON.ARRAPPEND");
        cmd.arg(path);
        for value in values {
            cmd.arg(json(value)?.as_ref());
        }
        Ok(unsigned(ints(&self.write_once(cmd).await?)))
    }

    /// Inserts `values` before `index` in the array at `path` (`JSON.ARRINSERT`); the new length. Redisson's
    /// `arrayInsert`.
    #[doc(alias = "arrayInsert")]
    pub async fn array_insert<'a, T: Serialize + ?Sized + 'a>(
        &self,
        path: &str,
        index: i64,
        values: impl IntoIterator<Item = &'a T>,
    ) -> Result<u64> {
        Ok(first(self.array_insert_all(path, index, values).await?))
    }

    /// [`array_insert`](JsonBucket::array_insert) for every match, Redisson's `arrayInsertMulti`.
    #[doc(alias = "arrayInsertMulti")]
    pub async fn array_insert_all<'a, T: Serialize + ?Sized + 'a>(
        &self,
        path: &str,
        index: i64,
        values: impl IntoIterator<Item = &'a T>,
    ) -> Result<std::vec::Vec<Option<u64>>> {
        let mut cmd = self.cmd("JSON.ARRINSERT");
        cmd.arg(path).arg(index);
        for value in values {
            cmd.arg(json(value)?.as_ref());
        }
        Ok(unsigned(ints(&self.write_once(cmd).await?)))
    }

    /// The index of `value` in the array at `path` (`JSON.ARRINDEX`), -1 when absent; optionally only within
    /// `start..end` (`end` exclusive, 0 for the end). Redisson's `arrayIndex`.
    #[doc(alias = "arrayIndex")]
    pub async fn array_index<T: Serialize + ?Sized>(
        &self,
        path: &str,
        value: &T,
        within: Option<(i64, i64)>,
    ) -> Result<i64> {
        Ok(self
            .array_index_all(path, value, within)
            .await?
            .first()
            .copied()
            .flatten()
            .unwrap_or(-1))
    }

    /// [`array_index`](JsonBucket::array_index) for every match, Redisson's `arrayIndexMulti`.
    #[doc(alias = "arrayIndexMulti")]
    pub async fn array_index_all<T: Serialize + ?Sized>(
        &self,
        path: &str,
        value: &T,
        within: Option<(i64, i64)>,
    ) -> Result<std::vec::Vec<Option<i64>>> {
        let mut cmd = self.cmd("JSON.ARRINDEX");
        cmd.arg(path).arg(json(value)?.as_ref());
        if let Some((start, end)) = within {
            cmd.arg(start).arg(end);
        }
        Ok(ints(&self.read(cmd).await?))
    }

    /// The length of the array at `path` (`JSON.ARRLEN`), `None` when it is missing. Redisson's `arraySize`.
    #[doc(alias = "arraySize")]
    pub async fn array_len(&self, path: &str) -> Result<Option<u64>> {
        let reply = self.path_cmd("JSON.ARRLEN", path, Via::Read).await?;
        Ok(int(&reply).and_then(|n| u64::try_from(n).ok()))
    }

    /// [`array_len`](JsonBucket::array_len) for every match, Redisson's `arraySizeMulti`.
    #[doc(alias = "arraySizeMulti")]
    pub async fn array_len_all(&self, path: &str) -> Result<std::vec::Vec<Option<u64>>> {
        let reply = self.path_cmd("JSON.ARRLEN", path, Via::Read).await?;
        Ok(unsigned(ints(&reply)))
    }

    async fn pop(&self, path: &str, index: Option<i64>) -> Result<std::vec::Vec<Option<Bytes>>> {
        let mut cmd = self.cmd("JSON.ARRPOP");
        cmd.arg(path);
        if let Some(index) = index {
            cmd.arg(index);
        }
        let reply: Value = self.write_once(cmd).await?;
        Ok(match &reply {
            Value::Array(items) => items.iter().map(crate::reply::bytes).collect(),
            other => vec![crate::reply::bytes(other)],
        })
    }

    async fn pop_one<T: DeserializeOwned>(
        &self,
        path: &str,
        index: Option<i64>,
    ) -> Result<Option<T>> {
        self.pop(path, index)
            .await?
            .into_iter()
            .next()
            .flatten()
            .map(|b| unjson(&b))
            .transpose()
    }

    async fn pop_all<T: DeserializeOwned>(
        &self,
        path: &str,
        index: Option<i64>,
    ) -> Result<std::vec::Vec<Option<T>>> {
        self.pop(path, index)
            .await?
            .into_iter()
            .map(|raw| raw.map(|b| unjson(&b)).transpose())
            .collect()
    }

    /// Removes and returns the last element of the array at `path` (`JSON.ARRPOP`), Redisson's `arrayPollLast`.
    #[doc(alias = "arrayPollLast")]
    pub async fn array_pop<T: DeserializeOwned>(&self, path: &str) -> Result<Option<T>> {
        self.pop_one(path, None).await
    }

    /// [`array_pop`](JsonBucket::array_pop) for every match, Redisson's `arrayPollLastMulti`.
    #[doc(alias = "arrayPollLastMulti")]
    pub async fn array_pop_all<T: DeserializeOwned>(
        &self,
        path: &str,
    ) -> Result<std::vec::Vec<Option<T>>> {
        self.pop_all(path, None).await
    }

    /// Removes and returns the first element (`JSON.ARRPOP path 0`), Redisson's `arrayPollFirst`.
    #[doc(alias = "arrayPollFirst")]
    pub async fn array_pop_front<T: DeserializeOwned>(&self, path: &str) -> Result<Option<T>> {
        self.pop_one(path, Some(0)).await
    }

    /// [`array_pop_front`](JsonBucket::array_pop_front) for every match, Redisson's `arrayPollFirstMulti`.
    #[doc(alias = "arrayPollFirstMulti")]
    pub async fn array_pop_front_all<T: DeserializeOwned>(
        &self,
        path: &str,
    ) -> Result<std::vec::Vec<Option<T>>> {
        self.pop_all(path, Some(0)).await
    }

    /// Removes and returns the element at `index` (`JSON.ARRPOP path index`), Redisson's `arrayPop`.
    #[doc(alias = "arrayPop")]
    pub async fn array_pop_at<T: DeserializeOwned>(
        &self,
        path: &str,
        index: i64,
    ) -> Result<Option<T>> {
        self.pop_one(path, Some(index)).await
    }

    /// [`array_pop_at`](JsonBucket::array_pop_at) for every match, Redisson's `arrayPopMulti`.
    #[doc(alias = "arrayPopMulti")]
    pub async fn array_pop_at_all<T: DeserializeOwned>(
        &self,
        path: &str,
        index: i64,
    ) -> Result<std::vec::Vec<Option<T>>> {
        self.pop_all(path, Some(index)).await
    }

    /// Keeps only the elements `start..=stop` of the array at `path` (`JSON.ARRTRIM`); the new length. Redisson's
    /// `arrayTrim`.
    #[doc(alias = "arrayTrim")]
    pub async fn array_trim(&self, path: &str, start: i64, stop: i64) -> Result<u64> {
        Ok(first(self.array_trim_all(path, start, stop).await?))
    }

    /// [`array_trim`](JsonBucket::array_trim) for every match, Redisson's `arrayTrimMulti`.
    #[doc(alias = "arrayTrimMulti")]
    pub async fn array_trim_all(
        &self,
        path: &str,
        start: i64,
        stop: i64,
    ) -> Result<std::vec::Vec<Option<u64>>> {
        let mut cmd = self.cmd("JSON.ARRTRIM");
        cmd.arg(path).arg(start).arg(stop);
        Ok(unsigned(ints(&self.write(cmd).await?)))
    }

    /// Adds `delta` to the number at `path` (`JSON.NUMINCRBY`, sent once); the new value. Redisson's
    /// `incrementAndGet`.
    #[doc(alias = "incrementAndGet")]
    pub async fn incr_by<N>(&self, path: &str, delta: N) -> Result<N>
    where
        N: Serialize + DeserializeOwned,
    {
        let mut all = self.incr_by_all(path, delta).await?;
        if all.is_empty() {
            return Err(Error::Redis(format!("no number at {path}")));
        }
        all.swap_remove(0)
            .ok_or_else(|| Error::Redis(format!("no number at {path}")))
    }

    /// [`incr_by`](JsonBucket::incr_by) for every match, `None` where the match is not a number. Redisson's
    /// `incrementAndGetMulti`.
    #[doc(alias = "incrementAndGetMulti")]
    pub async fn incr_by_all<N>(&self, path: &str, delta: N) -> Result<std::vec::Vec<Option<N>>>
    where
        N: Serialize + DeserializeOwned,
    {
        let mut cmd = self.cmd("JSON.NUMINCRBY");
        cmd.arg(path).arg(json(&delta)?.as_ref());
        let raw: Bytes = self.write_once(cmd).await?;
        if is_json_path(path) {
            unjson::<std::vec::Vec<Option<N>>>(&raw)
        } else {
            Ok(vec![Some(unjson(&raw)?)])
        }
    }

    /// The number of keys of the document's top-level object (`JSON.OBJLEN`), Redisson's `countKeys()`.
    #[doc(alias = "countKeys")]
    pub async fn object_len(&self) -> Result<Option<u64>> {
        let reply: Value = self.read(self.cmd("JSON.OBJLEN")).await?;
        Ok(int(&reply).and_then(|n| u64::try_from(n).ok()))
    }

    /// The number of keys of the object at `path`, Redisson's `countKeys(path)`.
    #[doc(alias = "countKeys")]
    pub async fn object_len_path(&self, path: &str) -> Result<Option<u64>> {
        let reply = self.path_cmd("JSON.OBJLEN", path, Via::Read).await?;
        Ok(int(&reply).and_then(|n| u64::try_from(n).ok()))
    }

    /// [`object_len_path`](JsonBucket::object_len_path) for every match, Redisson's `countKeysMulti`.
    #[doc(alias = "countKeysMulti")]
    pub async fn object_len_all(&self, path: &str) -> Result<std::vec::Vec<Option<u64>>> {
        let reply = self.path_cmd("JSON.OBJLEN", path, Via::Read).await?;
        Ok(unsigned(ints(&reply)))
    }

    fn strings(value: &Value) -> std::vec::Vec<String> {
        crate::reply::array(value)
            .iter()
            .filter_map(crate::reply::text)
            .collect()
    }

    /// The keys of the document's top-level object (`JSON.OBJKEYS`), Redisson's `getKeys()`.
    #[doc(alias = "getKeys")]
    pub async fn object_keys(&self) -> Result<std::vec::Vec<String>> {
        let reply: Value = self.read(self.cmd("JSON.OBJKEYS")).await?;
        Ok(Self::strings(&reply))
    }

    /// The keys of the object at `path`, Redisson's `getKeys(path)`.
    #[doc(alias = "getKeys")]
    pub async fn object_keys_path(&self, path: &str) -> Result<std::vec::Vec<String>> {
        let reply = self.path_cmd("JSON.OBJKEYS", path, Via::Read).await?;
        Ok(match crate::reply::array(&reply).first() {
            Some(Value::Array(_)) => Self::strings(&crate::reply::array(&reply)[0]),
            _ => Self::strings(&reply),
        })
    }

    /// [`object_keys_path`](JsonBucket::object_keys_path) for every match, Redisson's `getKeysMulti`.
    #[doc(alias = "getKeysMulti")]
    pub async fn object_keys_all(
        &self,
        path: &str,
    ) -> Result<std::vec::Vec<std::vec::Vec<String>>> {
        let reply = self.path_cmd("JSON.OBJKEYS", path, Via::Read).await?;
        Ok(crate::reply::array(&reply)
            .iter()
            .map(Self::strings)
            .collect())
    }

    /// Flips the boolean at `path` (`JSON.TOGGLE`, sent once); its new value. Redisson's `toggle`.
    pub async fn toggle(&self, path: &str) -> Result<bool> {
        Ok(self
            .toggle_all(path)
            .await?
            .first()
            .copied()
            .flatten()
            .unwrap_or(false))
    }

    /// [`toggle`](JsonBucket::toggle) for every match, Redisson's `toggleMulti`.
    #[doc(alias = "toggleMulti")]
    pub async fn toggle_all(&self, path: &str) -> Result<std::vec::Vec<Option<bool>>> {
        let reply = self.path_cmd("JSON.TOGGLE", path, Via::Once).await?;
        Ok(match &reply {
            Value::Array(_) => ints(&reply)
                .into_iter()
                .map(|n| n.map(|n| n != 0))
                .collect(),
            other => match crate::reply::text(other).as_deref() {
                Some("true") => vec![Some(true)],
                Some("false") => vec![Some(false)],
                _ => vec![crate::reply::number(other).map(|n| n != 0)],
            },
        })
    }

    fn json_type_of(value: &Value) -> Option<JsonType> {
        match value {
            Value::Array(items) => items.first().and_then(Self::json_type_of),
            other => crate::reply::text(other).and_then(|t| JsonType::parse(&t)),
        }
    }

    /// The type of the document's root (`JSON.TYPE`), `None` when the document is missing. Redisson's `getType()`.
    #[doc(alias = "getType")]
    pub async fn json_type(&self) -> Result<Option<JsonType>> {
        let reply: Value = self.read(self.cmd("JSON.TYPE")).await?;
        Ok(Self::json_type_of(&reply))
    }

    /// The type of the value at `path`, Redisson's `getType(path)`.
    #[doc(alias = "getType")]
    pub async fn json_type_path(&self, path: &str) -> Result<Option<JsonType>> {
        let reply = self.path_cmd("JSON.TYPE", path, Via::Read).await?;
        Ok(Self::json_type_of(&reply))
    }
}

fn unsigned(values: std::vec::Vec<Option<i64>>) -> std::vec::Vec<Option<u64>> {
    values
        .into_iter()
        .map(|v| v.and_then(|n| u64::try_from(n).ok()))
        .collect()
}

fn first(values: std::vec::Vec<Option<u64>>) -> u64 {
    values.into_iter().next().flatten().unwrap_or(0)
}

#[derive(Clone, Copy)]
enum Via {
    Read,
    Write,
    Once,
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

impl<V> JsonBucket<V>
where
    V: Serialize + DeserializeOwned + Send + Sync,
{
    /// The whole document (`JSON.GET`), `None` when it is missing. Redisson's `get()`.
    pub async fn get(&self) -> Result<Option<V>> {
        let raw: Option<Bytes> = self.read(self.cmd("JSON.GET")).await?;
        raw.map(|b| unjson(&b)).transpose()
    }

    /// Replaces the document (`JSON.SET key $ value`). Options: [`SetJson::ttl`], [`SetJson::keep_ttl`]. Redisson's
    /// `set`, `set(v, ttl)` and `setAndKeepTTL`.
    pub fn set(&self, value: &V) -> SetJson<'_, V> {
        SetJson {
            bucket: self,
            value: json(value),
            ttl: None,
            keep_ttl: false,
            condition: None,
        }
    }

    /// Writes the document only when it does not exist yet; resolves to whether it did. With [`SetJson::ttl`].
    /// Redisson's `setIfAbsent` and `trySet`.
    #[doc(alias = "setIfAbsent")]
    #[doc(alias = "trySet")]
    pub fn try_set(&self, value: &V) -> SetJson<'_, V> {
        SetJson {
            condition: Some("NX"),
            ..self.set(value)
        }
    }

    /// Replaces the document only when it exists; resolves to whether it did. With [`SetJson::ttl`]. Redisson's
    /// `setIfExists`.
    #[doc(alias = "setIfExists")]
    pub fn update(&self, value: &V) -> SetJson<'_, V> {
        SetJson {
            condition: Some("XX"),
            ..self.set(value)
        }
    }

    /// Replaces the document with `update` when it equals `expect`, Redisson's `compareAndSet(expect, update)`; see
    /// [`compare_and_set_path`](JsonBucket::compare_and_set_path).
    pub async fn compare_and_set(&self, expect: Option<&V>, update: Option<&V>) -> Result<bool> {
        self.compare_and_set_path("$", expect, update).await
    }

    /// Replaces the document and returns the previous one, Redisson's `getAndSet`. With a `ttl`, the key expires
    /// after it.
    pub async fn get_and_set(&self, value: &V, ttl: Option<Duration>) -> Result<Option<V>> {
        let raw: Option<Bytes> = match ttl {
            None => self.eval(&GET_AND_SET, vec![json(value)?]).await?,
            Some(ttl) => {
                self.eval(
                    &GET_AND_SET_TTL,
                    vec![json(value)?, Bytes::from(millis(ttl)?.to_string())],
                )
                .await?
            }
        };
        raw.map(|b| unjson(&b)).transpose()
    }

    /// Removes the document and returns it, Redisson's `getAndDelete`.
    #[doc(alias = "getAndDelete")]
    pub async fn take(&self) -> Result<Option<V>> {
        let raw: Option<Bytes> = self.eval(&GET_AND_DELETE, std::vec::Vec::new()).await?;
        raw.map(|b| unjson(&b)).transpose()
    }

    /// Returns the document and makes the key expire after `ttl`, Redisson's `getAndExpire(duration)`.
    #[doc(alias = "getAndExpire")]
    pub async fn get_and_expire(&self, ttl: Duration) -> Result<Option<V>> {
        let raw: Option<Bytes> = self
            .eval(&GET_AND_EXPIRE, vec![Bytes::from(millis(ttl)?.to_string())])
            .await?;
        raw.map(|b| unjson(&b)).transpose()
    }

    /// Returns the document and makes the key expire at `at`, Redisson's `getAndExpire(instant)`.
    #[doc(alias = "getAndExpire")]
    pub async fn get_and_expire_at(&self, at: SystemTime) -> Result<Option<V>> {
        let at = at.duration_since(UNIX_EPOCH).map_or(now_millis(), |d| {
            i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
        });
        let raw: Option<Bytes> = self
            .eval(&GET_AND_EXPIRE_AT, vec![Bytes::from(at.to_string())])
            .await?;
        raw.map(|b| unjson(&b)).transpose()
    }

    /// Returns the document and removes the key's time to live, Redisson's `getAndClearExpire`.
    #[doc(alias = "getAndClearExpire")]
    pub async fn get_and_persist(&self) -> Result<Option<V>> {
        let raw: Option<Bytes> = self.eval(&GET_AND_PERSIST, std::vec::Vec::new()).await?;
        raw.map(|b| unjson(&b)).transpose()
    }
}

/// A pending [`JsonBucket::set`], [`JsonBucket::try_set`] or [`JsonBucket::update`]. `set` resolves to `true`.
#[must_use = "a set does nothing until it is awaited"]
pub struct SetJson<'a, V> {
    bucket: &'a JsonBucket<V>,
    value: Result<Bytes>,
    ttl: Option<Duration>,
    keep_ttl: bool,
    condition: Option<&'static str>,
}

impl<V> SetJson<'_, V> {
    /// Makes the key expire after `ttl`.
    pub fn ttl(mut self, ttl: Duration) -> Self {
        self.ttl = Some(ttl);
        self
    }

    /// Keeps the key's time to live, Redisson's `setAndKeepTTL` (for `set` only).
    pub fn keep_ttl(mut self) -> Self {
        self.keep_ttl = true;
        self
    }
}

impl<'a, V> IntoFuture for SetJson<'a, V> {
    type Output = Result<bool>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let value = self.value?;
            let b = self.bucket;
            match (self.condition, self.ttl) {
                (Some(condition), Some(ttl)) => {
                    let lua = if condition == "NX" {
                        &SET_IF_ABSENT_TTL
                    } else {
                        &SET_IF_EXISTS_TTL
                    };
                    let done: i64 = b
                        .eval(lua, vec![value, Bytes::from(millis(ttl)?.to_string())])
                        .await?;
                    Ok(done == 1)
                }
                (Some(condition), None) => {
                    let mut cmd = b.cmd("JSON.SET");
                    cmd.arg("$").arg(value.as_ref()).arg(condition);
                    let reply: Value = b.write(cmd).await?;
                    Ok(reply != Value::Nil)
                }
                (None, Some(ttl)) => {
                    b.eval::<()>(&SET_TTL, vec![value, Bytes::from(millis(ttl)?.to_string())])
                        .await?;
                    Ok(true)
                }
                (None, None) if self.keep_ttl => {
                    b.eval::<()>(&SET_KEEP_TTL, vec![value]).await?;
                    Ok(true)
                }
                (None, None) => {
                    let mut cmd = b.cmd("JSON.SET");
                    cmd.arg("$").arg(value.as_ref());
                    let _: Value = b.write(cmd).await?;
                    Ok(true)
                }
            }
        })
    }
}

/// A pending [`JsonBucket::set_path`]; resolves to whether the value was written.
#[must_use = "a set does nothing until it is awaited"]
pub struct SetPath<'a, V> {
    bucket: &'a JsonBucket<V>,
    path: String,
    value: Result<Bytes>,
    condition: Option<&'static str>,
    fpha: Option<Fpha>,
}

impl<V> SetPath<'_, V> {
    /// Writes only when nothing is at the path yet (`NX`), Redisson's `setIfAbsent(path, v)` and `trySet(path, v)`.
    pub fn if_absent(mut self) -> Self {
        self.condition = Some("NX");
        self
    }

    /// Writes only when something is at the path (`XX`), Redisson's `setIfExists(path, v)`.
    pub fn if_exists(mut self) -> Self {
        self.condition = Some("XX");
        self
    }

    /// Stores a homogeneous array of floats in `fpha` precision (`FPHA`, Redis 8.4+).
    pub fn fpha(mut self, fpha: Fpha) -> Self {
        self.fpha = Some(fpha);
        self
    }
}

impl<'a, V> IntoFuture for SetPath<'a, V> {
    type Output = Result<bool>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let mut cmd = self.bucket.cmd("JSON.SET");
            cmd.arg(&self.path).arg(self.value?.as_ref());
            if let Some(condition) = self.condition {
                cmd.arg(condition);
            }
            if let Some(fpha) = self.fpha {
                cmd.arg("FPHA").arg(fpha.keyword());
            }
            let reply: Value = self.bucket.write(cmd).await?;
            Ok(reply != Value::Nil)
        })
    }
}

/// **Experimental.** Many JSON documents at once, Redisson's `RJsonBuckets`: `JSON.MGET` and `JSON.MSET`, one
/// command per hash slot.
pub struct JsonBuckets<V> {
    core: std::sync::Arc<crate::client::core::Core>,
    _marker: PhantomData<fn() -> V>,
}

impl<V> Clone for JsonBuckets<V> {
    fn clone(&self) -> Self {
        Self {
            core: self.core.clone(),
            _marker: PhantomData,
        }
    }
}

impl<V> fmt::Debug for JsonBuckets<V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("JsonBuckets")
    }
}

impl<V> JsonBuckets<V> {
    pub(crate) fn new(core: std::sync::Arc<crate::client::core::Core>) -> Self {
        Self {
            core,
            _marker: PhantomData,
        }
    }

    /// The value at `path` of each document (`JSON.MGET key… path`), in key order, `None` for a missing one;
    /// Redisson's `get(codec, path, keys…)`. A JSONPath gives each document's array of matches.
    pub async fn get_path<T: DeserializeOwned>(
        &self,
        path: &str,
        keys: &[&str],
    ) -> Result<std::vec::Vec<Option<T>>> {
        if keys.is_empty() {
            return Ok(std::vec::Vec::new());
        }
        let replies = self
            .core
            .query_by_slot(keys, true, |group| {
                let mut cmd = redis::cmd("JSON.MGET");
                for i in group {
                    if let Some(key) = keys.get(*i) {
                        cmd.arg(*key);
                    }
                }
                cmd.arg(path);
                cmd
            })
            .await
            .map_err(unsupported)?;
        let mut out: std::vec::Vec<Option<T>> = (0..keys.len()).map(|_| None).collect();
        for (group, reply) in replies {
            for (i, item) in group.into_iter().zip(crate::reply::array(&reply)) {
                if let Some(raw) = crate::reply::bytes(item) {
                    if let Some(slot) = out.get_mut(i) {
                        *slot = Some(unjson(&raw)?);
                    }
                }
            }
        }
        Ok(out)
    }

    /// Writes `value` at `path` of each document (`JSON.MSET key path value …`), Redisson's
    /// `set(codec, path, buckets)`. An empty input sends nothing.
    pub async fn set_path<T: Serialize>(&self, path: &str, entries: &[(&str, T)]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let encoded: std::vec::Vec<(&str, Bytes)> = entries
            .iter()
            .map(|(k, v)| json(v).map(|v| (*k, v)))
            .collect::<Result<_>>()?;
        let keys: std::vec::Vec<&str> = encoded.iter().map(|(k, _)| *k).collect();
        self.core
            .query_by_slot(&keys, false, |group| {
                let mut cmd = redis::cmd("JSON.MSET");
                for i in group {
                    if let Some((key, value)) = encoded.get(*i) {
                        cmd.arg(*key).arg(path).arg(value.as_ref());
                    }
                }
                cmd
            })
            .await
            .map_err(unsupported)?;
        Ok(())
    }
}

impl<V> JsonBuckets<V>
where
    V: Serialize + DeserializeOwned,
{
    /// Each document (`JSON.MGET key… .`), in key order, `None` for a missing one; Redisson's `get(keys…)`.
    pub async fn get(&self, keys: &[&str]) -> Result<std::vec::Vec<Option<V>>> {
        self.get_path(".", keys).await
    }

    /// Writes each document (`JSON.MSET key . value …`), Redisson's `set(buckets)`.
    pub async fn set(&self, entries: &[(&str, V)]) -> Result<()> {
        self.set_path(".", entries).await
    }
}
